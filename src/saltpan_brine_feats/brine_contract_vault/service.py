"""Validation, optimistic-lock contract upgrade, and config_hash propagation service."""

from __future__ import annotations

import math
from typing import Any

from saltpan_brine_feats.saltpan_store import SaltpanStore, StoredBrineContract

from .contracts import BrineContractSnapshot, ContractUpgradeReceipt


class ContractValidationError(ValueError):
    """Raised when a proposed brine feature contract fails invariant checks."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code
        self.message = message


def _validate_contract_body(raw_body: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(raw_body, dict):
        raise ContractValidationError("INVALID_CONTRACT_PAYLOAD", "Contract payload must be a dict.")

    schema = str(raw_body.get("active_schema") or "baume_v2").strip().lower()
    if schema not in {"baume_v1", "baume_v2"}:
        raise ContractValidationError("UNSUPPORTED_SCHEMA", f"Unsupported schema {schema!r}")

    edges = [float(x) for x in (raw_body.get("baume_bin_edges") or [])]
    if len(edges) < 2 or any(not math.isfinite(x) for x in edges):
        raise ContractValidationError("INVALID_BIN_EDGES", "baume_bin_edges must have >= 2 finite boundaries.")
    if any(edges[idx] >= edges[idx + 1] for idx in range(len(edges) - 1)):
        raise ContractValidationError("NON_MONOTONIC_BIN_EDGES", "baume_bin_edges must be strictly increasing.")

    ood_thr = float(raw_body.get("ood_mahalanobis_threshold", 4.2))
    if not math.isfinite(ood_thr) or ood_thr <= 0.0:
        raise ContractValidationError("INVALID_OOD_THRESHOLD", "ood_mahalanobis_threshold must be > 0.")

    cal_temp = float(raw_body.get("calibration_temperature", 1.15))
    if not math.isfinite(cal_temp) or cal_temp <= 0.0:
        raise ContractValidationError("INVALID_CALIBRATION_TEMP", "calibration_temperature must be > 0.")

    alpha = float(raw_body.get("lag_decay_alpha", 0.72))
    if not math.isfinite(alpha) or alpha < 0.0 or alpha > 1.0:
        raise ContractValidationError("INVALID_DECAY_ALPHA", "lag_decay_alpha must be in [0, 1].")

    eps = float(raw_body.get("welford_eps", 1e-8))
    if not math.isfinite(eps) or eps <= 0.0:
        raise ContractValidationError("INVALID_WELFORD_EPS", "welford_eps must be positive and finite.")

    raw_dag = raw_body.get("transform_dag") or {}
    if not isinstance(raw_dag, dict) or not raw_dag:
        raise ContractValidationError("EMPTY_TRANSFORM_DAG", "transform_dag must be a non-empty dict.")
    clean_dag: dict[str, list[str]] = {}
    for target, deps in raw_dag.items():
        if not isinstance(deps, (list, tuple)):
            raise ContractValidationError("INVALID_DAG_DEPS", f"Dependencies for {target} must be a list.")
        clean_dag[str(target).strip()] = [str(d).strip() for d in deps]

    return {
        "active_schema": schema,
        "baume_bin_edges": edges,
        "ood_mahalanobis_threshold": ood_thr,
        "calibration_temperature": cal_temp,
        "lag_decay_alpha": alpha,
        "welford_eps": eps,
        "transform_dag": clean_dag,
    }


def _build_snapshot(stored: StoredBrineContract) -> BrineContractSnapshot:
    b = stored.contract_body
    return BrineContractSnapshot(
        contract_version=stored.contract_version,
        config_hash=stored.config_hash,
        active_schema=str(b["active_schema"]),
        baume_bin_edges=tuple(float(x) for x in b["baume_bin_edges"]),
        ood_mahalanobis_threshold=float(b["ood_mahalanobis_threshold"]),
        calibration_temperature=float(b["calibration_temperature"]),
        lag_decay_alpha=float(b["lag_decay_alpha"]),
        welford_eps=float(b["welford_eps"]),
        transform_dag={str(k): tuple(str(x) for x in v) for k, v in b["transform_dag"].items()},
        activated_at=stored.activated_at,
    )


class BrineContractVaultService:
    """Manages active brine schema contracts and downstream invalidation propagation."""

    def __init__(self, store: SaltpanStore) -> None:
        self.store = store

    def get_active_contract(self) -> BrineContractSnapshot:
        return _build_snapshot(self.store.fetch_active_contract())

    def upgrade_contract(self, updates: dict[str, Any], expected_version: int) -> ContractUpgradeReceipt:
        """Merge contract updates, validate monotonicity, enforce optimistic lock, and expire stage caches."""
        prev = self.store.fetch_active_contract()
        merged = dict(prev.contract_body)
        merged.update(updates)
        validated = _validate_contract_body(merged)
        upgraded = self.store.upgrade_contract(validated, expected_version=expected_version)
        snap = _build_snapshot(upgraded)

        invalidated: list[str] = []
        for stage in SaltpanStore.PROPAGATED_STAGES:
            state = self.store.load_stage_state(stage)
            if state is None or state["validity_state"] != "ACTIVE" or state["config_hash"] != snap.config_hash:
                invalidated.append(stage)

        return ContractUpgradeReceipt(
            previous_version=prev.contract_version,
            previous_config_hash=prev.config_hash,
            snapshot=snap,
            invalidated_stages=tuple(invalidated),
            status_code="CONTRACT_UPGRADED",
        )

    def inspect_stage_states(self) -> dict[str, dict[str, Any]]:
        """Return cache validity and config_hash alignment for each propagated downstream module."""
        active = self.store.fetch_active_contract()
        out: dict[str, dict[str, Any]] = {}
        for stage in SaltpanStore.PROPAGATED_STAGES:
            entry = self.store.load_stage_state(stage)
            if entry is None:
                out[stage] = {"state": "UNINITIALIZED", "config_hash": None, "aligned": False}
            else:
                aligned = entry["validity_state"] == "ACTIVE" and entry["config_hash"] == active.config_hash
                out[stage] = {
                    "state": entry["validity_state"],
                    "config_hash": entry["config_hash"],
                    "contract_version": entry["contract_version"],
                    "aligned": aligned,
                }
        return out

    def diff_contract_proposal(self, proposed_updates: dict[str, Any]) -> dict[str, Any]:
        """Validate a proposed contract update and report changed fields without committing."""
        current = self.store.fetch_active_contract()
        merged = dict(current.contract_body)
        merged.update(proposed_updates)
        validated = _validate_contract_body(merged)
        changed = [
            key
            for key in (
                "active_schema",
                "baume_bin_edges",
                "ood_mahalanobis_threshold",
                "calibration_temperature",
                "lag_decay_alpha",
                "welford_eps",
                "transform_dag",
            )
            if current.contract_body.get(key) != validated.get(key)
        ]
        return {
            "active_version": current.contract_version,
            "active_config_hash": current.config_hash,
            "changed_fields": changed,
            "requires_downstream_invalidation": bool(changed),
        }

    def validate_baume_range_coverage(self, observed_baumes: list[float]) -> dict[str, Any]:
        """Check whether observed Baume readings fall cleanly within active contract bin edges."""
        snap = self.get_active_contract()
        low_edge = snap.baume_bin_edges[0]
        high_edge = snap.baume_bin_edges[-1]
        underflow = [v for v in observed_baumes if v < low_edge]
        overflow = [v for v in observed_baumes if v >= high_edge]
        return {
            "contract_version": snap.contract_version,
            "bin_range": [low_edge, high_edge],
            "total_checked": len(observed_baumes),
            "underflow_count": len(underflow),
            "overflow_count": len(overflow),
            "fully_covered": not underflow and not overflow,
        }
