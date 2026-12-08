"""Orchestration pipeline for brine feature compatibility, fallback, and contract propagation."""

from __future__ import annotations

import json
import time
import tracemalloc
from dataclasses import asdict
from pathlib import Path
from typing import Any

from saltpan_brine_feats.baume_schema_bridge.service import BaumeSchemaBridgeService
from saltpan_brine_feats.brine_contract_vault.service import BrineContractVaultService
from saltpan_brine_feats.brine_leak_probe.service import (
    compare_future_counterfactual,
    probe_outage_recall_and_ece,
)
from saltpan_brine_feats.brine_stream_guard.service import guard_brine_stream
from saltpan_brine_feats.evap_welford_stat.service import fit_historical_pan_stats
from saltpan_brine_feats.hydrometer_fallback.service import HydrometerFallbackService
from saltpan_brine_feats.live_alignment import (
    align_generation_sources,
    detect_reconciliation_interleave,
)
from saltpan_brine_feats.pan_batch_packer.service import pack_pan_batches
from saltpan_brine_feats.rollout_governor.service import RolloutGovernor
from saltpan_brine_feats.saltpan_feat_audit.service import SaltpanFeatAuditService
from saltpan_brine_feats.saltpan_store import SaltpanStore


class SaltpanFeaturePipeline:
    """Coordinates all 8 brine feature subsystems and SQLite WAL contract persistence."""

    def __init__(
        self,
        db_location: str | Path,
        contract_path: str | Path | None = None,
        seed_path: str | Path | None = None,
        rollout_policy_path: str | Path | None = None,
    ) -> None:
        self.store = SaltpanStore(db_location=db_location, seed_contract_file=contract_path)
        self.vault = BrineContractVaultService(self.store)
        self.bridge = BaumeSchemaBridgeService(self.store)
        self.fallback = HydrometerFallbackService(self.store)
        self.audit = SaltpanFeatAuditService(self.store)
        self.rollout = RolloutGovernor(self.vault, self.store)
        self.seed_priors: dict[str, dict[str, float]] = {}
        if seed_path and Path(seed_path).is_file():
            with Path(seed_path).open("r", encoding="utf-8") as fh:
                data = json.load(fh)
            self.seed_priors = data.get("pan_stage_priors") or {}
        self.stage_source_policy: dict[str, str] = {}
        if rollout_policy_path and Path(rollout_policy_path).is_file():
            with Path(rollout_policy_path).open("r", encoding="utf-8") as fh:
                policy = json.load(fh)
            self.stage_source_policy = {
                str(k): str(v) for k, v in (policy.get("stage_source_policy") or {}).items()
            }

    def build_brine_features(
        self,
        batch_id: str,
        historical_records: list[dict[str, Any]],
        live_stream: list[dict[str, Any]],
        cutoff_ts: int,
        stage_source_policy: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        started = time.perf_counter()
        cold_start = not tracemalloc.is_tracing()
        if cold_start:
            tracemalloc.start()
        _base_cur, _ = tracemalloc.get_traced_memory()

        contract = self.vault.get_active_contract()

        hist_guard = guard_brine_stream(historical_records, cutoff_ts=cutoff_ts)
        live_guard = guard_brine_stream(live_stream, cutoff_ts=cutoff_ts)

        baselines = fit_historical_pan_stats(
            hist_guard.safe_observations,
            cutoff_ts=cutoff_ts,
            seed_priors=self.seed_priors,
            eps=contract.welford_eps,
        )
        alignment = align_generation_sources(
            live_guard.safe_observations,
            contract,
            policy_override=stage_source_policy or self.stage_source_policy or None,
        )
        bridged = self.bridge.bridge_observations(live_guard.safe_observations, contract)
        resolved = self.fallback.resolve_frame(bridged.records, baselines, contract)
        packed = pack_pan_batches(resolved.readings, baselines, pad_to_max=True, cutoff_ts=cutoff_ts)
        continuity_violations = detect_reconciliation_interleave(live_stream, cutoff_ts)

        total_blocked = len(hist_guard.blocked_records) + len(live_guard.blocked_records)
        audit_entry = self.audit.record_feature_batch(
            batch_id=batch_id,
            contract=contract,
            fallback_frame=resolved,
            packed_batch=packed,
            leaks_blocked_count=total_blocked,
        )

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        _cur, peak = tracemalloc.get_traced_memory()
        peak_delta_mb = max(0.0, (peak - _base_cur) / 1_000_000.0)
        if cold_start:
            tracemalloc.stop()

        warnings = list(
            dict.fromkeys(
                hist_guard.warnings
                + live_guard.warnings
                + alignment.warnings
                + bridged.warnings
                + resolved.warnings
                + packed.warnings
                + continuity_violations
            )
        )

        return {
            "batch_id": batch_id,
            "contract_version": contract.contract_version,
            "config_hash": contract.config_hash,
            "is_degraded": self.store.is_degraded,
            "fallback_notice": self.store.fallback_notice,
            "bridge_cache_status": bridged.cache_status,
            "fallback_cache_status": resolved.cache_status,
            "execution_order": list(bridged.execution_order),
            "leaks_blocked_count": total_blocked,
            "blocked_records": [asdict(b) for b in (hist_guard.blocked_records + live_guard.blocked_records)],
            "outage_count": resolved.outage_count,
            "ood_rejected_count": resolved.ood_rejected_count,
            "live_alignment": {
                "status_code": alignment.status_code,
                "total_observations": alignment.total_observations,
                "mixed_generation_pan_count": alignment.mixed_generation_pan_count,
                "deprecation_contained_count": alignment.deprecation_contained_count,
                "pans": [asdict(p) for p in alignment.pans],
            },
            "continuity_violations": list(dict.fromkeys(packed.continuity_violations + continuity_violations)),
            "frame_cost": {"tail_latency_ms": elapsed_ms, "peak_memory_delta_mb": peak_delta_mb},
            "resolved_readings": [asdict(r) for r in resolved.readings],
            "packed_batch": asdict(packed),
            "audit_record": asdict(audit_entry),
            "warnings": warnings,
        }

    def measure_switch_frame(
        self,
        historical_records: list[dict[str, Any]],
        live_stream: list[dict[str, Any]],
        cutoff_ts: int,
        stage_source_policy: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Execute the contract-switch frame write *without* persisting, for budget probing.

        Runs guard -> Welford -> alignment -> bridge -> fallback -> pack so a rollout
        cadence decision can measure its tail latency and peak memory against the
        single-core budget line before committing the new contract.
        """
        contract = self.vault.get_active_contract()
        hist_guard = guard_brine_stream(historical_records, cutoff_ts=cutoff_ts)
        live_guard = guard_brine_stream(live_stream, cutoff_ts=cutoff_ts)
        baselines = fit_historical_pan_stats(
            hist_guard.safe_observations,
            cutoff_ts=cutoff_ts,
            seed_priors=self.seed_priors,
            eps=contract.welford_eps,
        )
        align_generation_sources(
            live_guard.safe_observations,
            contract,
            policy_override=stage_source_policy or self.stage_source_policy or None,
        )
        bridged = self.bridge.bridge_observations(live_guard.safe_observations, contract)
        resolved = self.fallback.resolve_frame(bridged.records, baselines, contract)
        pack_pan_batches(resolved.readings, baselines, pad_to_max=True, cutoff_ts=cutoff_ts)
        return {"readings": len(resolved.readings), "outages": resolved.outage_count}

    def try_rollout(self, proposal: Any, measure_probe: Any = None) -> dict[str, Any]:
        """Adjudicate a contract rollout proposal and return the reviewable journal row."""
        decision = self.rollout.adjudicate(proposal, measure_probe=measure_probe)
        return {
            "journal_id": decision.journal_id,
            "decision": decision.decision,
            "status_code": decision.status_code,
            "reason": decision.reason,
            "previous_version": decision.previous_version,
            "resulting_version": decision.resulting_version,
            "from_schema": decision.from_schema,
            "to_schema": decision.to_schema,
            "previous_config_hash": decision.previous_config_hash,
            "new_config_hash": decision.new_config_hash,
            "invalidated_stages": list(decision.invalidated_stages),
            "budget": asdict(decision.budget) if decision.budget is not None else None,
            "journal": decision.journal,
        }

    def rollback_rollout(self, journal_id: str, reason: str = "manual") -> dict[str, Any]:
        decision = self.rollout.rollback(journal_id, reason=reason)
        return {
            "journal_id": decision.journal_id,
            "decision": decision.decision,
            "status_code": decision.status_code,
            "reason": decision.reason,
            "previous_version": decision.previous_version,
            "resulting_version": decision.resulting_version,
            "from_schema": decision.from_schema,
            "to_schema": decision.to_schema,
            "previous_config_hash": decision.previous_config_hash,
            "new_config_hash": decision.new_config_hash,
            "invalidated_stages": list(decision.invalidated_stages),
            "journal": decision.journal,
        }

    def inspect_rollout_journal(self, limit: int = 50) -> dict[str, Any]:
        return self.rollout.inspect_journal(limit=limit)

    def upgrade_brine_contract(self, updates: dict[str, Any], expected_version: int) -> dict[str, Any]:
        receipt = self.vault.upgrade_contract(updates=updates, expected_version=expected_version)
        return {
            "status_code": receipt.status_code,
            "previous_version": receipt.previous_version,
            "previous_config_hash": receipt.previous_config_hash,
            "new_version": receipt.snapshot.contract_version,
            "new_config_hash": receipt.snapshot.config_hash,
            "invalidated_stages": list(receipt.invalidated_stages),
            "snapshot": asdict(receipt.snapshot),
        }

    def inspect_audit_logs(self, limit: int = 20) -> dict[str, Any]:
        return asdict(self.audit.list_audit_ledger(limit=limit))

    def probe_leakage_and_outage(
        self,
        *,
        base_records: list[dict[str, Any]] | None = None,
        mutated_records: list[dict[str, Any]] | None = None,
        cutoff_ts: int | None = None,
        probe_cases: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if base_records is not None and mutated_records is not None and cutoff_ts is not None:
            out["leakage_probe"] = asdict(
                compare_future_counterfactual(base_records, mutated_records, cutoff_ts=cutoff_ts)
            )
        if probe_cases is not None:
            out["outage_probe"] = asdict(probe_outage_recall_and_ece(probe_cases))
        return out
