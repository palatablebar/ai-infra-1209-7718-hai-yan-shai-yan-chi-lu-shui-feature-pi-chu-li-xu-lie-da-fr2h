"""Feature audit logging service enforcing contract config_hash alignment."""

from __future__ import annotations

import hashlib
from typing import Any

from saltpan_brine_feats.brine_contract_vault.contracts import BrineContractSnapshot
from saltpan_brine_feats.hydrometer_fallback.contracts import FallbackResolutionFrame
from saltpan_brine_feats.pan_batch_packer.contracts import PackedPanBatch
from saltpan_brine_feats.saltpan_store import SaltpanStore, StaleContractFingerprint

from .contracts import FeatureAuditRecord, FeatureLedgerSummary


def _compute_audit_id(batch_id: str, config_hash: str, pan_ids: list[str]) -> str:
    payload = f"{batch_id}:{config_hash}:{','.join(sorted(pan_ids))}"
    return "audit-" + hashlib.sha256(payload.encode("utf-8")).hexdigest()[:12]


class SaltpanFeatAuditService:
    """Persists feature lineage records and verifies stage cache alignment."""

    STAGE_KEY = "saltpan_feat_audit"

    def __init__(self, store: SaltpanStore) -> None:
        self.store = store

    def record_feature_batch(
        self,
        batch_id: str,
        contract: BrineContractSnapshot,
        fallback_frame: FallbackResolutionFrame,
        packed_batch: PackedPanBatch,
        leaks_blocked_count: int,
    ) -> FeatureAuditRecord:
        """Persist feature batch provenance only if config_hash matches active contract."""
        active = self.store.fetch_active_contract()
        if contract.config_hash != active.config_hash or fallback_frame.config_hash != active.config_hash:
            raise StaleContractFingerprint(fallback_frame.config_hash, active.config_hash)

        pan_ids = [seq.pan_id for seq in packed_batch.sequences]
        audit_id = _compute_audit_id(batch_id, contract.config_hash, pan_ids)
        tier_counts: dict[str, int] = {}
        for reading in fallback_frame.readings:
            tier_counts[reading.fallback_tier] = tier_counts.get(reading.fallback_tier, 0) + 1

        status = (
            "EMPTY_BATCH"
            if packed_batch.batch_size == 0
            else ("DEGRADED_MEMORY_STORE" if self.store.is_degraded else "RECORDED")
        )
        summary_payload = {
            "pan_count": packed_batch.batch_size,
            "max_seq_len": packed_batch.max_seq_len,
            "outage_count": fallback_frame.outage_count,
            "ood_rejected_count": fallback_frame.ood_rejected_count,
            "leaks_blocked_count": leaks_blocked_count,
            "tier_counts": dict(sorted(tier_counts.items())),
        }
        saved = self.store.append_audit_entry(
            audit_id=audit_id,
            batch_id=batch_id,
            expected_config_hash=contract.config_hash,
            audit_status=status,
            summary=summary_payload,
        )
        self.store.save_stage_state(
            stage_key=self.STAGE_KEY,
            config_hash=active.config_hash,
            contract_version=active.contract_version,
            state={
                "last_audit_id": audit_id,
                "batch_id": batch_id,
                "pan_count": packed_batch.batch_size,
            },
        )
        return FeatureAuditRecord(
            audit_id=str(saved["audit_id"]),
            batch_id=str(saved["batch_id"]),
            contract_version=int(saved["contract_version"]),
            config_hash=str(saved["config_hash"]),
            audit_status=str(saved["audit_status"]),
            pan_count=packed_batch.batch_size,
            outage_count=fallback_frame.outage_count,
            ood_rejected_count=fallback_frame.ood_rejected_count,
            leaks_blocked_count=leaks_blocked_count,
            recorded_at=str(saved["recorded_at"]),
        )

    def list_audit_ledger(self, limit: int = 20) -> FeatureLedgerSummary:
        """Inspect persisted audit rows and identify any expired stage cache keys."""
        active = self.store.fetch_active_contract()
        raw_rows = self.store.query_audit_entries(limit=limit)
        records = tuple(
            FeatureAuditRecord(
                audit_id=str(r["audit_id"]),
                batch_id=str(r["batch_id"]),
                contract_version=int(r["contract_version"]),
                config_hash=str(r["config_hash"]),
                audit_status=str(r["audit_status"]),
                pan_count=int(r["summary"].get("pan_count", 0)),
                outage_count=int(r["summary"].get("outage_count", 0)),
                ood_rejected_count=int(r["summary"].get("ood_rejected_count", 0)),
                leaks_blocked_count=int(r["summary"].get("leaks_blocked_count", 0)),
                recorded_at=str(r["recorded_at"]),
            )
            for r in raw_rows
        )
        expired: list[str] = []
        for stage_key in SaltpanStore.PROPAGATED_STAGES:
            st = self.store.load_stage_state(stage_key)
            if st is not None and (
                st["validity_state"] != "ACTIVE" or st["config_hash"] != active.config_hash
            ):
                expired.append(stage_key)

        return FeatureLedgerSummary(
            total_entries=len(records),
            active_contract_version=active.contract_version,
            active_config_hash=active.config_hash,
            is_degraded=self.store.is_degraded,
            entries=records,
            expired_stage_keys=tuple(expired),
        )

    def summarize_tier_distribution(self, limit: int = 50) -> dict[str, Any]:
        """Summarize fallback tier frequencies and OOD rejection totals across audit history."""
        active = self.store.fetch_active_contract()
        rows = self.store.query_audit_entries(limit=limit)
        tier_totals: dict[str, int] = {}
        stale_entries = 0
        total_outages = 0
        total_oods = 0
        total_leaks_blocked = 0

        for row in rows:
            if str(row["config_hash"]) != active.config_hash:
                stale_entries += 1
            summary = row["summary"]
            total_outages += int(summary.get("outage_count", 0))
            total_oods += int(summary.get("ood_rejected_count", 0))
            total_leaks_blocked += int(summary.get("leaks_blocked_count", 0))
            for tier_name, cnt in (summary.get("tier_counts") or {}).items():
                tier_totals[str(tier_name)] = tier_totals.get(str(tier_name), 0) + int(cnt)

        return {
            "active_contract_version": active.contract_version,
            "active_config_hash": active.config_hash,
            "inspected_entries": len(rows),
            "stale_fingerprint_entries": stale_entries,
            "total_outages": total_outages,
            "total_ood_rejected": total_oods,
            "total_leaks_blocked": total_leaks_blocked,
            "tier_counts": dict(sorted(tier_totals.items())),
        }

    def verify_entry_lineage(self, audit_id: str) -> dict[str, Any]:
        """Check whether an audit entry aligns with the currently active contract fingerprint."""
        active = self.store.fetch_active_contract()
        for row in self.store.query_audit_entries(limit=100):
            if str(row["audit_id"]) == audit_id:
                return {
                    "found": True,
                    "audit_id": audit_id,
                    "contract_version": int(row["contract_version"]),
                    "matches_active_contract": str(row["config_hash"]) == active.config_hash,
                    "audit_status": str(row["audit_status"]),
                }
        return {"found": False, "audit_id": audit_id, "matches_active_contract": False}
