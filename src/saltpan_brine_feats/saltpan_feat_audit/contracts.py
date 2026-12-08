"""Contracts for brine feature provenance audit records and contract consistency reports."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class FeatureAuditRecord:
    """Persisted feature batch provenance entry bound to a contract config_hash."""

    audit_id: str
    batch_id: str
    contract_version: int
    config_hash: str
    audit_status: str
    pan_count: int
    outage_count: int
    ood_rejected_count: int
    leaks_blocked_count: int
    recorded_at: str


@dataclass(frozen=True)
class FeatureLedgerSummary:
    """Aggregate report of feature audit history and expired stage cache keys."""

    total_entries: int
    active_contract_version: int
    active_config_hash: str
    is_degraded: bool
    entries: tuple[FeatureAuditRecord, ...] = field(default_factory=tuple)
    expired_stage_keys: tuple[str, ...] = field(default_factory=tuple)
