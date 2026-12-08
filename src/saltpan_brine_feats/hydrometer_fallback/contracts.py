"""Contracts for three-tier hydrometer fallback and OOD confidence gating."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ResolvedBrineReading:
    """Resolved brine reading after outage fallback and OOD calibration gating."""

    pan_id: str
    pan_stage: str
    obs_ts: int
    baume_compensated: float
    salinity_g_per_l: float
    evap_drive_index: float
    baume_bin_id: int
    brine_temp_c: float
    fallback_tier: str
    ood_distance: float
    calibrated_confidence: float
    ood_rejected: bool
    reason_code: str


@dataclass(frozen=True)
class FallbackResolutionFrame:
    """Batch resolution frame bound to contract config_hash."""

    contract_version: int
    config_hash: str
    cache_status: str
    readings: tuple[ResolvedBrineReading, ...]
    outage_count: int
    ood_rejected_count: int
    warnings: tuple[str, ...] = field(default_factory=tuple)
