"""Contracts for time-guarded brine observations and isolated future-leak records."""

from __future__ import annotations

from dataclasses import dataclass, field


VALID_PAN_STAGES = ("evap_primary", "concentrator", "crystallizer")
VALID_SCHEMAS = ("baume_v1", "baume_v2")


@dataclass(frozen=True)
class BrineObservation:
    """Point-in-time brine sensor record stripped of any future label leakage."""

    pan_id: str
    pan_stage: str
    obs_ts: int
    schema_version: str
    raw_baume: float | None
    brine_temp_c: float
    wind_mps: float
    solar_wm2: float
    refractometer_brix: float | None
    historical_harvest_kg: float | None = None


@dataclass(frozen=True)
class StrippedLeakRecord:
    """Audit record describing a blocked future observation or future harvest label."""

    pan_id: str
    obs_ts: int
    label_ts: int | None
    reason_code: str
    detail: str


@dataclass(frozen=True)
class GuardedStreamPartition:
    """Time-safe partition strictly honoring obs_ts <= cutoff_ts and label_ts <= cutoff_ts."""

    cutoff_ts: int
    safe_observations: tuple[BrineObservation, ...]
    blocked_records: tuple[StrippedLeakRecord, ...] = field(default_factory=tuple)
    warnings: tuple[str, ...] = field(default_factory=tuple)
    status_code: str = "SAFE_STREAM"
