"""Contracts for bridged multi-version brine feature records and DAG topology metadata."""

from __future__ import annotations

from dataclasses import dataclass, field


BASE_TELEMETRY_FIELDS = frozenset({"raw_baume", "brine_temp_c", "wind_mps", "solar_wm2"})


@dataclass(frozen=True)
class BridgedFeatureRecord:
    """Normalized v2-compatible brine record produced from v1 or v2 telemetry."""

    pan_id: str
    pan_stage: str
    obs_ts: int
    source_schema: str
    raw_baume: float | None
    baume_compensated: float | None
    salinity_g_per_l: float | None
    evap_drive_index: float | None
    baume_bin_id: int | None
    brine_temp_c: float
    wind_mps: float
    solar_wm2: float
    refractometer_brix: float | None
    sensor_outage: bool


@dataclass(frozen=True)
class BridgedBrineFrame:
    """Batch of bridged brine records bound to active contract config_hash and DAG order."""

    contract_version: int
    config_hash: str
    cache_status: str
    execution_order: tuple[str, ...]
    records: tuple[BridgedFeatureRecord, ...]
    warnings: tuple[str, ...] = field(default_factory=tuple)
