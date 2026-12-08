"""Strict causal boundary enforcement preventing future harvest labels from leaking into features."""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

from saltpan_brine_feats.schema_math import RETIRED_SCHEMAS

from .contracts import (
    VALID_PAN_STAGES,
    VALID_SCHEMAS,
    BrineObservation,
    GuardedStreamPartition,
    StrippedLeakRecord,
)


class BrineStreamGuardError(ValueError):
    """Raised when cutoff_ts or incoming brine stream structure is invalid."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code
        self.message = message


def _optional_finite(raw: Any, field_name: str) -> float | None:
    if raw is None:
        return None
    val = float(raw)
    if not math.isfinite(val):
        raise BrineStreamGuardError("NON_FINITE_TELEMETRY", f"Non-finite {field_name}: {raw!r}")
    return val


def _required_finite(raw: Any, field_name: str, default: float | None = None) -> float:
    if raw is None:
        if default is not None:
            return default
        raise BrineStreamGuardError("MISSING_TELEMETRY", f"Missing required numeric field {field_name}")
    val = float(raw)
    if not math.isfinite(val):
        raise BrineStreamGuardError("NON_FINITE_TELEMETRY", f"Non-finite {field_name}: {raw!r}")
    return val


def guard_brine_stream(
    raw_records: Sequence[Mapping[str, Any]],
    cutoff_ts: int,
) -> GuardedStreamPartition:
    """Filter observations to obs_ts <= cutoff_ts and strip any label with label_ts > cutoff_ts."""
    if not isinstance(cutoff_ts, int) or cutoff_ts <= 0:
        raise BrineStreamGuardError("INVALID_CUTOFF_TS", f"cutoff_ts must be positive integer, got {cutoff_ts!r}")

    safe_obs: list[BrineObservation] = []
    blocked: list[StrippedLeakRecord] = []
    warnings: list[str] = []

    for idx, row in enumerate(raw_records):
        if not isinstance(row, Mapping):
            blocked.append(StrippedLeakRecord(f"row-{idx}", 0, None, "MALFORMED_RECORD", "Not a JSON object."))
            continue
        pan_id = str(row.get("pan_id") or "").strip()
        if not pan_id:
            blocked.append(StrippedLeakRecord(f"row-{idx}", 0, None, "MISSING_PAN_ID", "pan_id is empty."))
            continue

        try:
            obs_ts = int(row.get("obs_ts"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            blocked.append(StrippedLeakRecord(pan_id, 0, None, "INVALID_OBS_TS", "obs_ts must be integer."))
            continue

        if obs_ts > cutoff_ts:
            blocked.append(
                StrippedLeakRecord(
                    pan_id=pan_id,
                    obs_ts=obs_ts,
                    label_ts=None,
                    reason_code="FUTURE_OBS_QUARANTINED",
                    detail=f"obs_ts={obs_ts} exceeds cutoff_ts={cutoff_ts}",
                )
            )
            continue

        stage = str(row.get("pan_stage") or "evap_primary").strip().lower()
        if stage not in VALID_PAN_STAGES:
            warnings.append(f"UNKNOWN_STAGE:{pan_id}:{stage}")
            stage = "evap_primary"

        schema_ver = str(row.get("schema_version") or "baume_v2").strip().lower()
        if schema_ver in RETIRED_SCHEMAS:
            # Retired-generation parameters must never leak into live production output.
            blocked.append(
                StrippedLeakRecord(
                    pan_id=pan_id,
                    obs_ts=obs_ts,
                    label_ts=None,
                    reason_code="DEPRECATED_SCHEMA_CONTAINED",
                    detail=f"schema_version={schema_ver} is retired and cannot be bridged",
                )
            )
            continue
        if schema_ver not in VALID_SCHEMAS:
            blocked.append(
                StrippedLeakRecord(
                    pan_id=pan_id,
                    obs_ts=obs_ts,
                    label_ts=None,
                    reason_code="UNKNOWN_SCHEMA_CONTAINED",
                    detail=f"schema_version={schema_ver} is not a recognized generation",
                )
            )
            warnings.append(f"UNKNOWN_SCHEMA:{pan_id}:{schema_ver}")
            continue

        try:
            raw_baume = _optional_finite(row.get("raw_baume"), "raw_baume")
            temp_c = _required_finite(row.get("brine_temp_c", 25.0), "brine_temp_c", default=25.0)
            wind_mps = max(0.0, _required_finite(row.get("wind_mps", 2.5), "wind_mps", default=2.5))
            solar_wm2 = max(0.0, _required_finite(row.get("solar_wm2", 500.0), "solar_wm2", default=500.0))
            brix = _optional_finite(row.get("refractometer_brix"), "refractometer_brix")
        except BrineStreamGuardError as exc:
            blocked.append(StrippedLeakRecord(pan_id, obs_ts, None, exc.reason_code, exc.message))
            continue

        # Strip future harvest labels while keeping the causal sensor reading itself
        raw_label_ts = row.get("label_ts")
        raw_harvest = row.get("future_harvest_yield_kg", row.get("harvest_yield_kg"))
        historical_harvest: float | None = None
        if raw_harvest is not None:
            parsed_label_ts = int(raw_label_ts) if raw_label_ts is not None else obs_ts + 86400
            if parsed_label_ts > cutoff_ts:
                blocked.append(
                    StrippedLeakRecord(
                        pan_id=pan_id,
                        obs_ts=obs_ts,
                        label_ts=parsed_label_ts,
                        reason_code="FUTURE_LABEL_LEAK_BLOCKED",
                        detail=f"Stripped harvest label at label_ts={parsed_label_ts} > cutoff_ts={cutoff_ts}",
                    )
                )
            else:
                historical_harvest = _optional_finite(raw_harvest, "harvest_yield_kg")

        safe_obs.append(
            BrineObservation(
                pan_id=pan_id,
                pan_stage=stage,
                obs_ts=obs_ts,
                schema_version=schema_ver,
                raw_baume=raw_baume,
                brine_temp_c=temp_c,
                wind_mps=wind_mps,
                solar_wm2=solar_wm2,
                refractometer_brix=brix,
                historical_harvest_kg=historical_harvest,
            )
        )

    safe_obs.sort(key=lambda item: (item.obs_ts, item.pan_id))
    status = "EMPTY_STREAM" if not safe_obs else ("LEAKS_STRIPPED" if blocked else "SAFE_STREAM")
    return GuardedStreamPartition(
        cutoff_ts=cutoff_ts,
        safe_observations=tuple(safe_obs),
        blocked_records=tuple(blocked),
        warnings=tuple(dict.fromkeys(warnings)),
        status_code=status,
    )


def verify_temporal_isolation(
    records_base: Sequence[Mapping[str, Any]],
    records_future_mutated: Sequence[Mapping[str, Any]],
    cutoff_ts: int,
) -> dict[str, Any]:
    """Compare guarded partitions across future-mutated copies to confirm zero temporal leakage."""
    part_a = guard_brine_stream(records_base, cutoff_ts)
    part_b = guard_brine_stream(records_future_mutated, cutoff_ts)
    identical = part_a.safe_observations == part_b.safe_observations
    return {
        "cutoff_ts": cutoff_ts,
        "identical_safe_observations": identical,
        "base_safe_count": len(part_a.safe_observations),
        "mutated_safe_count": len(part_b.safe_observations),
        "base_blocked_count": len(part_a.blocked_records),
        "mutated_blocked_count": len(part_b.blocked_records),
    }
