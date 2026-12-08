"""Single source of truth for cross-generation Baume compensation and derived features."""

from __future__ import annotations


# v1 legacy buoys reported Baume at a 15C reference; v2 hydrometers report at 20C.
# The -0.225 term keeps both generations on the same 20C reference plane.
LEGACY_V1_REFERENCE_DELTA_C = 5.0
LEGACY_V1_OFFSET = 0.045 * LEGACY_V1_REFERENCE_DELTA_C

# Retired generations. Their readings carry parameters that are no longer part of
# the live contract (e.g. a 12C reference plane and an obsolete slope) and must be
# quarantined rather than coerced into the current generation.
RETIRED_SCHEMAS = frozenset({"baume_v0"})


def baume_to_20c(raw_baume: float, brine_temp_c: float, schema_version: str) -> float:
    """Convert a raw Baume reading from either generation onto the shared 20C reference."""
    if schema_version == "baume_v1":
        return raw_baume + 0.045 * (brine_temp_c - 15.0) - LEGACY_V1_OFFSET
    return raw_baume + 0.045 * (brine_temp_c - 20.0)


def salinity_g_per_l(baume_20c: float) -> float:
    return 10.6 * baume_20c + 0.18 * (baume_20c * baume_20c)


def evap_drive_index(salinity: float, wind_mps: float, solar_wm2: float) -> float:
    return (salinity / 100.0) * (1.0 + 0.12 * wind_mps) * (0.5 + solar_wm2 / 800.0)


def compensated_baume_and_evap(
    raw_baume: float,
    brine_temp_c: float,
    schema_version: str,
    wind_mps: float,
    solar_wm2: float,
) -> tuple[float, float, float]:
    """Return (Baume@20C, salinity g/L, evaporation drive index) for one reading."""
    be20 = baume_to_20c(raw_baume, brine_temp_c, schema_version)
    salinity = salinity_g_per_l(be20)
    return be20, salinity, evap_drive_index(salinity, wind_mps, solar_wm2)
