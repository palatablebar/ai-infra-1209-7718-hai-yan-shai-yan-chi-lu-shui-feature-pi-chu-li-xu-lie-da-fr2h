"""Contracts for historical evaporation pan Welford statistics."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class WelfordAccumulatorState:
    """One-pass Welford summary for a single metric within a pan stage."""

    metric_name: str
    sample_count: int
    mean: float
    variance: float
    safe_std: float
    zero_variance_guarded: bool


@dataclass(frozen=True)
class HistoricalPanBaseline:
    """Per-pan-stage locked Welford baseline fitted solely on historical window <= cutoff_ts."""

    pan_stage: str
    cutoff_ts: int
    eps: float
    baume_stat: WelfordAccumulatorState
    temp_stat: WelfordAccumulatorState
    evap_index_stat: WelfordAccumulatorState
    last_baume_by_pan: dict[str, float]
