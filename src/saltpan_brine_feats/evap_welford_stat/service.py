"""One-pass Welford statistical fitting strictly bounded to historical window <= cutoff_ts."""

from __future__ import annotations

import math
from collections import defaultdict
from typing import Iterable, Mapping, Sequence

from saltpan_brine_feats.brine_stream_guard.contracts import BrineObservation

from .contracts import HistoricalPanBaseline, WelfordAccumulatorState


def welford_reduce(values: Iterable[float], metric_name: str, eps: float = 1e-8) -> WelfordAccumulatorState:
    """Compute one-pass Welford mean and variance with eps inside sqrt(var + eps)."""
    if eps <= 0.0 or not math.isfinite(eps):
        raise ValueError(f"eps must be positive and finite, got {eps}")

    n = 0
    mean = 0.0
    m2 = 0.0
    for item in values:
        x = float(item)
        if not math.isfinite(x):
            raise ValueError(f"Non-finite metric value in {metric_name}: {x}")
        n += 1
        delta = x - mean
        mean += delta / n
        m2 += delta * (x - mean)

    if n == 0:
        return WelfordAccumulatorState(
            metric_name=metric_name,
            sample_count=0,
            mean=0.0,
            variance=0.0,
            safe_std=math.sqrt(eps),
            zero_variance_guarded=True,
        )

    variance = max(0.0, m2 / n)
    zero_guarded = variance <= 1e-15
    return WelfordAccumulatorState(
        metric_name=metric_name,
        sample_count=n,
        mean=mean,
        variance=variance,
        safe_std=math.sqrt(variance + eps),
        zero_variance_guarded=zero_guarded,
    )


def _compensated_baume_and_evap(obs: BrineObservation) -> tuple[float, float] | None:
    if obs.raw_baume is None:
        return None
    be20 = obs.raw_baume + 0.045 * (obs.brine_temp_c - 20.0)
    salinity = 10.6 * be20 + 0.18 * (be20 * be20)
    evap_idx = (salinity / 100.0) * (1.0 + 0.12 * obs.wind_mps) * (0.5 + obs.solar_wm2 / 800.0)
    return be20, evap_idx


def fit_historical_pan_stats(
    safe_observations: Sequence[BrineObservation],
    cutoff_ts: int,
    seed_priors: Mapping[str, Mapping[str, float]] | None = None,
    eps: float = 1e-8,
) -> dict[str, HistoricalPanBaseline]:
    """Fit stage-level Welford baselines strictly from historical observations with obs_ts <= cutoff_ts."""
    grouped: dict[str, list[BrineObservation]] = defaultdict(list)
    for obs in safe_observations:
        if obs.obs_ts <= cutoff_ts:
            grouped[obs.pan_stage].append(obs)

    all_stages = set(grouped.keys())
    if seed_priors:
        all_stages.update(seed_priors.keys())
    if not all_stages:
        all_stages = {"evap_primary", "concentrator", "crystallizer"}

    baselines: dict[str, HistoricalPanBaseline] = {}
    for stage in sorted(all_stages):
        rows = sorted(grouped.get(stage, ()), key=lambda r: (r.obs_ts, r.pan_id))
        baume_vals: list[float] = []
        temp_vals: list[float] = []
        evap_vals: list[float] = []
        last_by_pan: dict[str, float] = {}

        for obs in rows:
            temp_vals.append(obs.brine_temp_c)
            derived = _compensated_baume_and_evap(obs)
            if derived is not None:
                be20, evap_idx = derived
                baume_vals.append(be20)
                evap_vals.append(evap_idx)
                last_by_pan[obs.pan_id] = be20

        prior = (seed_priors or {}).get(stage, {})
        if not baume_vals and prior:
            b_mean = float(prior.get("baume_mean", 18.0))
            b_std = max(0.0, float(prior.get("baume_std", 2.0)))
            b_var = b_std * b_std
            b_stat = WelfordAccumulatorState("baume_20", 1, b_mean, b_var, math.sqrt(b_var + eps), b_var <= 1e-15)

            t_mean = float(prior.get("temp_mean", 29.0))
            t_std = max(0.0, float(prior.get("temp_std", 3.0)))
            t_var = t_std * t_std
            t_stat = WelfordAccumulatorState("brine_temp_c", 1, t_mean, t_var, math.sqrt(t_var + eps), t_var <= 1e-15)

            e_mean = float(prior.get("evap_index_mean", 2.0))
            e_std = max(0.0, float(prior.get("evap_index_std", 0.4)))
            e_var = e_std * e_std
            e_stat = WelfordAccumulatorState("evap_drive_index", 1, e_mean, e_var, math.sqrt(e_var + eps), e_var <= 1e-15)
        else:
            b_stat = welford_reduce(baume_vals, "baume_20", eps=eps)
            t_stat = welford_reduce(temp_vals, "brine_temp_c", eps=eps)
            e_stat = welford_reduce(evap_vals, "evap_drive_index", eps=eps)

        baselines[stage] = HistoricalPanBaseline(
            pan_stage=stage,
            cutoff_ts=cutoff_ts,
            eps=eps,
            baume_stat=b_stat,
            temp_stat=t_stat,
            evap_index_stat=e_stat,
            last_baume_by_pan=last_by_pan,
        )

    return baselines


def standardize_value(raw_val: float, stat: WelfordAccumulatorState) -> float:
    """Standardize raw_val against locked Welford stat safely under zero variance."""
    if stat.zero_variance_guarded:
        diff = raw_val - stat.mean
        if abs(diff) <= 1e-12:
            return 0.0
        return diff / stat.safe_std
    return (raw_val - stat.mean) / stat.safe_std


def merge_welford_states(
    state_a: WelfordAccumulatorState,
    state_b: WelfordAccumulatorState,
) -> WelfordAccumulatorState:
    """Merge two disjoint Welford accumulator states via Chan's parallel variance recurrence."""
    if state_a.metric_name != state_b.metric_name:
        raise ValueError(f"Metric mismatch: {state_a.metric_name} != {state_b.metric_name}")
    if state_a.sample_count == 0:
        return state_b
    if state_b.sample_count == 0:
        return state_a

    na = state_a.sample_count
    nb = state_b.sample_count
    n_total = na + nb
    delta = state_b.mean - state_a.mean
    mean_total = state_a.mean + delta * (nb / n_total)
    m2_a = state_a.variance * na
    m2_b = state_b.variance * nb
    m2_total = m2_a + m2_b + (delta * delta) * (na * nb / n_total)
    var_total = max(0.0, m2_total / n_total)
    eps = max(1e-12, (state_a.safe_std * state_a.safe_std) - state_a.variance)
    return WelfordAccumulatorState(
        metric_name=state_a.metric_name,
        sample_count=n_total,
        mean=mean_total,
        variance=var_total,
        safe_std=math.sqrt(var_total + eps),
        zero_variance_guarded=var_total <= 1e-15,
    )


def summarize_baseline_health(baselines: Mapping[str, HistoricalPanBaseline]) -> dict[str, dict[str, object]]:
    """Summarize sample counts and zero-variance guards across fitted stage baselines."""
    report: dict[str, dict[str, object]] = {}
    for stage, base in sorted(baselines.items()):
        report[stage] = {
            "cutoff_ts": base.cutoff_ts,
            "sample_count": base.baume_stat.sample_count,
            "baume_mean": round(base.baume_stat.mean, 6),
            "baume_zero_var": base.baume_stat.zero_variance_guarded,
            "tracked_pans": len(base.last_baume_by_pan),
        }
    return report
