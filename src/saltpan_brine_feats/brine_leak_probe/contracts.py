"""Contracts for temporal leakage counterfactual probes and outage calibration metrics."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class TemporalLeakageProbeResult:
    """Counterfactual verification proving future label mutations leave past stats unchanged."""

    cutoff_ts: int
    zero_leakage_verified: bool
    max_baseline_mean_diff: float
    max_baseline_var_diff: float
    blocked_future_items: int
    status_code: str


@dataclass(frozen=True)
class OutageDetectionReport:
    """Calibration and precision-recall diagnostics with empty-outage-bucket safety."""

    total_samples: int
    positive_outage_count: int
    status_code: str
    precision: float
    recall: float
    f1_score: float
    pr_auc: float
    ece_score: float
    warnings: tuple[str, ...] = field(default_factory=tuple)
