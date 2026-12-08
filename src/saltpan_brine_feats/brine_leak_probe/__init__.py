"""Leakage counterfactual probe, OOD calibration ECE, and empty outage bucket safety checks."""

from .contracts import OutageDetectionReport, TemporalLeakageProbeResult
from .service import (
    compare_future_counterfactual,
    evaluate_outage_calibration,
    probe_outage_recall_and_ece,
)

__all__ = [
    "OutageDetectionReport",
    "TemporalLeakageProbeResult",
    "compare_future_counterfactual",
    "evaluate_outage_calibration",
    "probe_outage_recall_and_ece",
]
