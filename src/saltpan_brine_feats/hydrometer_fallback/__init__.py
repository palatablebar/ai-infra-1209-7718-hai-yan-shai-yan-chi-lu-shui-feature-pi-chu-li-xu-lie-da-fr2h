"""Three-tier Baume hydrometer outage fallback and calibrated OOD spike rejection subsystem."""

from .contracts import FallbackResolutionFrame, ResolvedBrineReading
from .service import HydrometerFallbackService, compute_calibrated_ood_score

__all__ = [
    "FallbackResolutionFrame",
    "HydrometerFallbackService",
    "ResolvedBrineReading",
    "compute_calibrated_ood_score",
]
