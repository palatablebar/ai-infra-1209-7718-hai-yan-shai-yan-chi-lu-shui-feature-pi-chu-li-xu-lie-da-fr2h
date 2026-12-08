"""Historical-window Welford evaporation statistics with zero-variance protection."""

from .contracts import HistoricalPanBaseline, WelfordAccumulatorState
from .service import fit_historical_pan_stats, welford_reduce

__all__ = [
    "HistoricalPanBaseline",
    "WelfordAccumulatorState",
    "fit_historical_pan_stats",
    "welford_reduce",
]
