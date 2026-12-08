"""Unit tests for evap_welford_stat subsystem."""

from __future__ import annotations

import math
import unittest
from decimal import Decimal

from saltpan_brine_feats.brine_stream_guard.contracts import BrineObservation
from saltpan_brine_feats.evap_welford_stat.service import (
    fit_historical_pan_stats,
    merge_welford_states,
    standardize_value,
    summarize_baseline_health,
    welford_reduce,
)


class TestEvapWelfordStat(unittest.TestCase):
    def _obs(self, pan_id: str, stage: str, ts: int, baume: float, temp: float = 30.0) -> BrineObservation:
        return BrineObservation(
            pan_id=pan_id,
            pan_stage=stage,
            obs_ts=ts,
            schema_version="baume_v2",
            raw_baume=baume,
            brine_temp_c=temp,
            wind_mps=3.5,
            solar_wm2=650.0,
            refractometer_brix=None,
        )

    def test_large_offset_and_constant_series(self) -> None:
        # 1e5 offset breaks naive E[x^2] - E[x]^2 cancellation; Welford matches Decimal oracle
        vals = [100000.002, 100000.004, 100000.006, 100000.008]
        st = welford_reduce(vals, "baume_20", eps=1e-12)
        d_vals = [Decimal(str(v)) for v in vals]
        d_mean = sum(d_vals) / Decimal(len(d_vals))
        d_var = sum((x - d_mean) ** 2 for x in d_vals) / Decimal(len(d_vals))
        self.assertAlmostEqual(st.mean, float(d_mean), places=9)
        self.assertAlmostEqual(st.variance, float(d_var), places=11)
        merged = merge_welford_states(welford_reduce(vals[:2], "baume_20", 1e-12), welford_reduce(vals[2:], "baume_20", 1e-12))
        self.assertAlmostEqual(merged.mean, st.mean, places=9)
        self.assertAlmostEqual(merged.variance, st.variance, places=11)

        const_st = welford_reduce([20.0, 20.0, 20.0], "const_baume", eps=1e-8)
        self.assertTrue(const_st.zero_variance_guarded)
        self.assertEqual(standardize_value(20.0, const_st), 0.0)

    def test_historical_fit_ignores_observations_beyond_cutoff(self) -> None:
        obs = [
            self._obs("PAN-1", "concentrator", 1000, 20.0),
            self._obs("PAN-2", "concentrator", 1500, 22.0),
            self._obs("PAN-3", "concentrator", 2500, 99.0),
        ]
        baselines = fit_historical_pan_stats(obs, cutoff_ts=2000)
        self.assertEqual(baselines["concentrator"].baume_stat.sample_count, 2)
        self.assertAlmostEqual(baselines["concentrator"].baume_stat.mean, 21.45, places=6)

    def test_seed_priors_used_when_stage_has_no_observations(self) -> None:
        priors = {
            "crystallizer": {
                "baume_mean": 26.0,
                "baume_std": 0.8,
                "temp_mean": 32.0,
                "temp_std": 2.0,
                "evap_index_mean": 3.4,
                "evap_index_std": 0.3,
            }
        }
        baselines = fit_historical_pan_stats([], cutoff_ts=2000, seed_priors=priors)
        self.assertEqual(baselines["crystallizer"].baume_stat.mean, 26.0)

    def test_last_baume_by_pan_tracks_latest_historical_reading(self) -> None:
        obs = [
            self._obs("PAN-1", "evap_primary", 1000, 10.0, temp=20.0),
            self._obs("PAN-1", "evap_primary", 1500, 12.5, temp=20.0),
        ]
        baselines = fit_historical_pan_stats(obs, cutoff_ts=2000)
        self.assertAlmostEqual(baselines["evap_primary"].last_baume_by_pan["PAN-1"], 12.5, places=6)

    def test_empty_values_returns_zero_guarded_stat(self) -> None:
        st = welford_reduce([], "empty", eps=1e-8)
        self.assertEqual(st.sample_count, 0)
        self.assertTrue(st.zero_variance_guarded)
        self.assertAlmostEqual(st.safe_std, math.sqrt(1e-8), places=12)

    def test_non_finite_or_invalid_eps_raises(self) -> None:
        with self.assertRaises(ValueError):
            welford_reduce([1.0, math.nan], "bad")
        with self.assertRaises(ValueError):
            welford_reduce([1.0], "bad", eps=-1e-5)


if __name__ == "__main__":
    unittest.main()
