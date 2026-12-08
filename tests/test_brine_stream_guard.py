"""Unit tests for brine_stream_guard subsystem."""

from __future__ import annotations

import copy
import math
import unittest

from saltpan_brine_feats.brine_stream_guard.service import (
    BrineStreamGuardError,
    guard_brine_stream,
    verify_temporal_isolation,
)


class TestBrineStreamGuard(unittest.TestCase):
    def _sample_records(self) -> list[dict[str, object]]:
        return [
            {
                "pan_id": "PAN-E01",
                "pan_stage": "evap_primary",
                "obs_ts": 1000,
                "schema_version": "baume_v2",
                "raw_baume": 11.5,
                "brine_temp_c": 28.0,
                "wind_mps": 3.5,
                "solar_wm2": 620.0,
                "future_harvest_yield_kg": 420.0,
                "label_ts": 2500,
            },
            {
                "pan_id": "PAN-C01",
                "pan_stage": "concentrator",
                "obs_ts": 1500,
                "schema_version": "baume_v1",
                "raw_baume": 20.5,
                "brine_temp_c": 30.5,
                "wind_mps": 4.0,
                "solar_wm2": 700.0,
                "harvest_yield_kg": 310.0,
                "label_ts": 1600,
            },
            {
                "pan_id": "PAN-FUT",
                "pan_stage": "crystallizer",
                "obs_ts": 2200,
                "schema_version": "baume_v2",
                "raw_baume": 27.0,
                "brine_temp_c": 32.0,
            },
        ]

    def test_future_mutation_does_not_alter_past_features(self) -> None:
        base = self._sample_records()
        mutated = copy.deepcopy(base)
        mutated[0]["future_harvest_yield_kg"] = 99999.0
        mutated[2]["raw_baume"] = 33.0
        mutated.append({"pan_id": "PAN-EXTRA-FUT", "obs_ts": 5000, "raw_baume": 29.0, "brine_temp_c": 35.0})

        res = verify_temporal_isolation(base, mutated, cutoff_ts=2000)
        self.assertTrue(res["identical_safe_observations"])
        self.assertEqual(res["base_safe_count"], 2)
        self.assertEqual(res["mutated_safe_count"], 2)

    def test_future_label_stripped_but_historical_label_kept(self) -> None:
        part = guard_brine_stream(self._sample_records(), cutoff_ts=2000)
        self.assertEqual(part.status_code, "LEAKS_STRIPPED")
        by_pan = {o.pan_id: o for o in part.safe_observations}
        self.assertIsNone(by_pan["PAN-E01"].historical_harvest_kg)
        self.assertEqual(by_pan["PAN-C01"].historical_harvest_kg, 310.0)
        reasons = {b.pan_id: b.reason_code for b in part.blocked_records}
        self.assertEqual(reasons["PAN-E01"], "FUTURE_LABEL_LEAK_BLOCKED")
        self.assertEqual(reasons["PAN-FUT"], "FUTURE_OBS_QUARANTINED")

    def test_non_finite_reading_isolated_without_crashing_stream(self) -> None:
        rows = self._sample_records() + [
            {"pan_id": "PAN-NAN", "obs_ts": 1100, "raw_baume": math.nan, "brine_temp_c": 29.0}
        ]
        part = guard_brine_stream(rows, cutoff_ts=2000)
        self.assertEqual(len(part.safe_observations), 2)
        self.assertTrue(any(b.pan_id == "PAN-NAN" and b.reason_code == "NON_FINITE_TELEMETRY" for b in part.blocked_records))

    def test_outage_none_baume_preserved_as_safe_observation(self) -> None:
        rows = [{"pan_id": "PAN-OUT", "obs_ts": 1200, "raw_baume": None, "brine_temp_c": 28.0, "refractometer_brix": 22.0}]
        part = guard_brine_stream(rows, cutoff_ts=2000)
        self.assertEqual(len(part.safe_observations), 1)
        self.assertIsNone(part.safe_observations[0].raw_baume)

    def test_invalid_cutoff_ts_raises_guard_error(self) -> None:
        with self.assertRaises(BrineStreamGuardError) as ctx:
            guard_brine_stream([], cutoff_ts=0)
        self.assertEqual(ctx.exception.reason_code, "INVALID_CUTOFF_TS")

    def test_empty_records_returns_empty_stream_status(self) -> None:
        part = guard_brine_stream([], cutoff_ts=1700000000)
        self.assertEqual(part.status_code, "EMPTY_STREAM")
        self.assertEqual(len(part.safe_observations), 0)


if __name__ == "__main__":
    unittest.main()
