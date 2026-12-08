"""Unit tests for hydrometer_fallback subsystem."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from saltpan_brine_feats.baume_schema_bridge.contracts import BridgedFeatureRecord
from saltpan_brine_feats.brine_contract_vault.contracts import BrineContractSnapshot
from saltpan_brine_feats.brine_contract_vault.service import BrineContractVaultService
from saltpan_brine_feats.evap_welford_stat.contracts import HistoricalPanBaseline, WelfordAccumulatorState
from saltpan_brine_feats.hydrometer_fallback.service import (
    HydrometerFallbackService,
    compute_calibrated_ood_score,
)
from saltpan_brine_feats.saltpan_store import SaltpanStore


class TestHydrometerFallback(unittest.TestCase):
    def _contract(self, thr: float = 4.2, temp: float = 1.15) -> BrineContractSnapshot:
        return BrineContractSnapshot(
            contract_version=1,
            config_hash="hash-fb",
            active_schema="baume_v2",
            baume_bin_edges=(0.0, 12.0, 18.5, 24.0, 26.5, 32.0),
            ood_mahalanobis_threshold=thr,
            calibration_temperature=temp,
            lag_decay_alpha=0.70,
            welford_eps=1e-8,
            transform_dag={"baume_compensated": ("raw_baume", "brine_temp_c")},
            activated_at="2026-12-07T00:00:00Z",
        )

    def _baseline(self) -> dict[str, HistoricalPanBaseline]:
        return {
            "concentrator": HistoricalPanBaseline(
                pan_stage="concentrator",
                cutoff_ts=1733550000,
                eps=1e-8,
                baume_stat=WelfordAccumulatorState("baume_20", 10, 20.5, 1.0, 1.0, False),
                temp_stat=WelfordAccumulatorState("brine_temp_c", 10, 30.0, 4.0, 2.0, False),
                evap_index_stat=WelfordAccumulatorState("evap_drive_index", 10, 5.9, 0.64, 0.8, False),
                last_baume_by_pan={"PAN-LAG": 22.0},
            )
        }

    def _rec(self, pan_id: str, baume: float | None, brix: float | None = None) -> BridgedFeatureRecord:
        outage = baume is None
        sal = (10.6 * baume + 0.18 * baume * baume) if baume is not None else None
        evap = (sal / 100.0) * 1.48 * 1.375 if sal is not None else None
        return BridgedFeatureRecord(
            pan_id=pan_id,
            pan_stage="concentrator",
            obs_ts=1733549000,
            source_schema="baume_v2",
            raw_baume=baume,
            baume_compensated=baume,
            salinity_g_per_l=sal,
            evap_drive_index=evap,
            baume_bin_id=2 if baume is not None else None,
            brine_temp_c=30.0,
            wind_mps=4.0,
            solar_wm2=700.0,
            refractometer_brix=brix,
            sensor_outage=outage,
        )

    def test_ood_spike_rejected_with_calibration(self) -> None:
        svc = HydrometerFallbackService()
        frame = svc.resolve_frame([self._rec("PAN-SPIKE", 52.0)], self._baseline(), self._contract())
        self.assertEqual(frame.ood_rejected_count, 1)
        r = frame.readings[0]
        self.assertTrue(r.ood_rejected)
        self.assertEqual(r.reason_code, "OOD_HYDROMETER_REJECTED")
        self.assertLessEqual(r.calibrated_confidence, 0.05)
        # Corrupted reading replaced with safe stage baseline mean
        self.assertAlmostEqual(r.baume_compensated, 20.5, places=6)

    def test_three_tier_fallback_priority(self) -> None:
        svc = HydrometerFallbackService()
        records = [
            self._rec("PAN-T1", None, brix=38.0),
            self._rec("PAN-LAG", None, brix=None),
            self._rec("PAN-NEW", None, brix=None),
        ]
        frame = svc.resolve_frame(records, self._baseline(), self._contract())
        self.assertEqual(frame.outage_count, 3)
        self.assertEqual(frame.readings[0].fallback_tier, "TIER_1_REFRACTOMETER")
        self.assertAlmostEqual(frame.readings[0].baume_compensated, 0.55 * 38.0, places=6)
        self.assertEqual(frame.readings[1].fallback_tier, "TIER_2_LAGGED_DECAY")
        self.assertAlmostEqual(frame.readings[1].baume_compensated, 0.7 * 22.0 + 0.3 * 20.5, places=6)
        self.assertEqual(frame.readings[2].fallback_tier, "TIER_3_STAGE_BASELINE")
        self.assertAlmostEqual(frame.readings[2].baume_compensated, 20.5, places=6)

    def test_live_in_distribution_reading_passes_with_high_confidence(self) -> None:
        svc = HydrometerFallbackService()
        frame = svc.resolve_frame([self._rec("PAN-OK", 20.8)], self._baseline(), self._contract())
        r = frame.readings[0]
        self.assertFalse(r.ood_rejected)
        self.assertEqual(r.fallback_tier, "PRIMARY_LIVE")
        self.assertGreater(r.calibrated_confidence, 0.9)

    def test_temperature_scales_ood_confidence_margin(self) -> None:
        base = self._baseline()["concentrator"]
        _, conf_sharp, _ = compute_calibrated_ood_score(21.0, 30.0, 6.0, base, temperature=0.5, ood_threshold=4.2)
        _, conf_soft, _ = compute_calibrated_ood_score(21.0, 30.0, 6.0, base, temperature=3.0, ood_threshold=4.2)
        self.assertGreater(conf_sharp, conf_soft)

    def test_cache_invalidated_when_contract_upgrades(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "fb.sqlite")
            vault = BrineContractVaultService(store)
            svc = HydrometerFallbackService(store)
            recs = [self._rec("PAN-C", 24.5)]
            bases = self._baseline()

            c1 = vault.get_active_contract()
            r1 = svc.resolve_frame(recs, bases, c1)
            self.assertEqual(r1.cache_status, "COMPUTED_AND_CACHED")
            r2 = svc.resolve_frame(recs, bases, c1)
            self.assertEqual(r2.cache_status, "CACHE_HIT")

            up = vault.upgrade_contract({"ood_mahalanobis_threshold": 1.5}, expected_version=1)
            r3 = svc.resolve_frame(recs, bases, up.snapshot)
            self.assertEqual(r3.cache_status, "INVALIDATED_RECOMPUTED")
            self.assertTrue(r3.readings[0].ood_rejected)

    def test_negative_baume_triggers_physical_ood_rejection(self) -> None:
        svc = HydrometerFallbackService()
        frame = svc.resolve_frame([self._rec("PAN-NEG", -1.5)], self._baseline(), self._contract())
        self.assertTrue(frame.readings[0].ood_rejected)


if __name__ == "__main__":
    unittest.main()
