"""Unit tests for brine_leak_probe subsystem."""

from __future__ import annotations

import copy
import unittest

from saltpan_brine_feats.brine_leak_probe.service import (
    compare_future_counterfactual,
    evaluate_outage_calibration,
    probe_outage_recall_and_ece,
)


class TestBrineLeakProbe(unittest.TestCase):
    def _records(self) -> list[dict[str, object]]:
        return [
            {
                "pan_id": "PAN-E01",
                "pan_stage": "evap_primary",
                "obs_ts": 1000,
                "raw_baume": 11.4,
                "brine_temp_c": 28.0,
                "wind_mps": 3.5,
                "solar_wm2": 650.0,
                "future_harvest_yield_kg": 400.0,
                "label_ts": 3000,
            },
            {
                "pan_id": "PAN-E02",
                "pan_stage": "evap_primary",
                "obs_ts": 1200,
                "raw_baume": 12.2,
                "brine_temp_c": 28.5,
                "wind_mps": 3.8,
                "solar_wm2": 690.0,
            },
            {
                "pan_id": "PAN-FUT",
                "pan_stage": "evap_primary",
                "obs_ts": 2500,
                "raw_baume": 30.0,
                "brine_temp_c": 38.0,
            },
        ]

    def test_counterfactual_future_mutation_zero_baseline_drift(self) -> None:
        base = self._records()
        mutated = copy.deepcopy(base)
        mutated[0]["future_harvest_yield_kg"] = 999999.0
        mutated[2]["raw_baume"] = 45.0
        mutated[2]["brine_temp_c"] = 50.0

        res = compare_future_counterfactual(base, mutated, cutoff_ts=2000)
        self.assertTrue(res.zero_leakage_verified)
        self.assertEqual(res.status_code, "ZERO_LEAKAGE_VERIFIED")
        self.assertEqual(res.max_baseline_mean_diff, 0.0)
        self.assertEqual(res.max_baseline_var_diff, 0.0)

    def test_empty_outage_bucket_safe(self) -> None:
        cases = [
            {"pan_id": "PAN-1", "predicted_outage_prob": 0.1, "is_true_outage_or_ood": False},
            {"pan_id": "PAN-2", "predicted_outage_prob": 0.2, "is_true_outage_or_ood": False},
        ]
        report = probe_outage_recall_and_ece(cases)
        self.assertEqual(report.status_code, "EMPTY_OUTAGE_BUCKET")
        self.assertEqual(report.recall, 0.0)
        self.assertEqual(report.precision, 0.0)
        self.assertEqual(report.pr_auc, 0.0)

    def test_empty_probe_input_returns_empty_status(self) -> None:
        report = probe_outage_recall_and_ece([])
        self.assertEqual(report.status_code, "EMPTY_PROBE_INPUT")
        self.assertIn("NO_SAMPLES_PROVIDED", report.warnings)

    def test_pr_auc_and_f1_computed_accurately_for_perfect_ranker(self) -> None:
        cases = [
            {"pan_id": "P1", "predicted_outage_prob": 0.95, "is_true_outage_or_ood": True},
            {"pan_id": "P2", "predicted_outage_prob": 0.85, "is_true_outage_or_ood": True},
            {"pan_id": "N1", "predicted_outage_prob": 0.15, "is_true_outage_or_ood": False},
            {"pan_id": "N2", "predicted_outage_prob": 0.05, "is_true_outage_or_ood": False},
        ]
        report = probe_outage_recall_and_ece(cases)
        self.assertEqual(report.status_code, "EVALUATED")
        self.assertAlmostEqual(report.pr_auc, 1.0, places=9)
        self.assertAlmostEqual(report.f1_score, 1.0, places=9)

    def test_temperature_calibration_reduces_overconfident_ece(self) -> None:
        # Overconfident logits on noisy labels: temperature > 1 softens extremes and reduces ECE
        cases = [
            {"pan_id": "1", "predicted_outage_prob": 0.99, "is_true_outage_or_ood": True},
            {"pan_id": "2", "predicted_outage_prob": 0.99, "is_true_outage_or_ood": False},
            {"pan_id": "3", "predicted_outage_prob": 0.01, "is_true_outage_or_ood": False},
            {"pan_id": "4", "predicted_outage_prob": 0.01, "is_true_outage_or_ood": True},
        ]
        raw_logits = [6.0, 6.0, -6.0, -6.0]
        res = evaluate_outage_calibration(cases, raw_logits=raw_logits, temperature=8.0)
        self.assertLess(res["calibrated_ece"], res["raw_ece"])

    def test_all_positive_outage_cases_handled_cleanly(self) -> None:
        cases = [
            {"pan_id": "P1", "predicted_outage_prob": 0.9, "is_true_outage_or_ood": True},
            {"pan_id": "P2", "predicted_outage_prob": 0.7, "is_true_outage_or_ood": True},
        ]
        report = probe_outage_recall_and_ece(cases)
        self.assertEqual(report.status_code, "EVALUATED")
        self.assertAlmostEqual(report.recall, 1.0, places=9)


if __name__ == "__main__":
    unittest.main()
