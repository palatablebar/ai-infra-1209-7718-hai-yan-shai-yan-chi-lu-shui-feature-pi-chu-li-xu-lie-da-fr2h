"""Tests for rollout cadence adjudication, budget gating, rollback, and generation alignment."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from saltpan_brine_feats.brine_contract_vault.service import BrineContractVaultService
from saltpan_brine_feats.brine_stream_guard.service import guard_brine_stream
from saltpan_brine_feats.live_alignment import align_generation_sources
from saltpan_brine_feats.pipeline import SaltpanFeaturePipeline
from saltpan_brine_feats.rollout_governor.contracts import ResourceBudget, RolloutProposal
from saltpan_brine_feats.rollout_governor.service import (
    DECISION_APPLIED,
    DECISION_DEFERRED,
    DECISION_REJECTED,
    DECISION_ROLLED_BACK,
    STATUS_BUDGET_REJECTED,
    STATUS_CADENCE_DEFERRED,
    STATUS_CONTRACT_ROLLED_BACK,
    STATUS_CONTRACT_UPGRADED,
    RolloutGovernor,
)
from saltpan_brine_feats.saltpan_store import SaltpanStore
from saltpan_brine_feats.schema_math import baume_to_20c

ROOT = Path(__file__).resolve().parents[1]


class TestRolloutGovernor(unittest.TestCase):
    def _pipe(self, tmp: Path) -> SaltpanFeaturePipeline:
        return SaltpanFeaturePipeline(tmp / "gov.sqlite", ROOT / "configs/brine_policy.json", ROOT / "configs/brine_seed.json")

    def _stream(self) -> dict:
        return json.loads((ROOT / "sample_data/solar_pan_stream.json").read_text(encoding="utf-8"))

    def test_first_schema_migration_defers_until_consent_then_applies(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = self._pipe(Path(tmp))
            stream = self._stream()
            meas = lambda: pipe.measure_switch_frame(  # noqa: E731
                stream["historical_records"], stream["live_stream"], int(stream["cutoff_ts"])
            )
            first = pipe.try_rollout(
                RolloutProposal("migrate-v1", "baume_v1", {"active_schema": "baume_v1"}, 1, cadence_consent=False),
                measure_probe=meas,
            )
            self.assertEqual(first["decision"], DECISION_DEFERRED)
            self.assertEqual(first["status_code"], STATUS_CADENCE_DEFERRED)
            self.assertEqual(pipe.vault.get_active_contract().contract_version, 1)

            v = pipe.vault.get_active_contract().contract_version
            applied = pipe.try_rollout(
                RolloutProposal("migrate-v1", "baume_v1", {"active_schema": "baume_v1"}, v, cadence_consent=True),
                measure_probe=meas,
            )
            self.assertEqual(applied["decision"], DECISION_APPLIED)
            self.assertEqual(applied["status_code"], STATUS_CONTRACT_UPGRADED)
            self.assertEqual(applied["resulting_version"], 2)
            # Budget evidence is journaled for later review.
            self.assertIsNotNone(applied["budget"])
            self.assertTrue(applied["budget"]["measured"])

    def test_over_budget_switch_rejected_without_commit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = self._pipe(Path(tmp))
            stream = self._stream()
            meas = lambda: pipe.measure_switch_frame(  # noqa: E731
                stream["historical_records"], stream["live_stream"], int(stream["cutoff_ts"])
            )
            d = pipe.try_rollout(
                RolloutProposal(
                    "budget", "baume_v2", {"calibration_temperature": 1.3}, 1,
                    budget=ResourceBudget(max_tail_latency_ms=0.001, max_peak_memory_mb=0.001),
                ),
                measure_probe=meas,
            )
            self.assertEqual(d["decision"], DECISION_REJECTED)
            self.assertEqual(d["status_code"], STATUS_BUDGET_REJECTED)
            self.assertEqual(pipe.vault.get_active_contract().contract_version, 1)

    def test_invalid_contract_rejected_even_with_consent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = self._pipe(Path(tmp))
            d = pipe.try_rollout(
                RolloutProposal("bad", "baume_v2", {"lag_decay_alpha": 1.5}, 1, cadence_consent=True)
            )
            self.assertEqual(d["decision"], DECISION_REJECTED)

    def test_stale_expected_version_defers_not_overwrites(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = self._pipe(Path(tmp))
            pipe.vault.upgrade_contract({"calibration_temperature": 1.25}, expected_version=1)
            d = pipe.try_rollout(
                RolloutProposal("stale", "baume_v2", {"calibration_temperature": 1.4}, 1, cadence_consent=True)
            )
            self.assertEqual(d["decision"], DECISION_DEFERRED)
            self.assertEqual(pipe.vault.get_active_contract().contract_version, 2)

    def test_rollback_restores_exact_previous_contract_and_expires_downstream(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = self._pipe(Path(tmp))
            c1 = pipe.vault.get_active_contract()
            pipe.store.save_stage_state("baume_schema_bridge", c1.config_hash, 1, {"ok": True})
            applied = pipe.try_rollout(
                RolloutProposal("refit", "baume_v2", {"baume_bin_edges": [0.0, 14.0, 21.0, 32.0]}, 1, cadence_consent=True)
            )
            self.assertEqual(applied["decision"], DECISION_APPLIED)
            rb = pipe.rollback_rollout(applied["journal_id"], reason="trial-regression")
            self.assertEqual(rb["decision"], DECISION_ROLLED_BACK)
            self.assertEqual(rb["status_code"], STATUS_CONTRACT_ROLLED_BACK)
            # Rollback is itself a forward revision; monotonicity is preserved.
            self.assertEqual(rb["resulting_version"], 3)
            restored = pipe.vault.get_active_contract()
            self.assertEqual(restored.active_schema, c1.active_schema)
            self.assertEqual(restored.baume_bin_edges, c1.baume_bin_edges)
            # Cache written under the pre-upgrade hash is expired by the rollback revision.
            state = pipe.store.load_stage_state("baume_schema_bridge")
            self.assertEqual(state["validity_state"], "EXPIRED_BY_CONTRACT")

    def test_rollback_of_deferred_or_unknown_journal_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = self._pipe(Path(tmp))
            deferred = pipe.try_rollout(
                RolloutProposal("v1", "baume_v1", {"active_schema": "baume_v1"}, 1, cadence_consent=False)
            )
            with self.assertRaises(ValueError):
                pipe.rollback_rollout(deferred["journal_id"])
            with self.assertRaises(ValueError):
                pipe.rollback_rollout("rollout-doesnotexist")

    def test_journal_records_every_decision_with_budget_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = self._pipe(Path(tmp))
            stream = self._stream()
            meas = lambda: pipe.measure_switch_frame(  # noqa: E731
                stream["historical_records"], stream["live_stream"], int(stream["cutoff_ts"])
            )
            pipe.try_rollout(
                RolloutProposal("v1", "baume_v1", {"active_schema": "baume_v1"}, 1, cadence_consent=False),
                measure_probe=meas,
            )
            journal = pipe.inspect_rollout_journal()
            self.assertEqual(journal["deferred_count"], 1)
            row = journal["entries"][0]
            self.assertGreater(row["tail_latency_ms"], 0.0)
            self.assertGreaterEqual(row["peak_memory_delta_mb"], 0.0)
            self.assertEqual(row["status_code"], STATUS_CADENCE_DEFERRED)
            self.assertIn("PAST_RECONCILIATION_PENDING", row["reason"])

    def test_unmeasured_probe_is_journaled_as_gap(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = self._pipe(Path(tmp))
            d = pipe.try_rollout(
                RolloutProposal("nobudget", "baume_v2", {"calibration_temperature": 1.2}, 1, cadence_consent=True)
            )
            self.assertEqual(d["decision"], DECISION_APPLIED)
            self.assertFalse(d["budget"]["measured"])
            self.assertIsNone(d["journal"]["tail_latency_ms"])


class TestGenerationAlignment(unittest.TestCase):
    def _contract_snapshot(self, tmp: Path):
        store = SaltpanStore(tmp / "align.sqlite")
        return BrineContractVaultService(store).get_active_contract()

    def test_same_pan_mixed_generation_aligns_without_skew(self) -> None:
        recs = [
            {"pan_id": "PAN-MIX", "pan_stage": "concentrator", "obs_ts": 100, "schema_version": "baume_v2",
             "raw_baume": 20.0, "brine_temp_c": 30.0, "wind_mps": 4.0, "solar_wm2": 700.0},
            {"pan_id": "PAN-MIX", "pan_stage": "concentrator", "obs_ts": 200, "schema_version": "baume_v1",
             "raw_baume": 20.0, "brine_temp_c": 30.0, "wind_mps": 4.0, "solar_wm2": 700.0},
        ]
        part = guard_brine_stream(recs, cutoff_ts=1000)
        with tempfile.TemporaryDirectory() as tmp:
            report = align_generation_sources(part.safe_observations, self._contract_snapshot(Path(tmp)))
        self.assertEqual(report.status_code, "MIXED_GENERATION_ALIGNED")
        self.assertEqual(report.mixed_generation_pan_count, 1)
        pan = report.pans[0]
        self.assertEqual(pan.source_schemas, ("baume_v1", "baume_v2"))
        self.assertEqual(pan.max_generation_skew, 0.0)
        # Both generations land on baume@20C = 20.45.
        self.assertAlmostEqual(pan.aligned_baume_20c[0], 20.45, places=9)
        self.assertAlmostEqual(pan.aligned_baume_20c[1], 20.45, places=9)

    def test_deprecated_schema_quarantined_not_coerced(self) -> None:
        recs = [{"pan_id": "PAN-OLD", "pan_stage": "evap_primary", "obs_ts": 100,
                 "schema_version": "baume_v0", "raw_baume": 15.0, "brine_temp_c": 30.0}]
        part = guard_brine_stream(recs, cutoff_ts=1000)
        self.assertEqual(len(part.safe_observations), 0)
        self.assertEqual(part.blocked_records[0].reason_code, "DEPRECATED_SCHEMA_CONTAINED")
        with tempfile.TemporaryDirectory() as tmp:
            report = align_generation_sources(part.safe_observations, self._contract_snapshot(Path(tmp)))
        self.assertEqual(report.status_code, "EMPTY_LIVE_STREAM")

    def test_policy_override_prevents_false_out_of_policy(self) -> None:
        recs = [{"pan_id": "PAN-E", "pan_stage": "evap_primary", "obs_ts": 100, "schema_version": "baume_v2",
                 "raw_baume": 11.0, "brine_temp_c": 28.0, "wind_mps": 3.0, "solar_wm2": 600.0}]
        part = guard_brine_stream(recs, cutoff_ts=1000)
        with tempfile.TemporaryDirectory() as tmp:
            contract = self._contract_snapshot(Path(tmp))
            # Default policy expects evap_primary on v1, so a v2 reading is flagged.
            base = align_generation_sources(part.safe_observations, contract)
            self.assertEqual(base.pans[0].out_of_policy_sources, ("baume_v2@100",))
            # Deployment override that moved this stage to v2 silences the flag.
            over = align_generation_sources(part.safe_observations, contract, policy_override={"evap_primary": "baume_v2"})
            self.assertEqual(over.pans[0].out_of_policy_sources, ())

    def test_v1_rollback_policy_marks_every_stage_legacy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = SaltpanFeaturePipeline(Path(tmp) / "p.sqlite", ROOT / "configs/brine_policy.json", ROOT / "configs/brine_seed.json")
            applied = pipe.try_rollout(
                RolloutProposal("v1roll", "baume_v1", {"active_schema": "baume_v1"}, 1, cadence_consent=True)
            )
            contract = pipe.vault.get_active_contract()
            from saltpan_brine_feats.live_alignment import stage_generation_policy
            policy = stage_generation_policy(contract)
            self.assertTrue(all(v == "baume_v1" for v in policy.values()))


class TestCrossVersionCacheSafety(unittest.TestCase):
    def test_bridge_cache_signature_prevents_cross_generation_stale_hit(self) -> None:
        """Same pan_id/obs_ts/raw_baume but a different generation must not be a cache hit."""
        from saltpan_brine_feats.baume_schema_bridge.service import BaumeSchemaBridgeService
        from saltpan_brine_feats.brine_stream_guard.contracts import BrineObservation

        def obs(schema: str) -> BrineObservation:
            return BrineObservation("PAN-1", "concentrator", 100, schema, 20.0, 30.0, 4.0, 700.0, None)

        with tempfile.TemporaryDirectory() as tmp:
            pipe = SaltpanFeaturePipeline(Path(tmp) / "c.sqlite", ROOT / "configs/brine_policy.json", ROOT / "configs/brine_seed.json")
            contract = pipe.vault.get_active_contract()
            bridge = BaumeSchemaBridgeService(pipe.store)
            self.assertEqual(bridge.bridge_observations([obs("baume_v2")], contract).cache_status, "COMPUTED_AND_CACHED")
            # Different generation same timestamp: v1 compensation differs, so this must recompute.
            frame = bridge.bridge_observations([obs("baume_v1")], contract)
            self.assertEqual(frame.cache_status, "INVALIDATED_RECOMPUTED")
            self.assertAlmostEqual(frame.records[0].baume_compensated, baume_to_20c(20.0, 30.0, "baume_v1"), places=9)

    def test_fallback_cache_signature_catches_temperature_only_change(self) -> None:
        from saltpan_brine_feats.baume_schema_bridge.contracts import BridgedFeatureRecord
        from saltpan_brine_feats.hydrometer_fallback.service import HydrometerFallbackService
        from saltpan_brine_feats.evap_welford_stat.contracts import HistoricalPanBaseline, WelfordAccumulatorState

        def rec(temp: float) -> BridgedFeatureRecord:
            return BridgedFeatureRecord("PAN-1", "concentrator", 100, "baume_v2", None, None, None, None, None,
                                        temp, 4.0, 700.0, 38.0, True)

        base = {"concentrator": HistoricalPanBaseline("concentrator", 1000, 1e-8,
                WelfordAccumulatorState("baume_20", 5, 20.5, 1.0, 1.0, False),
                WelfordAccumulatorState("brine_temp_c", 5, 30.0, 4.0, 2.0, False),
                WelfordAccumulatorState("evap_drive_index", 5, 5.9, 0.64, 0.8, False), {})}
        with tempfile.TemporaryDirectory() as tmp:
            pipe = SaltpanFeaturePipeline(Path(tmp) / "f.sqlite", ROOT / "configs/brine_policy.json", ROOT / "configs/brine_seed.json")
            contract = pipe.vault.get_active_contract()
            svc = HydrometerFallbackService(pipe.store)
            r1 = svc.resolve_frame([rec(30.0)], base, contract)
            self.assertEqual(r1.cache_status, "COMPUTED_AND_CACHED")
            r2 = svc.resolve_frame([rec(38.0)], base, contract)
            self.assertEqual(r2.cache_status, "INVALIDATED_RECOMPUTED")


class TestContinuityAndBudget(unittest.TestCase):
    def test_cross_cutoff_interleave_flags_past_reconciliation_broken(self) -> None:
        stream = {"cutoff_ts": 1000, "historical_records": [], "live_stream": [
            {"pan_id": "PAN-A", "pan_stage": "evap_primary", "obs_ts": 900, "raw_baume": 11.0, "brine_temp_c": 28.0},
            {"pan_id": "PAN-A", "pan_stage": "evap_primary", "obs_ts": 1200, "raw_baume": 11.2, "brine_temp_c": 28.0},
        ]}
        with tempfile.TemporaryDirectory() as tmp:
            pipe = SaltpanFeaturePipeline(Path(tmp) / "x.sqlite", ROOT / "configs/brine_policy.json", ROOT / "configs/brine_seed.json")
            res = pipe.build_brine_features("batch-x", stream["historical_records"],
                                            stream["live_stream"], stream["cutoff_ts"])
            self.assertIn("PAST_RECONCILIATION_BROKEN:PAN-A", res["continuity_violations"])
            self.assertIn("PAST_RECONCILIATION_BROKEN:PAN-A", res["warnings"])

    def test_frame_cost_reported_for_single_core_budget(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = SaltpanFeaturePipeline(Path(tmp) / "cost.sqlite", ROOT / "configs/brine_policy.json", ROOT / "configs/brine_seed.json")
            stream = json.loads((ROOT / "sample_data/solar_pan_stream.json").read_text(encoding="utf-8"))
            res = pipe.build_brine_features("cost", stream["historical_records"], stream["live_stream"], stream["cutoff_ts"])
            cost = res["frame_cost"]
            self.assertGreater(cost["tail_latency_ms"], 0.0)
            self.assertGreaterEqual(cost["peak_memory_delta_mb"], 0.0)
            self.assertTrue(res["live_alignment"]["status_code"])


class TestHttpRolloutRoutes(unittest.TestCase):
    def test_rollout_routes_and_rollback(self) -> None:
        from saltpan_brine_feats.server import dispatch

        stream = json.loads((ROOT / "sample_data/solar_pan_stream.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "http.sqlite"
            code, routes = dispatch("GET", "/routes", db_location=db)
            paths = {r["path"] for r in routes["routes"]}
            self.assertIn("/api/rollout/adjudicate", paths)

            code, deferred = dispatch("POST", "/api/rollout/adjudicate", {
                "expected_version": 1, "target_schema": "baume_v1",
                "updates": {"active_schema": "baume_v1"},
                "historical_records": stream["historical_records"],
                "live_stream": stream["live_stream"],
                "cutoff_ts": stream["cutoff_ts"],
            }, db_location=db)
            self.assertEqual(code, 200)
            self.assertEqual(deferred["decision"], DECISION_DEFERRED)

            code, applied = dispatch("POST", "/api/rollout/adjudicate", {
                "expected_version": 1, "target_schema": "baume_v1",
                "updates": {"active_schema": "baume_v1"}, "cadence_consent": True,
            }, db_location=db)
            self.assertEqual(code, 200)
            self.assertEqual(applied["decision"], DECISION_APPLIED)

            code, rb = dispatch("POST", "/api/rollout/rollback", {"journal_id": applied["journal_id"]}, db_location=db)
            self.assertEqual(code, 200)
            self.assertEqual(rb["decision"], DECISION_ROLLED_BACK)

            code, journal = dispatch("GET", "/api/rollout/journal?limit=10", db_location=db)
            self.assertEqual(code, 200)
            self.assertGreaterEqual(journal["inspected_entries"], 2)


if __name__ == "__main__":
    unittest.main()
