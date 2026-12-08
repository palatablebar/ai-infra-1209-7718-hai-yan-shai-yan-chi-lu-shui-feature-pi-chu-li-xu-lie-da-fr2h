"""End-to-end tests for saltpan_brine_feats pipeline, CLI, HTTP dispatch, and contract propagation."""

from __future__ import annotations

import contextlib
import copy
import io
import json
import tempfile
import unittest
from pathlib import Path

from saltpan_brine_feats.cli import main as cli_main
from saltpan_brine_feats.pipeline import SaltpanFeaturePipeline
from saltpan_brine_feats.server import dispatch


ROOT_DIR = Path(__file__).resolve().parents[1]


class TestSaltpanEndToEnd(unittest.TestCase):
    def _load_json(self, rel: str) -> dict[str, object]:
        with (ROOT_DIR / rel).open("r", encoding="utf-8") as fh:
            return json.load(fh)

    def test_solar_pan_stream_pipeline_end_to_end(self) -> None:
        sample = self._load_json("sample_data/solar_pan_stream.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = SaltpanFeaturePipeline(
                db_location=Path(tmpdir) / "salt.sqlite",
                contract_path=ROOT_DIR / "configs/brine_policy.json",
                seed_path=ROOT_DIR / "configs/brine_seed.json",
            )
            res = pipe.build_brine_features(
                batch_id="e2e-solar",
                historical_records=sample["historical_records"],  # type: ignore[arg-type]
                live_stream=sample["live_stream"],  # type: ignore[arg-type]
                cutoff_ts=int(sample["cutoff_ts"]),  # type: ignore[arg-type]
            )
            self.assertEqual(res["contract_version"], 1)
            self.assertEqual(res["outage_count"], 2)
            self.assertEqual(res["ood_rejected_count"], 0)
            self.assertEqual(res["packed_batch"]["batch_size"], 3)

    def test_contract_upgrade_invalidates_downstream(self) -> None:
        sample = self._load_json("sample_data/solar_pan_stream.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = SaltpanFeaturePipeline(
                db_location=Path(tmpdir) / "prop.sqlite",
                contract_path=ROOT_DIR / "configs/brine_policy.json",
                seed_path=ROOT_DIR / "configs/brine_seed.json",
            )
            first = pipe.build_brine_features(
                batch_id="e2e-prop",
                historical_records=sample["historical_records"],  # type: ignore[arg-type]
                live_stream=sample["live_stream"],  # type: ignore[arg-type]
                cutoff_ts=int(sample["cutoff_ts"]),  # type: ignore[arg-type]
            )
            cached = pipe.build_brine_features(
                batch_id="e2e-prop",
                historical_records=sample["historical_records"],  # type: ignore[arg-type]
                live_stream=sample["live_stream"],  # type: ignore[arg-type]
                cutoff_ts=int(sample["cutoff_ts"]),  # type: ignore[arg-type]
            )
            self.assertEqual(cached["bridge_cache_status"], "CACHE_HIT")
            self.assertEqual(cached["fallback_cache_status"], "CACHE_HIT")

            up = pipe.upgrade_brine_contract(
                updates={"baume_bin_edges": [0.0, 10.0, 16.0, 23.0, 32.0]},
                expected_version=first["contract_version"],
            )
            self.assertEqual(up["new_version"], 2)
            self.assertEqual(
                set(up["invalidated_stages"]),
                {"baume_schema_bridge", "hydrometer_fallback", "saltpan_feat_audit"},
            )

            ledger_mid = pipe.inspect_audit_logs()
            self.assertIn("saltpan_feat_audit", ledger_mid["expired_stage_keys"])

            after = pipe.build_brine_features(
                batch_id="e2e-prop",
                historical_records=sample["historical_records"],  # type: ignore[arg-type]
                live_stream=sample["live_stream"],  # type: ignore[arg-type]
                cutoff_ts=int(sample["cutoff_ts"]),  # type: ignore[arg-type]
            )
            self.assertEqual(after["bridge_cache_status"], "INVALIDATED_RECOMPUTED")
            self.assertEqual(after["fallback_cache_status"], "INVALIDATED_RECOMPUTED")

    def test_degraded_leak_ood_and_unwritable_db_end_to_end(self) -> None:
        sample = self._load_json("sample_data/degraded_outage_leak_stream.json")
        mutated = copy.deepcopy(sample["historical_records"])
        mutated[0]["future_harvest_yield_kg"] = -777.0  # type: ignore[index]

        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "blocker"
            blocker.write_text("file", encoding="utf-8")
            pipe = SaltpanFeaturePipeline(
                db_location=blocker / "nested.sqlite",
                contract_path=ROOT_DIR / "configs/brine_policy.json",
                seed_path=ROOT_DIR / "configs/brine_seed.json",
            )
            res = pipe.build_brine_features(
                batch_id="e2e-deg",
                historical_records=sample["historical_records"],  # type: ignore[arg-type]
                live_stream=sample["live_stream"],  # type: ignore[arg-type]
                cutoff_ts=int(sample["cutoff_ts"]),  # type: ignore[arg-type]
            )
            self.assertTrue(res["is_degraded"])
            self.assertGreaterEqual(res["leaks_blocked_count"], 2)
            self.assertEqual(res["ood_rejected_count"], 1)

            probe = pipe.probe_leakage_and_outage(
                base_records=sample["historical_records"],  # type: ignore[arg-type]
                mutated_records=mutated,  # type: ignore[arg-type]
                cutoff_ts=int(sample["cutoff_ts"]),  # type: ignore[arg-type]
            )
            self.assertTrue(probe["leakage_probe"]["zero_leakage_verified"])

    def test_http_dispatch_routes_and_optimistic_lock_conflict(self) -> None:
        sample = self._load_json("sample_data/solar_pan_stream.json")
        probe_data = self._load_json("sample_data/probe_eval_slices.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "http.sqlite"
            code, health = dispatch("GET", "/healthz", db_location=db)
            self.assertEqual(code, 200)
            self.assertEqual(health["contract_version"], 1)

            code, routes = dispatch("GET", "/routes", db_location=db)
            self.assertEqual(code, 200)
            self.assertGreaterEqual(len(routes["routes"]), 6)

            code, feat = dispatch("POST", "/api/features/assemble", sample, db_location=db)
            self.assertEqual(code, 200)
            self.assertEqual(feat["contract_version"], 1)

            code, up_ok = dispatch(
                "POST",
                "/api/contracts/upgrade",
                {"expected_version": 1, "updates": {"calibration_temperature": 1.4}},
                db_location=db,
            )
            self.assertEqual(code, 200)
            self.assertEqual(up_ok["new_version"], 2)

            code, up_conflict = dispatch(
                "POST",
                "/api/contracts/upgrade",
                {"expected_version": 1, "updates": {"calibration_temperature": 1.8}},
                db_location=db,
            )
            self.assertEqual(code, 409)
            self.assertEqual(up_conflict["error_code"], "STALE_CONTRACT_VERSION")

            code, probe_res = dispatch(
                "POST",
                "/api/probe/leak",
                {"probe_cases": probe_data["empty_outage_slice"]},
                db_location=db,
            )
            self.assertEqual(code, 200)
            self.assertEqual(probe_res["outage_probe"]["status_code"], "EMPTY_OUTAGE_BUCKET")

    def test_cli_demo_and_degraded_commands(self) -> None:
        buf1 = io.StringIO()
        with contextlib.redirect_stdout(buf1):
            self.assertEqual(cli_main(["demo"]), 0)
        self.assertEqual(json.loads(buf1.getvalue())["mode"], "demo")

        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            self.assertEqual(cli_main(["degraded"]), 0)
        deg = json.loads(buf2.getvalue())
        self.assertTrue(deg["is_degraded"])
        self.assertTrue(deg["zero_leakage_verified"])

    def test_audit_ledger_endpoint_reports_recorded_batches(self) -> None:
        sample = self._load_json("sample_data/solar_pan_stream.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "audit_ep.sqlite"
            dispatch("POST", "/api/features/assemble", sample, db_location=db)
            code, logs = dispatch("GET", "/api/audit/logs?limit=10", db_location=db)
            self.assertEqual(code, 200)
            self.assertEqual(logs["total_entries"], 1)


if __name__ == "__main__":
    unittest.main()
