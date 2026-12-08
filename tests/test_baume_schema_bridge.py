"""Unit tests for baume_schema_bridge subsystem."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from saltpan_brine_feats.baume_schema_bridge.service import (
    BaumeSchemaBridgeService,
    CyclicTransformDagError,
    assign_baume_bin,
    validate_transform_dag,
)
from saltpan_brine_feats.brine_contract_vault.contracts import BrineContractSnapshot
from saltpan_brine_feats.brine_contract_vault.service import BrineContractVaultService
from saltpan_brine_feats.brine_stream_guard.contracts import BrineObservation
from saltpan_brine_feats.saltpan_store import SaltpanStore


class TestBaumeSchemaBridge(unittest.TestCase):
    def _contract(self) -> BrineContractSnapshot:
        return BrineContractSnapshot(
            contract_version=1,
            config_hash="hash-b1",
            active_schema="baume_v2",
            baume_bin_edges=(0.0, 12.0, 18.5, 24.0, 26.5, 32.0),
            ood_mahalanobis_threshold=4.2,
            calibration_temperature=1.15,
            lag_decay_alpha=0.72,
            welford_eps=1e-8,
            transform_dag={
                "baume_compensated": ("raw_baume", "brine_temp_c"),
                "salinity_g_per_l": ("baume_compensated",),
                "evap_drive_index": ("salinity_g_per_l", "wind_mps", "solar_wm2"),
                "baume_bin_id": ("baume_compensated",),
            },
            activated_at="2026-12-07T00:00:00Z",
        )

    def _obs(self, pan_id: str, schema: str, baume: float | None) -> BrineObservation:
        return BrineObservation(
            pan_id=pan_id,
            pan_stage="concentrator",
            obs_ts=1733540000,
            schema_version=schema,
            raw_baume=baume,
            brine_temp_c=30.0,
            wind_mps=3.5,
            solar_wm2=700.0,
            refractometer_brix=None,
        )

    def test_cyclic_transform_dag_rejected(self) -> None:
        cyclic = {
            "baume_compensated": ["salinity_g_per_l"],
            "salinity_g_per_l": ["evap_drive_index"],
            "evap_drive_index": ["baume_compensated"],
        }
        with self.assertRaises(CyclicTransformDagError) as ctx:
            validate_transform_dag(cyclic)
        self.assertEqual(ctx.exception.reason_code, "CYCLIC_TRANSFORM_DAG")
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 4)
        self.assertEqual(ctx.exception.cycle_path[0], ctx.exception.cycle_path[-1])

    def test_acyclic_dag_returns_topological_dependency_order(self) -> None:
        order = validate_transform_dag(self._contract().transform_dag)
        self.assertLess(order.index("baume_compensated"), order.index("salinity_g_per_l"))
        self.assertLess(order.index("salinity_g_per_l"), order.index("evap_drive_index"))

    def test_v1_and_v2_schemas_bridged_consistently(self) -> None:
        svc = BaumeSchemaBridgeService()
        frame = svc.bridge_observations(
            [self._obs("PAN-1", "baume_v1", 20.0), self._obs("PAN-2", "baume_v2", 20.0)],
            self._contract(),
        )
        self.assertIn("LEGACY_V1_SCHEMA_BRIDGED", frame.warnings)
        # Same raw Baume at 30C in v1 (15C ref) vs v2 (20C ref) are temperature-aligned
        self.assertAlmostEqual(
            frame.records[0].baume_compensated,  # type: ignore[arg-type]
            frame.records[1].baume_compensated,  # type: ignore[arg-type]
            places=6,
        )

    def test_outage_observation_flagged_without_crashing(self) -> None:
        svc = BaumeSchemaBridgeService()
        frame = svc.bridge_observations([self._obs("PAN-OUT", "baume_v2", None)], self._contract())
        self.assertTrue(frame.records[0].sensor_outage)
        self.assertIsNone(frame.records[0].baume_compensated)

    def test_bin_edges_assign_half_open_buckets(self) -> None:
        edges = (0.0, 12.0, 18.5, 24.0, 26.5, 32.0)
        self.assertEqual(assign_baume_bin(11.9, edges), 0)
        self.assertEqual(assign_baume_bin(12.0, edges), 1)
        self.assertEqual(assign_baume_bin(26.5, edges), 4)

    def test_bridge_cache_invalidated_on_contract_upgrade(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "bridge.sqlite")
            vault = BrineContractVaultService(store)
            bridge = BaumeSchemaBridgeService(store)
            obs = [self._obs("PAN-1", "baume_v2", 21.0)]

            c1 = vault.get_active_contract()
            f1 = bridge.bridge_observations(obs, c1)
            self.assertEqual(f1.cache_status, "COMPUTED_AND_CACHED")
            f2 = bridge.bridge_observations(obs, c1)
            self.assertEqual(f2.cache_status, "CACHE_HIT")

            up = vault.upgrade_contract({"baume_bin_edges": [0.0, 25.0, 32.0]}, expected_version=1)
            f3 = bridge.bridge_observations(obs, up.snapshot)
            self.assertEqual(f3.cache_status, "INVALIDATED_RECOMPUTED")
            self.assertNotEqual(f3.records[0].baume_bin_id, f1.records[0].baume_bin_id)


if __name__ == "__main__":
    unittest.main()
