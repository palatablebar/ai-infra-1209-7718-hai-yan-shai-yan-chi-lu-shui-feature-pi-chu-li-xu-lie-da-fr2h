"""Unit tests for brine_contract_vault subsystem."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from saltpan_brine_feats.brine_contract_vault.service import (
    BrineContractVaultService,
    ContractValidationError,
)
from saltpan_brine_feats.saltpan_store import ContractVersionConflict, SaltpanStore


class TestBrineContractVault(unittest.TestCase):
    def test_initial_contract_seeded(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "vault.sqlite")
            vault = BrineContractVaultService(store)
            snap = vault.get_active_contract()
            self.assertEqual(snap.contract_version, 1)
            self.assertEqual(snap.active_schema, "baume_v2")
            self.assertEqual(len(snap.config_hash), 16)
            diff = vault.diff_contract_proposal({"calibration_temperature": 1.8})
            self.assertTrue(diff["requires_downstream_invalidation"])
            cov = vault.validate_baume_range_coverage([10.0, 22.0, 35.0])
            self.assertEqual(cov["overflow_count"], 1)

    def test_contract_upgrade_rotates_hash_and_expires_stages(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "vault.sqlite")
            vault = BrineContractVaultService(store)
            c1 = vault.get_active_contract()
            store.save_stage_state("baume_schema_bridge", c1.config_hash, 1, {"ok": True})
            store.save_stage_state("hydrometer_fallback", c1.config_hash, 1, {"ok": True})
            store.save_stage_state("saltpan_feat_audit", c1.config_hash, 1, {"ok": True})

            receipt = vault.upgrade_contract(
                {"baume_bin_edges": [0.0, 14.0, 21.0, 32.0]},
                expected_version=c1.contract_version,
            )
            self.assertEqual(receipt.snapshot.contract_version, 2)
            self.assertNotEqual(receipt.previous_config_hash, receipt.snapshot.config_hash)
            self.assertEqual(
                set(receipt.invalidated_stages),
                {"baume_schema_bridge", "hydrometer_fallback", "saltpan_feat_audit"},
            )
            states = vault.inspect_stage_states()
            for stage in ("baume_schema_bridge", "hydrometer_fallback", "saltpan_feat_audit"):
                self.assertEqual(states[stage]["state"], "EXPIRED_BY_CONTRACT")
                self.assertFalse(states[stage]["aligned"])

    def test_stale_contract_upgrade_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "vault.sqlite")
            vault = BrineContractVaultService(store)
            vault.upgrade_contract({"calibration_temperature": 1.3}, expected_version=1)
            with self.assertRaises(ContractVersionConflict) as ctx:
                vault.upgrade_contract({"calibration_temperature": 1.8}, expected_version=1)
            self.assertEqual(ctx.exception.reason_code, "STALE_CONTRACT_VERSION")
            self.assertEqual(vault.get_active_contract().contract_version, 2)

    def test_non_monotonic_bin_edges_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "vault.sqlite")
            vault = BrineContractVaultService(store)
            with self.assertRaises(ContractValidationError) as ctx:
                vault.upgrade_contract({"baume_bin_edges": [0.0, 20.0, 18.0, 32.0]}, expected_version=1)
            self.assertEqual(ctx.exception.reason_code, "NON_MONOTONIC_BIN_EDGES")

    def test_invalid_decay_alpha_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "vault.sqlite")
            vault = BrineContractVaultService(store)
            with self.assertRaises(ContractValidationError) as ctx:
                vault.upgrade_contract({"lag_decay_alpha": 1.5}, expected_version=1)
            self.assertEqual(ctx.exception.reason_code, "INVALID_DECAY_ALPHA")

    def test_unwritable_db_location_triggers_memory_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "file_blocker"
            blocker.write_text("blocks-dir", encoding="utf-8")
            store = SaltpanStore(blocker / "nested.sqlite")
            self.assertTrue(store.is_degraded)
            self.assertIn("STORE_UNWRITABLE_FALLBACK", store.fallback_notice or "")
            snap = BrineContractVaultService(store).get_active_contract()
            self.assertEqual(snap.contract_version, 1)


if __name__ == "__main__":
    unittest.main()
