"""Unit tests for saltpan_feat_audit subsystem."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from saltpan_brine_feats.brine_contract_vault.service import BrineContractVaultService
from saltpan_brine_feats.hydrometer_fallback.contracts import FallbackResolutionFrame, ResolvedBrineReading
from saltpan_brine_feats.pan_batch_packer.contracts import PackedPanBatch, PackedPanSequence
from saltpan_brine_feats.saltpan_feat_audit.service import SaltpanFeatAuditService
from saltpan_brine_feats.saltpan_store import SaltpanStore, StaleContractFingerprint


class TestSaltpanFeatAudit(unittest.TestCase):
    def _dummy_frames(self, version: int, cfg_hash: str) -> tuple[FallbackResolutionFrame, PackedPanBatch]:
        reading = ResolvedBrineReading(
            pan_id="PAN-C01",
            pan_stage="concentrator",
            obs_ts=1733549400,
            baume_compensated=20.9,
            salinity_g_per_l=300.1,
            evap_drive_index=2.4,
            baume_bin_id=2,
            brine_temp_c=31.0,
            fallback_tier="TIER_1_REFRACTOMETER",
            ood_distance=0.5,
            calibrated_confidence=0.94,
            ood_rejected=False,
            reason_code="FALLBACK_TIER1_REFRACT",
        )
        fb = FallbackResolutionFrame(
            contract_version=version,
            config_hash=cfg_hash,
            cache_status="COMPUTED",
            readings=(reading,),
            outage_count=1,
            ood_rejected_count=0,
        )
        packed = PackedPanBatch(
            batch_size=1,
            max_seq_len=1,
            sequences=(PackedPanSequence("PAN-C01", "concentrator", 1, 1, (), (True,)),),
        )
        return fb, packed

    def test_record_and_list_feature_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "audit.sqlite")
            vault = BrineContractVaultService(store)
            audit = SaltpanFeatAuditService(store)
            c1 = vault.get_active_contract()
            fb, packed = self._dummy_frames(c1.contract_version, c1.config_hash)

            rec = audit.record_feature_batch("batch-1", c1, fb, packed, leaks_blocked_count=2)
            self.assertEqual(rec.audit_status, "RECORDED")
            self.assertEqual(rec.leaks_blocked_count, 2)

            ledger = audit.list_audit_ledger()
            self.assertEqual(ledger.total_entries, 1)
            self.assertEqual(ledger.expired_stage_keys, ())

    def test_stale_contract_fingerprint_write_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "audit.sqlite")
            vault = BrineContractVaultService(store)
            audit = SaltpanFeatAuditService(store)
            c1 = vault.get_active_contract()
            fb, packed = self._dummy_frames(c1.contract_version, c1.config_hash)

            vault.upgrade_contract({"calibration_temperature": 1.6}, expected_version=1)
            with self.assertRaises(StaleContractFingerprint) as ctx:
                audit.record_feature_batch("batch-stale", c1, fb, packed, leaks_blocked_count=0)
            self.assertEqual(ctx.exception.reason_code, "STALE_CONFIG_HASH")

    def test_audit_stage_marked_expired_after_upgrade(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "audit.sqlite")
            vault = BrineContractVaultService(store)
            audit = SaltpanFeatAuditService(store)
            c1 = vault.get_active_contract()
            fb, packed = self._dummy_frames(c1.contract_version, c1.config_hash)
            rec = audit.record_feature_batch("batch-ok", c1, fb, packed, leaks_blocked_count=1)

            vault.upgrade_contract({"ood_mahalanobis_threshold": 3.5}, expected_version=1)
            ledger = audit.list_audit_ledger()
            self.assertIn("saltpan_feat_audit", ledger.expired_stage_keys)
            lineage = audit.verify_entry_lineage(rec.audit_id)
            self.assertTrue(lineage["found"])
            self.assertFalse(lineage["matches_active_contract"])

    def test_summarize_tier_distribution_aggregates_counts(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "audit.sqlite")
            vault = BrineContractVaultService(store)
            audit = SaltpanFeatAuditService(store)
            c1 = vault.get_active_contract()
            fb, packed = self._dummy_frames(c1.contract_version, c1.config_hash)
            audit.record_feature_batch("batch-t", c1, fb, packed, leaks_blocked_count=3)
            summary = audit.summarize_tier_distribution()
            self.assertEqual(summary["total_outages"], 1)
            self.assertEqual(summary["total_leaks_blocked"], 3)
            self.assertEqual(summary["tier_counts"]["TIER_1_REFRACTOMETER"], 1)

    def test_atomic_contract_snapshot_export(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            store = SaltpanStore(tmp / "audit.sqlite")
            vault = BrineContractVaultService(store)
            audit = SaltpanFeatAuditService(store)
            c1 = vault.get_active_contract()
            fb, packed = self._dummy_frames(c1.contract_version, c1.config_hash)
            audit.record_feature_batch("batch-exp", c1, fb, packed, leaks_blocked_count=0)
            out_file = store.export_contract_snapshot(tmp / "snapshots/contract_state.json")
            self.assertTrue(out_file.is_file())
            self.assertIn(c1.config_hash, out_file.read_text(encoding="utf-8"))

    def test_empty_batch_records_empty_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SaltpanStore(Path(tmpdir) / "audit.sqlite")
            vault = BrineContractVaultService(store)
            audit = SaltpanFeatAuditService(store)
            c1 = vault.get_active_contract()
            fb = FallbackResolutionFrame(1, c1.config_hash, "COMPUTED", (), 0, 0)
            packed = PackedPanBatch(0, 0, ())
            rec = audit.record_feature_batch("batch-empty", c1, fb, packed, leaks_blocked_count=0)
            self.assertEqual(rec.audit_status, "EMPTY_BATCH")


if __name__ == "__main__":
    unittest.main()
