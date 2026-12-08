"""Unit tests for pan_batch_packer subsystem."""

from __future__ import annotations

import unittest

from saltpan_brine_feats.evap_welford_stat.contracts import HistoricalPanBaseline, WelfordAccumulatorState
from saltpan_brine_feats.hydrometer_fallback.contracts import ResolvedBrineReading
from saltpan_brine_feats.pan_batch_packer.service import (
    compute_sequence_mask_stats,
    extract_valid_vectors,
    pack_pan_batches,
    pack_single_pan_sequence,
    verify_batch_vs_single_parity,
)


class TestPanBatchPacker(unittest.TestCase):
    def _baseline(self) -> dict[str, HistoricalPanBaseline]:
        return {
            "evap_primary": HistoricalPanBaseline(
                pan_stage="evap_primary",
                cutoff_ts=1733550000,
                eps=1e-8,
                baume_stat=WelfordAccumulatorState("baume_20", 5, 11.5, 4.0, 2.0, False),
                temp_stat=WelfordAccumulatorState("brine_temp_c", 5, 28.0, 9.0, 3.0, False),
                evap_index_stat=WelfordAccumulatorState("evap_drive_index", 5, 1.5, 0.25, 0.5, False),
                last_baume_by_pan={},
            ),
            "crystallizer": HistoricalPanBaseline(
                pan_stage="crystallizer",
                cutoff_ts=1733550000,
                eps=1e-8,
                baume_stat=WelfordAccumulatorState("baume_20", 5, 26.0, 0.0, 1e-4, True),
                temp_stat=WelfordAccumulatorState("brine_temp_c", 5, 32.0, 1.0, 1.0, False),
                evap_index_stat=WelfordAccumulatorState("evap_drive_index", 5, 3.4, 0.09, 0.3, False),
                last_baume_by_pan={},
            ),
        }

    def _reading(self, pan_id: str, stage: str, ts: int, be: float) -> ResolvedBrineReading:
        return ResolvedBrineReading(
            pan_id=pan_id,
            pan_stage=stage,
            obs_ts=ts,
            baume_compensated=be,
            salinity_g_per_l=10.6 * be,
            evap_drive_index=1.8,
            baume_bin_id=1,
            brine_temp_c=29.0,
            fallback_tier="PRIMARY_LIVE",
            ood_distance=0.4,
            calibrated_confidence=0.92,
            ood_rejected=False,
            reason_code="LIVE_TELEMETRY_OK",
        )

    def test_single_vs_padded_batch_invariance(self) -> None:
        bases = self._baseline()
        pan_a_reads = [self._reading("PAN-A", "evap_primary", 100, 12.0)]
        pan_b_reads = [
            self._reading("PAN-B", "evap_primary", 100 + i * 10, 11.0 + i * 0.2)
            for i in range(8)
        ]

        single_batch = pack_pan_batches(pan_a_reads, bases, pad_to_max=True)
        mixed_batch = pack_pan_batches(pan_a_reads + pan_b_reads, bases, pad_to_max=True)

        self.assertEqual(single_batch.max_seq_len, 1)
        self.assertEqual(mixed_batch.max_seq_len, 8)
        seq_single = single_batch.sequences[0]
        seq_mixed_a = next(s for s in mixed_batch.sequences if s.pan_id == "PAN-A")

        self.assertEqual(seq_mixed_a.unpadded_len, 1)
        self.assertEqual(seq_mixed_a.valid_mask, (True,) + (False,) * 7)
        vecs_single = extract_valid_vectors(seq_single)
        vecs_mixed = extract_valid_vectors(seq_mixed_a)
        for v1, v2 in zip(vecs_single, vecs_mixed):
            for a, b in zip(v1, v2):
                self.assertLess(abs(a - b), 1e-9)
        parity = verify_batch_vs_single_parity(pan_a_reads + pan_b_reads, bases)
        self.assertTrue(parity["invariant_within_1e_9"])
        mask_stats = compute_sequence_mask_stats(mixed_batch)
        self.assertEqual(mask_stats["padded_slots"], 7)

    def test_padding_slots_strictly_masked_and_zeroed(self) -> None:
        bases = self._baseline()
        seq = pack_single_pan_sequence(
            "PAN-A",
            [self._reading("PAN-A", "evap_primary", 100, 11.5)],
            bases["evap_primary"],
            target_len=4,
        )
        self.assertEqual(seq.valid_mask, (True, False, False, False))
        for padded_slot in seq.slots[1:]:
            self.assertEqual(padded_slot.fallback_tier, "PADDING")
            self.assertEqual(padded_slot.features, (0.0, 0.0, 0.0, 0.0))

    def test_out_of_order_timestamps_sorted_deterministically(self) -> None:
        bases = self._baseline()
        reads = [
            self._reading("PAN-A", "evap_primary", 300, 13.0),
            self._reading("PAN-A", "evap_primary", 100, 11.0),
            self._reading("PAN-A", "evap_primary", 200, 12.0),
        ]
        seq = pack_single_pan_sequence("PAN-A", reads, bases["evap_primary"])
        self.assertEqual([s.obs_ts for s in seq.slots], [100, 200, 300])

    def test_zero_variance_baseline_produces_exact_zero_on_mean(self) -> None:
        bases = self._baseline()
        seq = pack_single_pan_sequence(
            "PAN-X",
            [self._reading("PAN-X", "crystallizer", 100, 26.0)],
            bases["crystallizer"],
        )
        self.assertEqual(seq.slots[0].features[0], 0.0)

    def test_empty_batch_returns_empty_warning(self) -> None:
        batch = pack_pan_batches([], self._baseline())
        self.assertEqual(batch.batch_size, 0)
        self.assertIn("EMPTY_BATCH", batch.warnings)

    def test_unpadded_mode_preserves_natural_lengths(self) -> None:
        bases = self._baseline()
        reads = [
            self._reading("PAN-A", "evap_primary", 100, 11.5),
            self._reading("PAN-B", "evap_primary", 100, 12.0),
            self._reading("PAN-B", "evap_primary", 200, 12.5),
        ]
        batch = pack_pan_batches(reads, bases, pad_to_max=False)
        lengths = {seq.pan_id: seq.padded_len for seq in batch.sequences}
        self.assertEqual(lengths, {"PAN-A": 1, "PAN-B": 2})


if __name__ == "__main__":
    unittest.main()
