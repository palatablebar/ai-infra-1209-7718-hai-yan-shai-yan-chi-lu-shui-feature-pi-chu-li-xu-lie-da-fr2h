"""Mask-propagating sequence packer ensuring batch=1 and padded batch=N produce identical outputs."""

from __future__ import annotations

from collections import defaultdict
from typing import Mapping, Sequence

from saltpan_brine_feats.evap_welford_stat.contracts import HistoricalPanBaseline
from saltpan_brine_feats.hydrometer_fallback.contracts import ResolvedBrineReading

from .contracts import PackedPanBatch, PackedPanSequence, PanFeatureSlot


def _standardize_with_baseline(reading: ResolvedBrineReading, baseline: HistoricalPanBaseline) -> tuple[float, float, float, float]:
    """Compute standardized 4-D vector using strictly locked historical baseline stats."""
    z_baume = (reading.baume_compensated - baseline.baume_stat.mean) / baseline.baume_stat.safe_std
    if baseline.baume_stat.zero_variance_guarded and abs(reading.baume_compensated - baseline.baume_stat.mean) <= 1e-12:
        z_baume = 0.0

    z_temp = (reading.brine_temp_c - baseline.temp_stat.mean) / baseline.temp_stat.safe_std
    if baseline.temp_stat.zero_variance_guarded and abs(reading.brine_temp_c - baseline.temp_stat.mean) <= 1e-12:
        z_temp = 0.0

    z_evap = (reading.evap_drive_index - baseline.evap_index_stat.mean) / baseline.evap_index_stat.safe_std
    if baseline.evap_index_stat.zero_variance_guarded and abs(reading.evap_drive_index - baseline.evap_index_stat.mean) <= 1e-12:
        z_evap = 0.0

    conf_centered = reading.calibrated_confidence - 0.5
    return (z_baume, z_temp, z_evap, conf_centered)


def _pad_slot(pan_id: str) -> PanFeatureSlot:
    return PanFeatureSlot(
        pan_id=pan_id,
        obs_ts=0,
        valid=False,
        features=(0.0, 0.0, 0.0, 0.0),
        baume_bin_id=-1,
        fallback_tier="PADDING",
        ood_rejected=False,
    )


def pack_single_pan_sequence(
    pan_id: str,
    readings: Sequence[ResolvedBrineReading],
    baseline: HistoricalPanBaseline,
    target_len: int | None = None,
    cutoff_ts: int | None = None,
) -> PackedPanSequence:
    """Pack a single pan's sorted readings into a standardized sequence with optional right padding."""
    ordered = sorted(readings, key=lambda r: r.obs_ts)
    slots: list[PanFeatureSlot] = []
    for item in ordered:
        vec = _standardize_with_baseline(item, baseline)
        slots.append(
            PanFeatureSlot(
                pan_id=pan_id,
                obs_ts=item.obs_ts,
                valid=True,
                features=vec,
                baume_bin_id=item.baume_bin_id,
                fallback_tier=item.fallback_tier,
                ood_rejected=item.ood_rejected,
                is_past=(item.obs_ts <= cutoff_ts) if cutoff_ts is not None else True,
            )
        )

    unpadded_len = len(slots)
    pad_to = max(unpadded_len, target_len if target_len is not None else unpadded_len)
    while len(slots) < pad_to:
        slots.append(_pad_slot(pan_id))

    pan_stage = ordered[0].pan_stage if ordered else baseline.pan_stage
    return PackedPanSequence(
        pan_id=pan_id,
        pan_stage=pan_stage,
        unpadded_len=unpadded_len,
        padded_len=pad_to,
        slots=tuple(slots),
        valid_mask=tuple(s.valid for s in slots),
    )


def pack_pan_batches(
    readings: Sequence[ResolvedBrineReading],
    baselines: Mapping[str, HistoricalPanBaseline],
    pad_to_max: bool = True,
    cutoff_ts: int | None = None,
) -> PackedPanBatch:
    """Group readings by pan_id and pack with dynamic max-length padding without cross-sample bleed."""
    if not readings:
        return PackedPanBatch(batch_size=0, max_seq_len=0, sequences=(), warnings=("EMPTY_BATCH",))

    grouped: dict[str, list[ResolvedBrineReading]] = defaultdict(list)
    for r in readings:
        grouped[r.pan_id].append(r)

    # PAST_RECONCILIATION_BROKEN: a pan interleaves pre-cutoff and post-cutoff readings,
    # so its historical reconciliation sequence is no longer purely causal.
    violations: list[str] = []
    if cutoff_ts is not None:
        for pan_id in sorted(grouped):
            items = grouped[pan_id]
            has_past = any(r.obs_ts <= cutoff_ts for r in items)
            has_future = any(r.obs_ts > cutoff_ts for r in items)
            if has_past and has_future:
                violations.append(f"PAST_RECONCILIATION_BROKEN:{pan_id}")

    max_len = max(len(items) for items in grouped.values()) if pad_to_max else 0
    default_base = next(iter(baselines.values()))
    sequences: list[PackedPanSequence] = []
    for pan_id in sorted(grouped):
        items = grouped[pan_id]
        base = baselines.get(items[0].pan_stage, default_base)
        sequences.append(
            pack_single_pan_sequence(
                pan_id=pan_id,
                readings=items,
                baseline=base,
                target_len=max_len if pad_to_max else len(items),
                cutoff_ts=cutoff_ts,
            )
        )

    return PackedPanBatch(
        batch_size=len(sequences),
        max_seq_len=max((seq.padded_len for seq in sequences), default=0),
        sequences=tuple(sequences),
        warnings=tuple(violations),
        continuity_violations=tuple(violations),
    )


def extract_valid_vectors(seq: PackedPanSequence) -> list[tuple[float, float, float, float]]:
    """Strip masked padding slots and return only valid standardized vectors."""
    return [slot.features for slot, is_valid in zip(seq.slots, seq.valid_mask) if is_valid]


def compute_sequence_mask_stats(batch: PackedPanBatch) -> dict[str, object]:
    """Summarize padding density and outage/OOD counts strictly over unmasked slots."""
    total_slots = sum(seq.padded_len for seq in batch.sequences)
    valid_slots = sum(seq.unpadded_len for seq in batch.sequences)
    padded_slots = total_slots - valid_slots
    outage_slots = 0
    ood_slots = 0
    for seq in batch.sequences:
        for slot, is_valid in zip(seq.slots, seq.valid_mask):
            if not is_valid:
                continue
            if slot.fallback_tier != "PRIMARY_LIVE":
                outage_slots += 1
            if slot.ood_rejected:
                ood_slots += 1
    return {
        "batch_size": batch.batch_size,
        "max_seq_len": batch.max_seq_len,
        "valid_slots": valid_slots,
        "padded_slots": padded_slots,
        "padding_ratio": (padded_slots / total_slots) if total_slots > 0 else 0.0,
        "valid_outage_slots": outage_slots,
        "valid_ood_slots": ood_slots,
    }


def verify_batch_vs_single_parity(
    readings: Sequence[ResolvedBrineReading],
    baselines: Mapping[str, HistoricalPanBaseline],
) -> dict[str, object]:
    """Compare padded multi-pan batch packing against isolated single-pan packing."""
    batched = pack_pan_batches(readings, baselines, pad_to_max=True)
    grouped: dict[str, list[ResolvedBrineReading]] = defaultdict(list)
    for r in readings:
        grouped[r.pan_id].append(r)

    max_abs_diff = 0.0
    default_base = next(iter(baselines.values()))
    for seq in batched.sequences:
        pan_items = grouped[seq.pan_id]
        base = baselines.get(pan_items[0].pan_stage, default_base)
        solo = pack_single_pan_sequence(seq.pan_id, pan_items, base, target_len=len(pan_items))
        for vec_b, vec_s in zip(extract_valid_vectors(seq), extract_valid_vectors(solo)):
            for x, y in zip(vec_b, vec_s):
                max_abs_diff = max(max_abs_diff, abs(x - y))
    return {
        "batch_size": batched.batch_size,
        "max_abs_diff": max_abs_diff,
        "invariant_within_1e_9": max_abs_diff < 1e-9,
    }
