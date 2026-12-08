"""Contracts for padded evaporation pan sequence feature tensors and validity masks."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class PanFeatureSlot:
    """Standardized 4-D feature slot for one timestamp of a pan sequence."""

    pan_id: str
    obs_ts: int
    valid: bool
    features: tuple[float, float, float, float]
    baume_bin_id: int
    fallback_tier: str
    ood_rejected: bool
    is_past: bool = True


@dataclass(frozen=True)
class PackedPanSequence:
    """Packed and optionally right-padded sequence for one evaporation pan."""

    pan_id: str
    pan_stage: str
    unpadded_len: int
    padded_len: int
    slots: tuple[PanFeatureSlot, ...]
    valid_mask: tuple[bool, ...]


@dataclass(frozen=True)
class PackedPanBatch:
    """Batch of variable-length pan sequences with strict mask propagation."""

    batch_size: int
    max_seq_len: int
    sequences: tuple[PackedPanSequence, ...]
    warnings: tuple[str, ...] = field(default_factory=tuple)
    continuity_violations: tuple[str, ...] = field(default_factory=tuple)
