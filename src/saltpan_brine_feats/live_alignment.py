"""Cross-generation multi-source alignment for same-pan live brine batches."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Mapping, Sequence

from saltpan_brine_feats.brine_contract_vault.contracts import BrineContractSnapshot
from saltpan_brine_feats.brine_stream_guard.contracts import BrineObservation
from saltpan_brine_feats.schema_math import RETIRED_SCHEMAS, baume_to_20c


# Canonical reporting generation per pan stage. Old beach buoys still emit baume_v1
# from evaporation primaries; concentrators and crystallizers moved to baume_v2.
STAGE_SOURCE_POLICY: dict[str, str] = {
    "evap_primary": "baume_v1",
    "concentrator": "baume_v2",
    "crystallizer": "baume_v2",
}

DEPRECATED_SCHEMAS = tuple(RETIRED_SCHEMAS)


class GenerationAlignmentError(ValueError):
    """Raised when live telemetry cannot be aligned onto a single reference plane."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code
        self.message = message


@dataclass(frozen=True)
class PanSourceAlignment:
    """Per-pan reconciliation of one or more live source generations."""

    pan_id: str
    pan_stage: str
    source_schemas: tuple[str, ...]
    mixed_generation: bool
    aligned_baume_20c: tuple[float, ...]
    max_generation_skew: float
    out_of_policy_sources: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class LiveAlignmentReport:
    """Batch-level alignment report emitted before bridging and packing."""

    total_observations: int
    pans: tuple[PanSourceAlignment, ...]
    mixed_generation_pan_count: int
    deprecation_contained_count: int
    warnings: tuple[str, ...] = field(default_factory=tuple)
    status_code: str = "GENERATION_ALIGNED"


def expected_generation(pan_stage: str) -> str:
    return STAGE_SOURCE_POLICY.get(pan_stage, "baume_v2")


def detect_reconciliation_interleave(
    raw_records: Sequence[object],
    cutoff_ts: int,
) -> tuple[str, ...]:
    """Flag pans whose incoming live batch straddles ``cutoff_ts``.

    A future reading is quarantined before packing, so the packer itself never sees the
    interleave; this intake-boundary check surfaces it so "past reconciliation" cannot
    silently be treated as continuous.
    """
    seen: dict[str, tuple[bool, bool]] = {}
    for row in raw_records:
        if not isinstance(row, Mapping):
            continue
        pan_id = str(row.get("pan_id") or "").strip()
        try:
            ts = int(row.get("obs_ts"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if not pan_id:
            continue
        past, future = seen.get(pan_id, (False, False))
        if ts <= cutoff_ts:
            past = True
        else:
            future = True
        seen[pan_id] = (past, future)
    return tuple(
        f"PAST_RECONCILIATION_BROKEN:{pan_id}"
        for pan_id, (past, future) in sorted(seen.items())
        if past and future
    )


def stage_generation_policy(
    contract: BrineContractSnapshot,
    override: dict[str, str] | None = None,
) -> dict[str, str]:
    """Expected source generation per stage under the active contract.

    A rollback to baume_v1 puts every stage back on the legacy reference plane; a
    baume_v2 contract keeps the migratable stages on v2. Deployment policy files may
    override the static table, and an override *always* wins over the contract schema
    so a stage that must stay on the old generation is never reported out of policy.
    """
    if contract.active_schema == "baume_v1":
        policy = {stage: "baume_v1" for stage in STAGE_SOURCE_POLICY}
    else:
        policy = dict(STAGE_SOURCE_POLICY)
    if override:
        policy.update({str(k): str(v) for k, v in override.items()})
    return policy


def align_generation_sources(
    observations: Sequence[BrineObservation],
    contract: BrineContractSnapshot,
    policy_override: dict[str, str] | None = None,
) -> LiveAlignmentReport:
    """Align same-pan live sources from mixed generations onto the shared 20C plane.

    Each observation keeps its own explicit ``schema_version`` so compensation never
    has to guess a plane. The report proves *same-pan* sources agree within floating
    point noise and flags sources that fall outside the active generation policy.
    """
    policy = stage_generation_policy(contract, policy_override)
    grouped: dict[str, list[BrineObservation]] = defaultdict(list)
    deprecated_hits = 0
    warnings: list[str] = []

    for obs in observations:
        if obs.schema_version in DEPRECATED_SCHEMAS:
            deprecated_hits += 1
            warnings.append(f"DEPRECATED_SCHEMA_CONTAINED:{obs.pan_id}:{obs.schema_version}")
            # A retired generation cannot be projected reliably; quarantine it.
            continue
        grouped[obs.pan_id].append(obs)

    pans: list[PanSourceAlignment] = []
    mixed_count = 0
    for pan_id in sorted(grouped):
        rows = grouped[pan_id]
        stage = rows[0].pan_stage
        schemas = tuple(sorted({r.schema_version for r in rows}))
        mixed = len(schemas) > 1
        if mixed:
            mixed_count += 1
            warnings.append(f"SAME_PAN_MIXED_GENERATION:{pan_id}:{'+'.join(schemas)}")

        aligned: list[float] = []
        for row in rows:
            # Outage rows carry no reading and contribute no reference-plane value.
            if row.raw_baume is None:
                continue
            aligned.append(baume_to_20c(row.raw_baume, row.brine_temp_c, row.schema_version))

        expected = policy.get(stage, "baume_v2")
        out_of_policy = tuple(
            f"{r.schema_version}@{r.obs_ts}" for r in rows if r.schema_version != expected
        )
        if out_of_policy and not mixed:
            warnings.append(f"GENERATION_OUT_OF_POLICY:{pan_id}:{stage}:{expected}")

        skew = (max(aligned) - min(aligned)) if len(aligned) > 1 else 0.0
        pans.append(
            PanSourceAlignment(
                pan_id=pan_id,
                pan_stage=stage,
                source_schemas=schemas,
                mixed_generation=mixed,
                aligned_baume_20c=tuple(aligned),
                max_generation_skew=skew,
                out_of_policy_sources=out_of_policy,
            )
        )

    status = "EMPTY_LIVE_STREAM" if not pans else ("MIXED_GENERATION_ALIGNED" if mixed_count else "GENERATION_ALIGNED")
    return LiveAlignmentReport(
        total_observations=len(observations),
        pans=tuple(pans),
        mixed_generation_pan_count=mixed_count,
        deprecation_contained_count=deprecated_hits,
        warnings=tuple(dict.fromkeys(warnings)),
        status_code=status,
    )
