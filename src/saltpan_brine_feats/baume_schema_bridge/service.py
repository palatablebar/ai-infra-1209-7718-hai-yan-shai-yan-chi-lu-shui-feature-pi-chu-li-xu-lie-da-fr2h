"""Schema bridge converting v1/v2 telemetry with explicit 3-color DFS DAG cycle detection."""

from __future__ import annotations

import bisect
from typing import Mapping, Sequence

from saltpan_brine_feats.brine_contract_vault.contracts import BrineContractSnapshot
from saltpan_brine_feats.brine_stream_guard.contracts import BrineObservation
from saltpan_brine_feats.saltpan_store import SaltpanStore
from saltpan_brine_feats.schema_math import (
    RETIRED_SCHEMAS,
    compensated_baume_and_evap,
)

from .contracts import BASE_TELEMETRY_FIELDS, BridgedBrineFrame, BridgedFeatureRecord


class CyclicTransformDagError(ValueError):
    """Raised when feature transformation dependencies contain a self-loop or directed cycle."""

    def __init__(self, cycle_path: list[str]) -> None:
        self.reason_code = "CYCLIC_TRANSFORM_DAG"
        self.cycle_path = tuple(cycle_path)
        super().__init__(f"Cyclic feature transform DAG detected: {' -> '.join(cycle_path)}")


def validate_transform_dag(transform_dag: Mapping[str, Sequence[str]]) -> tuple[str, ...]:
    """Verify transformation graph is acyclic via 3-color DFS and return valid topological order."""
    # 0=unvisited, 1=visiting, 2=visited
    state: dict[str, int] = {}
    stack: list[str] = []
    topo_order: list[str] = []

    def dfs(node: str) -> None:
        state[node] = 1
        stack.append(node)
        for dep in transform_dag.get(node, ()):
            if dep in BASE_TELEMETRY_FIELDS and dep not in transform_dag:
                continue
            dep_state = state.get(dep, 0)
            if dep_state == 1:
                idx = stack.index(dep)
                cycle = stack[idx:] + [dep]
                raise CyclicTransformDagError(cycle)
            if dep_state == 0:
                dfs(dep)
        stack.pop()
        state[node] = 2
        topo_order.append(node)

    for node in sorted(transform_dag):
        if state.get(node, 0) == 0:
            dfs(node)

    return tuple(topo_order)


def assign_baume_bin(baume_val: float, edges: Sequence[float]) -> int:
    """Assign 0-based quantile/domain bin index for a compensated Baume reading."""
    if len(edges) < 2:
        return 0
    idx = bisect.bisect_right(edges, baume_val) - 1
    return max(0, min(idx, len(edges) - 2))


def _bridge_single_observation(
    obs: BrineObservation,
    bin_edges: Sequence[float],
) -> BridgedFeatureRecord:
    if obs.raw_baume is None:
        return BridgedFeatureRecord(
            pan_id=obs.pan_id,
            pan_stage=obs.pan_stage,
            obs_ts=obs.obs_ts,
            source_schema=obs.schema_version,
            raw_baume=None,
            baume_compensated=None,
            salinity_g_per_l=None,
            evap_drive_index=None,
            baume_bin_id=None,
            brine_temp_c=obs.brine_temp_c,
            wind_mps=obs.wind_mps,
            solar_wm2=obs.solar_wm2,
            refractometer_brix=obs.refractometer_brix,
            sensor_outage=True,
        )

    # Both generations are projected through schema_math onto the shared 20C plane.
    be20, salinity, evap_idx = compensated_baume_and_evap(
        raw_baume=obs.raw_baume,
        brine_temp_c=obs.brine_temp_c,
        schema_version=obs.schema_version,
        wind_mps=obs.wind_mps,
        solar_wm2=obs.solar_wm2,
    )
    bin_id = assign_baume_bin(be20, bin_edges)

    return BridgedFeatureRecord(
        pan_id=obs.pan_id,
        pan_stage=obs.pan_stage,
        obs_ts=obs.obs_ts,
        source_schema=obs.schema_version,
        raw_baume=obs.raw_baume,
        baume_compensated=be20,
        salinity_g_per_l=salinity,
        evap_drive_index=evap_idx,
        baume_bin_id=bin_id,
        brine_temp_c=obs.brine_temp_c,
        wind_mps=obs.wind_mps,
        solar_wm2=obs.solar_wm2,
        refractometer_brix=obs.refractometer_brix,
        sensor_outage=False,
    )


class BaumeSchemaBridgeService:
    """Stateful schema bridge honoring contract config_hash invalidation."""

    STAGE_KEY = "baume_schema_bridge"

    def __init__(self, store: SaltpanStore | None = None) -> None:
        self.store = store

    def bridge_observations(
        self,
        observations: Sequence[BrineObservation],
        contract: BrineContractSnapshot,
    ) -> BridgedBrineFrame:
        exec_order = validate_transform_dag(contract.transform_dag)

        contained = 0
        align_obs: list[BrineObservation] = []
        for obs in observations:
            if obs.schema_version in RETIRED_SCHEMAS:
                contained += 1
                continue
            align_obs.append(obs)

        cache_status = "COMPUTED_NO_STORE"
        # Signature covers every field that changes a bridged value or outage flag, so a
        # cross-generation frame can never be served as a stale cache hit.
        obs_sig = [
            [
                o.pan_id,
                o.pan_stage,
                o.obs_ts,
                o.schema_version,
                o.raw_baume,
                o.brine_temp_c,
                o.wind_mps,
                o.solar_wm2,
                o.refractometer_brix,
            ]
            for o in align_obs
        ]

        if self.store is not None:
            cached = self.store.load_stage_state(self.STAGE_KEY)
            if (
                cached is not None
                and cached["validity_state"] == "ACTIVE"
                and cached["config_hash"] == contract.config_hash
                and cached["state"].get("obs_sig") == obs_sig
            ):
                cached_recs = tuple(BridgedFeatureRecord(**row) for row in cached["state"]["records"])
                return BridgedBrineFrame(
                    contract_version=contract.contract_version,
                    config_hash=contract.config_hash,
                    cache_status="CACHE_HIT",
                    execution_order=tuple(cached["state"]["execution_order"]),
                    records=cached_recs,
                )
            cache_status = "INVALIDATED_RECOMPUTED" if cached is not None else "COMPUTED_AND_CACHED"

        bridged = tuple(_bridge_single_observation(obs, contract.baume_bin_edges) for obs in align_obs)
        warnings: list[str] = []
        if any(rec.source_schema == "baume_v1" for rec in bridged):
            warnings.append("LEGACY_V1_SCHEMA_BRIDGED")
        if contained:
            warnings.append(f"DEPRECATED_SCHEMA_CONTAINED:{contained}")

        if self.store is not None:
            self.store.save_stage_state(
                stage_key=self.STAGE_KEY,
                config_hash=contract.config_hash,
                contract_version=contract.contract_version,
                state={
                    "obs_sig": obs_sig,
                    "execution_order": list(exec_order),
                    "records": [
                        {
                            "pan_id": r.pan_id,
                            "pan_stage": r.pan_stage,
                            "obs_ts": r.obs_ts,
                            "source_schema": r.source_schema,
                            "raw_baume": r.raw_baume,
                            "baume_compensated": r.baume_compensated,
                            "salinity_g_per_l": r.salinity_g_per_l,
                            "evap_drive_index": r.evap_drive_index,
                            "baume_bin_id": r.baume_bin_id,
                            "brine_temp_c": r.brine_temp_c,
                            "wind_mps": r.wind_mps,
                            "solar_wm2": r.solar_wm2,
                            "refractometer_brix": r.refractometer_brix,
                            "sensor_outage": r.sensor_outage,
                        }
                        for r in bridged
                    ],
                },
            )

        return BridgedBrineFrame(
            contract_version=contract.contract_version,
            config_hash=contract.config_hash,
            cache_status=cache_status,
            execution_order=exec_order,
            records=bridged,
            warnings=tuple(warnings),
        )
