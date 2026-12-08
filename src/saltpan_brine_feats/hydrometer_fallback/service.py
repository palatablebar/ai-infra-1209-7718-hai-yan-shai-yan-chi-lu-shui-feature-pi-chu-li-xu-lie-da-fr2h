"""Three-tier Baume hydrometer outage mux and calibrated Mahalanobis OOD rejection."""

from __future__ import annotations

import bisect
import math
from typing import Mapping, Sequence

from saltpan_brine_feats.baume_schema_bridge.contracts import BridgedFeatureRecord
from saltpan_brine_feats.brine_contract_vault.contracts import BrineContractSnapshot
from saltpan_brine_feats.evap_welford_stat.contracts import HistoricalPanBaseline
from saltpan_brine_feats.saltpan_store import SaltpanStore
from saltpan_brine_feats.schema_math import evap_drive_index, salinity_g_per_l

from .contracts import FallbackResolutionFrame, ResolvedBrineReading


def compute_calibrated_ood_score(
    baume_val: float,
    temp_val: float,
    evap_idx: float,
    baseline: HistoricalPanBaseline,
    temperature: float,
    ood_threshold: float,
) -> tuple[float, float, bool]:
    """Compute whitened distance from historical pan baseline and temperature-calibrated confidence."""
    z_b = (baume_val - baseline.baume_stat.mean) / baseline.baume_stat.safe_std
    z_t = (temp_val - baseline.temp_stat.mean) / baseline.temp_stat.safe_std
    z_e = (evap_idx - baseline.evap_index_stat.mean) / baseline.evap_index_stat.safe_std
    dist = math.sqrt((z_b * z_b + z_t * z_t + z_e * z_e) / 3.0)

    physical_out_of_bounds = (baume_val < 0.0) or (baume_val > 35.0)
    ood_rejected = physical_out_of_bounds or (dist > ood_threshold)

    # Temperature-calibrated sigmoid over margin (threshold - dist) rather than naive raw logit
    logit = (ood_threshold - dist) / max(temperature, 1e-4)
    if logit >= 0.0:
        conf = 1.0 / (1.0 + math.exp(-min(logit, 60.0)))
    else:
        exp_val = math.exp(max(logit, -60.0))
        conf = exp_val / (1.0 + exp_val)
    if physical_out_of_bounds:
        conf = min(conf, 0.05)
    return dist, conf, ood_rejected


def _bin_index(be_val: float, edges: Sequence[float]) -> int:
    if len(edges) < 2:
        return 0
    idx = bisect.bisect_right(edges, be_val) - 1
    return max(0, min(idx, len(edges) - 2))


def _derived(be20: float, wind_mps: float, solar_wm2: float) -> tuple[float, float]:
    sal = salinity_g_per_l(be20)
    return sal, evap_drive_index(sal, wind_mps, solar_wm2)


def _resolve_single_record(
    rec: BridgedFeatureRecord,
    baseline: HistoricalPanBaseline,
    contract: BrineContractSnapshot,
) -> ResolvedBrineReading:
    if not rec.sensor_outage and rec.baume_compensated is not None:
        be20 = rec.baume_compensated
        sal = rec.salinity_g_per_l or salinity_g_per_l(be20)
        evap_idx = rec.evap_drive_index or 0.0
        tier = "PRIMARY_LIVE"
        reason = "LIVE_TELEMETRY_OK"
    elif rec.refractometer_brix is not None and math.isfinite(rec.refractometer_brix):
        be20 = 0.55 * rec.refractometer_brix
        sal, evap_idx = _derived(be20, rec.wind_mps, rec.solar_wm2)
        tier = "TIER_1_REFRACTOMETER"
        reason = "FALLBACK_TIER1_REFRACT"
    elif rec.pan_id in baseline.last_baume_by_pan:
        last_be = baseline.last_baume_by_pan[rec.pan_id]
        alpha = contract.lag_decay_alpha
        be20 = alpha * last_be + (1.0 - alpha) * baseline.baume_stat.mean
        sal, evap_idx = _derived(be20, rec.wind_mps, rec.solar_wm2)
        tier = "TIER_2_LAGGED_DECAY"
        reason = "FALLBACK_TIER2_LAG"
    else:
        be20 = baseline.baume_stat.mean
        sal, evap_idx = _derived(be20, rec.wind_mps, rec.solar_wm2)
        tier = "TIER_3_STAGE_BASELINE"
        reason = "FALLBACK_TIER3_BASELINE"

    dist, conf, is_ood = compute_calibrated_ood_score(
        baume_val=be20,
        temp_val=rec.brine_temp_c,
        evap_idx=evap_idx,
        baseline=baseline,
        temperature=contract.calibration_temperature,
        ood_threshold=contract.ood_mahalanobis_threshold,
    )
    if is_ood:
        reason = "OOD_HYDROMETER_REJECTED"
        # Replace corrupted spike with safe stage baseline while keeping ood_rejected=True
        be20 = baseline.baume_stat.mean
        sal, evap_idx = _derived(be20, rec.wind_mps, rec.solar_wm2)

    return ResolvedBrineReading(
        pan_id=rec.pan_id,
        pan_stage=rec.pan_stage,
        obs_ts=rec.obs_ts,
        baume_compensated=be20,
        salinity_g_per_l=sal,
        evap_drive_index=evap_idx,
        baume_bin_id=_bin_index(be20, contract.baume_bin_edges),
        brine_temp_c=rec.brine_temp_c,
        fallback_tier=tier,
        ood_distance=dist,
        calibrated_confidence=conf,
        ood_rejected=is_ood,
        reason_code=reason,
    )


class HydrometerFallbackService:
    """Resolves outages and rejects OOD hydrometer spikes while respecting config_hash invalidation."""

    STAGE_KEY = "hydrometer_fallback"

    def __init__(self, store: SaltpanStore | None = None) -> None:
        self.store = store

    def resolve_frame(
        self,
        bridged_records: Sequence[BridgedFeatureRecord],
        baselines: Mapping[str, HistoricalPanBaseline],
        contract: BrineContractSnapshot,
    ) -> FallbackResolutionFrame:
        cache_status = "COMPUTED_NO_STORE"
        # Signature includes temp/wind/solar because TIER-1/2/3 fallbacks derive evap index
        # from them; a temperature-only change must not be served as a stale cache hit.
        rec_sig = [
            [
                r.pan_id,
                r.pan_stage,
                r.obs_ts,
                r.baume_compensated,
                r.sensor_outage,
                r.brine_temp_c,
                r.wind_mps,
                r.solar_wm2,
                r.refractometer_brix,
            ]
            for r in bridged_records
        ]

        if self.store is not None:
            cached = self.store.load_stage_state(self.STAGE_KEY)
            if (
                cached is not None
                and cached["validity_state"] == "ACTIVE"
                and cached["config_hash"] == contract.config_hash
                and cached["state"].get("rec_sig") == rec_sig
            ):
                readings = tuple(ResolvedBrineReading(**row) for row in cached["state"]["readings"])
                return FallbackResolutionFrame(
                    contract_version=contract.contract_version,
                    config_hash=contract.config_hash,
                    cache_status="CACHE_HIT",
                    readings=readings,
                    outage_count=int(cached["state"]["outage_count"]),
                    ood_rejected_count=int(cached["state"]["ood_rejected_count"]),
                )
            cache_status = "INVALIDATED_RECOMPUTED" if cached is not None else "COMPUTED_AND_CACHED"

        default_base = next(iter(baselines.values()))
        resolved: list[ResolvedBrineReading] = []
        for rec in bridged_records:
            stage_base = baselines.get(rec.pan_stage, default_base)
            resolved.append(_resolve_single_record(rec, stage_base, contract))

        outage_count = sum(1 for r in resolved if r.fallback_tier != "PRIMARY_LIVE")
        ood_count = sum(1 for r in resolved if r.ood_rejected)
        warnings: list[str] = []
        if outage_count:
            warnings.append(f"HYDROMETER_OUTAGES_RESOLVED:{outage_count}")
        if ood_count:
            warnings.append(f"OOD_SPIKES_REJECTED:{ood_count}")

        if self.store is not None:
            self.store.save_stage_state(
                stage_key=self.STAGE_KEY,
                config_hash=contract.config_hash,
                contract_version=contract.contract_version,
                state={
                    "rec_sig": rec_sig,
                    "outage_count": outage_count,
                    "ood_rejected_count": ood_count,
                    "readings": [
                        {
                            "pan_id": item.pan_id,
                            "pan_stage": item.pan_stage,
                            "obs_ts": item.obs_ts,
                            "baume_compensated": item.baume_compensated,
                            "salinity_g_per_l": item.salinity_g_per_l,
                            "evap_drive_index": item.evap_drive_index,
                            "baume_bin_id": item.baume_bin_id,
                            "brine_temp_c": item.brine_temp_c,
                            "fallback_tier": item.fallback_tier,
                            "ood_distance": item.ood_distance,
                            "calibrated_confidence": item.calibrated_confidence,
                            "ood_rejected": item.ood_rejected,
                            "reason_code": item.reason_code,
                        }
                        for item in resolved
                    ],
                },
            )

        return FallbackResolutionFrame(
            contract_version=contract.contract_version,
            config_hash=contract.config_hash,
            cache_status=cache_status,
            readings=tuple(resolved),
            outage_count=outage_count,
            ood_rejected_count=ood_count,
            warnings=tuple(warnings),
        )
