"""Data contracts for versioned brine salinity schemas, bin edges, and upgrade receipts."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class BrineContractSnapshot:
    """Immutable view of the active brine feature contract."""

    contract_version: int
    config_hash: str
    active_schema: str
    baume_bin_edges: tuple[float, ...]
    ood_mahalanobis_threshold: float
    calibration_temperature: float
    lag_decay_alpha: float
    welford_eps: float
    transform_dag: dict[str, tuple[str, ...]]
    activated_at: str


@dataclass(frozen=True)
class ContractUpgradeReceipt:
    """Outcome of upgrading a brine contract with downstream stage invalidation list."""

    previous_version: int
    previous_config_hash: str
    snapshot: BrineContractSnapshot
    invalidated_stages: tuple[str, ...] = field(default_factory=tuple)
    status_code: str = "CONTRACT_UPGRADED"
