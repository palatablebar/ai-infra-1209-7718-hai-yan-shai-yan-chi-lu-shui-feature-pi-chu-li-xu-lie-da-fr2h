"""Contracts for rollout cadence, resource budgets, and the reviewable rollout journal."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ResourceBudget:
    """Single-core per-frame budget the contract-switch frame write must stay inside."""

    max_tail_latency_ms: float = 500.0
    max_peak_memory_mb: float = 128.0
    p99_multiplier: float = 1.5
    require_measurement: bool = False


@dataclass(frozen=True)
class BudgetVerdict:
    """Measured cost of the contract-switch frame write versus the declared budget."""

    tail_latency_ms: float
    peak_memory_delta_mb: float
    measured: bool

    def within(self, budget: ResourceBudget) -> bool:
        if not self.measured:
            # The caller did not supply a probe, so no latency/memory evidence exists.
            # ``within`` cannot claim compliance; ``budget.require_measurement`` decides
            # whether that absence is itself a rejection.
            return not budget.require_measurement
        return (
            self.tail_latency_ms <= budget.max_tail_latency_ms
            and self.peak_memory_delta_mb <= budget.max_peak_memory_mb
        )


@dataclass(frozen=True)
class RolloutProposal:
    """A requested contract change plus the operator's rollout intent."""

    proposal_id: str
    target_schema: str
    updates: dict[str, object]
    expected_version: int
    requires_past_reconciliation: bool = True
    cadence_consent: bool = False
    budget: ResourceBudget = field(default_factory=ResourceBudget)


@dataclass(frozen=True)
class RolloutJournalEntry:
    """One immutable, reviewable rollout adjudication row."""

    journal_id: str
    proposal_id: str
    proposal_signature: str
    decision: str
    status_code: str
    reason: str
    expected_version: int
    resulting_version: int
    from_schema: str | None
    to_schema: str
    previous_config_hash: str
    new_config_hash: str
    invalidated_stages: tuple[str, ...]
    tail_latency_ms: float | None
    peak_memory_delta_mb: float | None
    recorded_at: str


@dataclass(frozen=True)
class RolloutDecision:
    """Returned adjudication verdict carrying the journal row and budget evidence."""

    journal_id: str
    proposal_id: str
    decision: str
    status_code: str
    reason: str
    resulting_version: int
    previous_version: int
    from_schema: str
    to_schema: str
    previous_config_hash: str
    new_config_hash: str
    invalidated_stages: tuple[str, ...] = field(default_factory=tuple)
    budget: BudgetVerdict | None = None
    journal: dict[str, object] | None = None
