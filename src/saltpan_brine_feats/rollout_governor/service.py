"""Cadence, resource-budget, and rollback adjudication for brine contract rollouts."""

from __future__ import annotations

import time
import tracemalloc
import uuid
from typing import Any, Callable

from saltpan_brine_feats.brine_contract_vault.service import (
    BrineContractVaultService,
    ContractValidationError,
)
from saltpan_brine_feats.saltpan_store import ContractVersionConflict, SaltpanStore

from .contracts import BudgetVerdict, RolloutDecision, RolloutProposal


STATUS_CONTRACT_UPGRADED = "CONTRACT_UPGRADED"
STATUS_CONTRACT_ROLLED_BACK = "CONTRACT_ROLLED_BACK"
STATUS_BUDGET_REJECTED = "ROLLOUT_BUDGET_REJECTED"
STATUS_CADENCE_DEFERRED = "ROLLOUT_CADENCE_DEFERRED"
STATUS_VALIDATION_REJECTED = "ROLLOUT_VALIDATION_REJECTED"

DECISION_APPLIED = "APPLIED"
DECISION_ROLLED_BACK = "ROLLED_BACK"
DECISION_DEFERRED = "DEFERRED"
DECISION_REJECTED = "REJECTED"


def _fmt_ms(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.3f}ms"


def _fmt_mb(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.3f}MB"


def proposal_signature(target_schema: str, merged_body: dict[str, Any]) -> str:
    """Stable identity of a proposed target contract, journaled with every adjudication."""
    return "|".join(
        (
            f"schema={target_schema}",
            f"edges={','.join(str(x) for x in merged_body.get('baume_bin_edges', []))}",
            f"ood={merged_body.get('ood_mahalanobis_threshold')}",
            f"cal={merged_body.get('calibration_temperature')}",
        )
    )


class RolloutBudgetProbe:
    """Measure tail latency and peak memory of a representative contract-switch frame write."""

    def measure(self, probe: Callable[[], Any]) -> BudgetVerdict:
        cold_start = not tracemalloc.is_tracing()
        if cold_start:
            tracemalloc.start()
        base_current, _ = tracemalloc.get_traced_memory()
        t0 = time.perf_counter()
        probe()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        current, peak = tracemalloc.get_traced_memory()
        if cold_start:
            tracemalloc.stop()
        peak_delta_mb = max(0.0, (peak - base_current) / 1_000_000.0)
        return BudgetVerdict(tail_latency_ms=elapsed_ms, peak_memory_delta_mb=peak_delta_mb, measured=True)


class RolloutGovernor:
    """Adjudicates whether a brine contract upgrade may land now, later, or not at all.

    Every adjudication appends a reviewable journal row. Applied upgrades can be rolled
    back by re-promoting the exact contract body recorded in ``contract_revisions``,
    which restores the prior ``config_hash`` while expiring downstream caches so no
    stale fingerprinted feature keeps serving.
    """

    def __init__(
        self,
        vault: BrineContractVaultService,
        store: SaltpanStore,
        probe: RolloutBudgetProbe | None = None,
    ) -> None:
        self.vault = vault
        self.store = store
        self.probe = probe or RolloutBudgetProbe()

    # ------------------------------------------------------------------ adjudicate
    def adjudicate(
        self,
        proposal: RolloutProposal,
        measure_probe: Callable[[], Any] | None = None,
    ) -> RolloutDecision:
        current = self.vault.get_active_contract()
        merged = dict(self.store.fetch_active_contract().contract_body)
        merged.update(proposal.updates)
        signature = proposal_signature(proposal.target_schema, merged)

        # 1. Validation dominates: an invalid merged contract is always rejected.
        try:
            self.vault.diff_contract_proposal(proposal.updates)
        except ContractValidationError as exc:
            return self._journal(
                proposal, signature, current.contract_version, current.contract_version,
                DECISION_REJECTED, STATUS_VALIDATION_REJECTED,
                f"INVALID_CONTRACT:{exc.reason_code}", None, None,
            )

        # 2. Resource budget: an over-budget switch is rejected rather than silently shipped.
        verdict: BudgetVerdict
        if measure_probe is not None:
            verdict = self.probe.measure(measure_probe)
        else:
            verdict = BudgetVerdict(0.0, 0.0, measured=False)
        if not verdict.within(proposal.budget):
            if verdict.measured:
                reason = (
                    f"BUDGET_EXCEEDED:tail={_fmt_ms(verdict.tail_latency_ms)}"
                    f"(<= {proposal.budget.max_tail_latency_ms:.1f}ms),"
                    f"peak={_fmt_mb(verdict.peak_memory_delta_mb)}"
                    f"(<= {proposal.budget.max_peak_memory_mb:.1f}MB)"
                )
            else:
                reason = "BUDGET_UNMEASURED:require_measurement is set but no probe was supplied"
            return self._journal(
                proposal, signature, current.contract_version, current.contract_version,
                DECISION_REJECTED, STATUS_BUDGET_REJECTED, reason, verdict, None,
            )

        # 3. Reconciliation-safety cadence: a *first* reference-plane switch (promoting a new
        #    generation, or reverting one) rewrites historical reconciliation comparability, so
        #    it is deferred until the operator explicitly confirms cadence. The dedicated
        #    ``rollback`` path sets ``requires_past_reconciliation=False`` and bypasses this.
        if (
            proposal.requires_past_reconciliation
            and current.active_schema != proposal.target_schema
            and not proposal.cadence_consent
        ):
            reason = (
                f"PAST_RECONCILIATION_PENDING:first {proposal.target_schema} switch would rewrite "
                f"historical reconciliation; set cadence_consent to proceed"
            )
            return self._journal(
                proposal, signature, current.contract_version, current.contract_version,
                DECISION_DEFERRED, STATUS_CADENCE_DEFERRED, reason, verdict, None,
            )

        # 4. Optimistic lock: losing a race to a newer version defers, never overwrites.
        try:
            receipt = self.vault.upgrade_contract(updates=proposal.updates, expected_version=proposal.expected_version)
        except ContractVersionConflict as exc:
            return self._journal(
                proposal, signature, current.contract_version, current.contract_version,
                DECISION_DEFERRED, STATUS_CADENCE_DEFERRED,
                f"CADENCE_DEFERRED_STALE:{exc.detail}", verdict, None,
            )

        reason = (
            f"APPLIED:{current.active_schema}->{receipt.snapshot.active_schema}"
            f"@v{receipt.snapshot.contract_version}"
        )
        return self._journal(
            proposal, signature, receipt.snapshot.contract_version, receipt.previous_version,
            DECISION_APPLIED, STATUS_CONTRACT_UPGRADED, reason, verdict, receipt,
        )

    def _journal(
        self,
        proposal: RolloutProposal,
        signature: str,
        resulting_version: int,
        previous_version: int,
        decision: str,
        status_code: str,
        reason: str,
        verdict: BudgetVerdict | None,
        receipt: Any,
    ) -> RolloutDecision:
        if receipt is not None:
            snap = receipt.snapshot
            previous_hash = receipt.previous_config_hash
            from_rev = self.store.fetch_contract_revision(receipt.previous_version)
            from_schema_name = str(from_rev.contract_body.get("active_schema")) if from_rev is not None else None
            invalidated = list(receipt.invalidated_stages)
        else:
            snap = self.vault.get_active_contract()
            previous_hash = snap.config_hash
            from_schema_name = snap.active_schema
            invalidated = []
        # ``snap`` (the active snapshot) never carries the raw JSON body, but the journal
        # only needs the committed ``config_hash``; the proposal ``signature`` is preserved
        # from the caller so a deferral and its later apply share one identity.
        stored = self.store.append_rollout_journal(
            journal_id="rollout-" + uuid.uuid4().hex[:12],
            proposal_id=proposal.proposal_id,
            proposal_signature=signature,
            decision=decision,
            status_code=status_code,
            reason=reason,
            expected_version=proposal.expected_version,
            previous_version=previous_version,
            resulting_version=resulting_version,
            from_schema=str(from_schema_name or ""),
            to_schema=proposal.target_schema,
            previous_config_hash=previous_hash,
            new_config_hash=snap.config_hash,
            invalidated_stages=tuple(invalidated),
            tail_latency_ms=verdict.tail_latency_ms if (verdict and verdict.measured) else None,
            peak_memory_delta_mb=verdict.peak_memory_delta_mb if (verdict and verdict.measured) else None,
        )
        return RolloutDecision(
            journal_id=stored["journal_id"],
            proposal_id=proposal.proposal_id,
            decision=decision,
            status_code=status_code,
            reason=reason,
            resulting_version=resulting_version,
            previous_version=previous_version,
            from_schema=str(from_schema_name or ""),
            to_schema=proposal.target_schema,
            previous_config_hash=previous_hash,
            new_config_hash=snap.config_hash,
            invalidated_stages=tuple(invalidated),
            budget=verdict,
            journal=stored,
        )

    # --------------------------------------------------------------------- rollback
    def rollback(
        self,
        journal_id: str,
        reason: str = "manual",
        measure_probe: Callable[[], Any] | None = None,
    ) -> RolloutDecision:
        """Roll an applied upgrade back to the exact contract body recorded before it."""
        rows = [r for r in self.store.query_rollout_journal(limit=500) if r["journal_id"] == journal_id]
        if not rows:
            raise ValueError(f"Unknown rollout journal id {journal_id!r}")
        row = rows[0]
        if row["decision"] != DECISION_APPLIED:
            raise ValueError(f"Journal {journal_id!r} did not apply a contract (decision={row['decision']!r})")

        prior = self.store.fetch_contract_revision(int(row["previous_version"]))
        if prior is None:
            raise ValueError(f"Contract revision v{row['previous_version']} is unavailable for rollback")
        current = self.store.fetch_active_contract()

        restore_body = dict(prior.contract_body)
        restore_body.pop("contract_version", None)
        receipt = self.vault.upgrade_contract(updates=restore_body, expected_version=current.contract_version)

        verdict: BudgetVerdict | None = None
        if measure_probe is not None:
            verdict = self.probe.measure(measure_probe)

        proposal = RolloutProposal(
            proposal_id=f"rollback-of-{journal_id}",
            target_schema=str(prior.contract_body.get("active_schema")),
            updates=restore_body,
            expected_version=current.contract_version,
            requires_past_reconciliation=False,
        )
        reason_text = (
            f"ROLLED_BACK:{row['to_schema']}->{prior.contract_body.get('active_schema')}"
            f"@v{receipt.snapshot.contract_version} ({reason})"
        )
        return self._journal(
            proposal, proposal_signature(proposal.target_schema, restore_body),
            receipt.snapshot.contract_version, receipt.previous_version,
            DECISION_ROLLED_BACK, STATUS_CONTRACT_ROLLED_BACK, reason_text, verdict, receipt,
        )

    # ------------------------------------------------------------------------ audit
    def inspect_journal(self, limit: int = 50) -> dict[str, Any]:
        rows = self.store.query_rollout_journal(limit=limit)
        counts = {DECISION_APPLIED: 0, DECISION_DEFERRED: 0, DECISION_REJECTED: 0, DECISION_ROLLED_BACK: 0}
        for row in rows:
            counts[row["decision"]] = counts.get(row["decision"], 0) + 1
        return {
            "inspected_entries": len(rows),
            "applied_count": counts[DECISION_APPLIED],
            "deferred_count": counts[DECISION_DEFERRED],
            "rejected_count": counts[DECISION_REJECTED],
            "rolled_back_count": counts[DECISION_ROLLED_BACK],
            "entries": rows,
        }
