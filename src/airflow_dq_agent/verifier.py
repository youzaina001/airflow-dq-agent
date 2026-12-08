"""The Verifier: judge a Candidate Proposal the way the governed workflow would, with no effects.

This module is the supported interface for code outside this repository that needs the
governance decision without Airflow, PostgreSQL, Audit Lineage or a Human Decision, such
as a reward function or a benchmark. ``verify_proposal`` runs candidate evaluation, then
compiles a Remediation Plan against the caller's target-set adapter and evaluates it,
stopping at the first refusal. It persists nothing, so a Verdict carries no authority.

The other names here are what such a caller must know to supply its own adapter: the
target-set protocols, the target fingerprint every adapter has to reproduce, the
deterministic rule baseline, and the registry lifecycle. Import them from here; the
modules behind them may move.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from airflow_dq_agent.agent.runner import stub_proposal
from airflow_dq_agent.config import Settings
from airflow_dq_agent.contracts.models import (
    EvalReport,
    Proposal,
    QualitySuiteReport,
    RemediationPlan,
)
from airflow_dq_agent.evals import evaluate_plan, evaluate_proposal
from airflow_dq_agent.load import clear_registry, preserved_registry, use_registry
from airflow_dq_agent.planning.compiler import (
    KeyAwareTargetSetResolver,
    TargetSetResolver,
    compile_remediation_plan,
)
from airflow_dq_agent.planning.targets import TargetSetLimitExceededError, fingerprint_target_rows

__all__ = [
    "KeyAwareTargetSetResolver",
    "TargetSetLimitExceededError",
    "TargetSetResolver",
    "Verdict",
    "clear_registry",
    "fingerprint_target_rows",
    "preserved_registry",
    "stub_proposal",
    "use_registry",
    "verify_proposal",
]


@dataclass(frozen=True)
class Verdict:
    """What the governed workflow would decide about one Candidate Proposal.

    ``plan`` and ``plan_evaluation`` are ``None`` when candidate evaluation refused the
    proposal, because a refused candidate is never compiled.
    """

    candidate_evaluation: EvalReport
    plan: RemediationPlan | None = None
    plan_evaluation: EvalReport | None = None

    @property
    def authorized(self) -> bool:
        """True only when the candidate passed and its compiled plan is executable and passed."""
        return (
            self.candidate_evaluation.passed
            and self.plan is not None
            and not self.plan.blocked
            and self.plan_evaluation is not None
            and self.plan_evaluation.passed
        )

    @property
    def refusal_reasons(self) -> tuple[str, ...]:
        """The reasons from the stage that refused, or an empty tuple when authorized."""
        if not self.candidate_evaluation.passed:
            return tuple(self.candidate_evaluation.blocked_reasons)
        if self.plan is not None and self.plan.blocked:
            return tuple(self.plan.blocked_reasons)
        if self.plan_evaluation is not None and not self.plan_evaluation.passed:
            return tuple(self.plan_evaluation.blocked_reasons)
        return ()


def verify_proposal(
    report: QualitySuiteReport,
    proposal: Proposal | dict[str, Any],
    *,
    target_sets: TargetSetResolver,
    settings: Settings | None = None,
) -> Verdict:
    """Evaluate the candidate, then compile and evaluate its plan unless the candidate is refused.

    ``target_sets`` is the caller's adapter for exact Remediation Target Sets; an in-memory
    adapter must fingerprint rows with ``fingerprint_target_rows`` to match the warehouse.
    Pass ``settings`` to pin evaluation thresholds; ``None`` reads the environment.
    Errors from the registry, the adapter or plan integrity propagate: callers fail closed.
    """
    candidate_evaluation = evaluate_proposal(report, proposal, settings=settings)
    if not candidate_evaluation.passed:
        return Verdict(candidate_evaluation)
    candidate = proposal if isinstance(proposal, Proposal) else Proposal.model_validate(proposal)
    plan = compile_remediation_plan(report, candidate, target_sets=target_sets)
    return Verdict(candidate_evaluation, plan, evaluate_plan(plan))
