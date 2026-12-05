"""Compile an untrusted candidate proposal into a controlled remediation plan."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from typing import Protocol
from uuid import uuid4

from sqlalchemy.exc import SQLAlchemyError

from airflow_dq_agent import check_policy
from airflow_dq_agent.contracts.fingerprints import canonical_fingerprint
from airflow_dq_agent.contracts.models import (
    CandidateAction,
    ExecutablePlanItem,
    NonExecutablePlanItem,
    Proposal,
    QualityEvidence,
    RemediationPlan,
    TargetSet,
)
from airflow_dq_agent.planning.integrity import (
    plan_payload_fingerprint,
)
from airflow_dq_agent.planning.policy_snapshot import policy_snapshot_fingerprint
from airflow_dq_agent.planning.targets import TargetSetLimitExceededError


class TargetSetResolver(Protocol):
    """The seam that obtains an exact, non-durable remediation target summary."""

    @property
    def warehouse_environment_id(self) -> str: ...

    def resolve(
        self,
        *,
        report_run_id: str,
        check_id: str,
        action_id: str,
        table: str,
        params: dict[str, object],
    ) -> TargetSet: ...


def _blocked_item(
    *,
    index: int,
    evidence: Sequence[QualityEvidence],
    reason: str,
) -> NonExecutablePlanItem:
    return NonExecutablePlanItem(
        item_id=f"candidate-{index}", evidence=tuple(evidence), reason=reason
    )


def candidate_action_identity(action: CandidateAction) -> tuple[str, tuple[tuple[str, str], ...]]:
    """Identity used to refuse duplicate (action_id, Quality Evidence) requests."""
    evidence = tuple(sorted((item.check_id, item.contract_id) for item in action.evidence))
    return (action.action_id, evidence)


def compile_remediation_plan(
    report: object,
    candidate: Proposal,
    *,
    target_sets: TargetSetResolver,
    warehouse_environment_id: str | None = None,
) -> RemediationPlan:
    """Compile one candidate action into one plan item without inventing mutations.

    Any unavailable action, invalid evidence, target lookup failure, or omitted failed
    check becomes an explicit non-executable outcome.  The returned plan is therefore
    complete enough to audit even when it is blocked from evaluation and admission.
    """
    from airflow_dq_agent.contracts.models import QualitySuiteReport

    if not isinstance(report, QualitySuiteReport):
        report = QualitySuiteReport.model_validate(report)
    report_failures = check_policy.failed_checks_by_id(report)
    items: list[ExecutablePlanItem | NonExecutablePlanItem] = []
    covered: set[str] = set()
    duplicate_identities = {
        identity
        for identity, count in Counter(
            candidate_action_identity(requested) for requested in candidate.candidate_actions
        ).items()
        if count > 1
    }

    if report.incomplete:
        for index, requested in enumerate(candidate.candidate_actions):
            evidence = list(requested.evidence)
            if evidence:
                items.append(
                    _blocked_item(
                        index=index,
                        evidence=evidence,
                        reason="quality suite is incomplete",
                    )
                )
    else:
        for index, requested in enumerate(candidate.candidate_actions):
            evidence = list(requested.evidence)
            if candidate_action_identity(requested) in duplicate_identities:
                items.append(
                    _blocked_item(
                        index=index,
                        evidence=evidence,
                        reason="duplicate candidate action and quality evidence",
                    )
                )
                covered.update(
                    entry.check_id for entry in evidence if entry.check_id in report_failures
                )
                continue
            try:
                justification = check_policy.justify_action(
                    action_id=requested.action_id,
                    evidence=requested.evidence,
                    report_failures=report_failures,
                )
                specs = justification.specs
                if any(spec.table != specs[0].table for spec in specs):
                    raise ValueError("one plan item cannot target more than one contracted table")
                try:
                    target_set = target_sets.resolve(
                        report_run_id=report.run_id,
                        check_id=specs[0].check_id,
                        action_id=requested.action_id,
                        table=specs[0].table,
                        params=justification.params,
                    )
                except TargetSetLimitExceededError as exc:
                    raise check_policy.PolicyRefusal(
                        "target set exceeded safety cap",
                        blocked_reason="remediation target set exceeded configured row safety cap",
                    ) from exc
                except (KeyError, ValueError, SQLAlchemyError) as exc:
                    raise check_policy.PolicyRefusal(
                        "target lookup failed",
                        blocked_reason="remediation target set could not be resolved",
                    ) from exc
                item = ExecutablePlanItem(
                    item_id=f"candidate-{index}",
                    action_id=requested.action_id,
                    table=specs[0].table,
                    params=justification.params,
                    evidence=tuple(evidence),
                    target_set=target_set,
                    policy_fingerprint=policy_snapshot_fingerprint(specs, requested.action_id),
                )
                items.append(item)
                covered.update(entry.check_id for entry in evidence)
            except (KeyError, ValueError) as exc:
                items.append(
                    _blocked_item(
                        index=index,
                        evidence=evidence,
                        reason=(
                            exc.blocked_reason
                            if isinstance(exc, check_policy.PolicyRefusal)
                            else "candidate action is unavailable under the controlled policy"
                        ),
                    )
                )
                covered.update(
                    entry.check_id for entry in evidence if entry.check_id in report_failures
                )

    omitted = [
        QualityEvidence(check_id=check_id, contract_id=failed.contract_id)
        for check_id, failed in report_failures.items()
        if check_id not in covered
    ]
    if omitted and not report.incomplete:
        items.append(
            NonExecutablePlanItem(
                item_id="omitted-failures",
                evidence=tuple(omitted),
                reason="candidate proposal omitted failed-check coverage",
            )
        )
    blocked_reasons = [item.reason for item in items if isinstance(item, NonExecutablePlanItem)]
    if report.incomplete:
        blocked_reasons.append("quality suite is incomplete")
    policy_fingerprint = canonical_fingerprint(
        [item.policy_fingerprint for item in items if isinstance(item, ExecutablePlanItem)]
    )
    candidate_fingerprint = canonical_fingerprint(candidate)
    plan_id = uuid4().hex
    bound_environment_id = (
        warehouse_environment_id
        if warehouse_environment_id is not None
        else target_sets.warehouse_environment_id
    )
    if not isinstance(bound_environment_id, str) or not bound_environment_id.strip():
        raise ValueError("warehouse_environment_id must be a non-empty string")
    plan_fingerprint = plan_payload_fingerprint(
        plan_id=plan_id,
        quality_run_id=report.run_id,
        candidate_fingerprint=candidate_fingerprint,
        policy_fingerprint=policy_fingerprint,
        warehouse_environment_id=bound_environment_id,
        items=items,
    )
    return RemediationPlan(
        plan_id=plan_id,
        quality_run_id=report.run_id,
        candidate_fingerprint=candidate_fingerprint,
        policy_fingerprint=policy_fingerprint,
        items=tuple(items),
        blocked=bool(blocked_reasons),
        blocked_reasons=blocked_reasons,
        warehouse_environment_id=bound_environment_id,
        fingerprint=plan_fingerprint,
    )
