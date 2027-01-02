"""Compile an untrusted candidate proposal into a controlled remediation plan."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4

from sqlalchemy.exc import SQLAlchemyError

from airflow_dq_agent import check_policy
from airflow_dq_agent.action_definitions import get_governed_action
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

_INCOMPLETE_SUITE_REASON = "quality suite is incomplete"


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


@runtime_checkable
class _KeyAwareTargetSetResolver(Protocol):
    """Optional resolver seam returning transient PK tuples for compile-time overlap checks."""

    def resolve_with_keys(
        self,
        *,
        report_run_id: str,
        check_id: str,
        action_id: str,
        table: str,
        params: dict[str, object],
    ) -> tuple[TargetSet, frozenset[tuple[Any, ...]]]: ...


def _block_conflicting_executable_items(
    items: list[ExecutablePlanItem | NonExecutablePlanItem],
    resolved_keys: Mapping[str, frozenset[tuple[Any, ...]]],
) -> list[ExecutablePlanItem | NonExecutablePlanItem]:
    """Block compiled mutating items that collide on controlled step or target PKs."""
    step_groups: dict[tuple[str, str, str], list[str]] = {}
    table_key_items: dict[str, dict[tuple[Any, ...], list[str]]] = {}

    for item in items:
        if not isinstance(item, ExecutablePlanItem):
            continue
        if not get_governed_action(item.action_id).mutates:
            continue
        step_key = (item.action_id, item.table, canonical_fingerprint(dict(item.params)))
        step_groups.setdefault(step_key, []).append(item.item_id)
        row_keys = resolved_keys.get(item.item_id)
        if row_keys:
            by_key = table_key_items.setdefault(item.table, {})
            for pk in row_keys:
                by_key.setdefault(pk, []).append(item.item_id)

    duplicate_step_ids = {
        item_id for group in step_groups.values() if len(group) > 1 for item_id in group
    }
    overlapping_pk_ids = {
        item_id
        for by_key in table_key_items.values()
        for group in by_key.values()
        if len(group) > 1
        for item_id in group
    }
    if not duplicate_step_ids and not overlapping_pk_ids:
        return items

    updated: list[ExecutablePlanItem | NonExecutablePlanItem] = []
    for item in items:
        if isinstance(item, ExecutablePlanItem) and item.item_id in duplicate_step_ids:
            updated.append(
                NonExecutablePlanItem(
                    item_id=item.item_id,
                    evidence=item.evidence,
                    reason="conflicting candidate actions target the same remediation step",
                )
            )
        elif isinstance(item, ExecutablePlanItem) and item.item_id in overlapping_pk_ids:
            updated.append(
                NonExecutablePlanItem(
                    item_id=item.item_id,
                    evidence=item.evidence,
                    reason="overlapping remediation target sets share primary keys",
                )
            )
        else:
            updated.append(item)
    return updated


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
    resolved_keys: dict[str, frozenset[tuple[Any, ...]]] = {}
    duplicate_identities = {
        identity
        for identity, count in Counter(
            candidate_action_identity(requested) for requested in candidate.candidate_actions
        ).items()
        if count > 1
    }
    evidence_counts: Counter[str] = Counter()
    for requested in candidate.candidate_actions:
        evidence_counts.update({entry.check_id for entry in requested.evidence})
    shared_check_ids = {check_id for check_id, count in evidence_counts.items() if count > 1}

    if report.incomplete:
        for index, requested in enumerate(candidate.candidate_actions):
            evidence = list(requested.evidence)
            if evidence:
                items.append(
                    _blocked_item(
                        index=index,
                        evidence=evidence,
                        reason=_INCOMPLETE_SUITE_REASON,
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
            if any(entry.check_id in shared_check_ids for entry in evidence):
                items.append(
                    _blocked_item(
                        index=index,
                        evidence=evidence,
                        reason="overlapping candidate actions share quality evidence",
                    )
                )
                covered.update(
                    entry.check_id for entry in evidence if entry.check_id in report_failures
                )
                continue
            if len(evidence) != len({entry.check_id for entry in evidence}):
                items.append(
                    _blocked_item(
                        index=index,
                        evidence=evidence,
                        reason="candidate action repeats quality evidence",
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
                row_keys: frozenset[tuple[Any, ...]] | None = None
                try:
                    if isinstance(target_sets, _KeyAwareTargetSetResolver):
                        target_set, row_keys = target_sets.resolve_with_keys(
                            report_run_id=report.run_id,
                            check_id=specs[0].check_id,
                            action_id=requested.action_id,
                            table=specs[0].table,
                            params=justification.params,
                        )
                    else:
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
                if row_keys:
                    resolved_keys[item.item_id] = row_keys
                covered.update(entry.check_id for entry in evidence)
            except (KeyError, ValueError) as exc:
                items.append(
                    _blocked_item(
                        index=index,
                        evidence=evidence,
                        reason=(
                            exc.blocked_reason
                            if isinstance(exc, check_policy.PolicyRefusal)
                            else check_policy.ACTION_UNAVAILABLE_REASON
                        ),
                    )
                )
                covered.update(
                    entry.check_id for entry in evidence if entry.check_id in report_failures
                )

    items = _block_conflicting_executable_items(items, resolved_keys)
    resolved_keys.clear()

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
        blocked_reasons.append(_INCOMPLETE_SUITE_REASON)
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
