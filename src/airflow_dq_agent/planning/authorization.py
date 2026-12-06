"""Pure authorization for admission, apply, and dry run.

Each mode owns an ordered table of checks. A payload with two faults is refused by whichever
check comes first in its mode's table, and that refusal is the one callers and Audit Lineage
see, so the order is part of the contract. tests/unit/test_authorization_matrix.py pins it:
changing a table below is a deliberate edit that the matrix has to be told about.

The gate opens no engine, no connection, and no file. The one check that needs Audit Lineage
(admission's approval lookup) is passed in, so a test can supply a fake and the gate stays
connection free.

Mode labels are fixed per mode and every input is required. Admission reads only the plan's
blocked flag, while apply and dry run also refuse any held item. That asymmetry is existing
behavior and is pinned by the matrix.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.contracts.models import (
    ApplyAdmission,
    EvalReport,
    ExecutablePlanItem,
    HumanDecision,
    QualitySuiteReport,
    RemediationPlan,
)
from airflow_dq_agent.planning.integrity import (
    verify_admission_integrity,
    verify_evaluation_integrity,
    verify_executable_params,
    verify_plan_integrity,
    verify_report_integrity,
)
from airflow_dq_agent.planning.policy_snapshot import verify_policy_snapshot
from airflow_dq_agent.quality.registry import get_check_spec

_ADMISSION = "admission"
_APPLY = "apply"
_DRY_RUN = "dry run"


@dataclass(frozen=True)
class AdmissionGrant:
    """What an authorized admission request may be built from."""

    evaluation_fingerprint: str
    decision_event_id: str
    expires_at: datetime


@dataclass(frozen=True)
class _Request:
    """The documents every mode examines, under the mode's fixed label."""

    label: str
    plan: RemediationPlan
    evaluation: EvalReport
    report: QualitySuiteReport


@dataclass(frozen=True)
class _AdmissionRequest(_Request):
    decision: HumanDecision
    issued_at: datetime
    ttl: timedelta

    @property
    def decided_at(self) -> datetime:
        decided_at = self.decision.decided_at
        return decided_at if decided_at.tzinfo is not None else decided_at.replace(tzinfo=UTC)

    @property
    def expires_at(self) -> datetime:
        return self.decided_at + self.ttl


@dataclass(frozen=True)
class _ApplyRequest(_Request):
    admission: ApplyAdmission


def _plan_is_not_flagged_blocked(request: _Request) -> None:
    if request.plan.blocked:
        raise PermissionError(f"Refusing {request.label}: remediation plan is blocked")


def _plan_has_no_blocked_or_held_item(request: _Request) -> None:
    plan = request.plan
    if plan.blocked or any(not isinstance(item, ExecutablePlanItem) for item in plan.items):
        raise PermissionError(f"Refusing {request.label}: remediation plan is blocked")


def _evaluation_passed(request: _Request) -> None:
    if not request.evaluation.passed:
        raise PermissionError(f"Refusing {request.label}: remediation-plan evaluation did not pass")


def _report_is_intact(request: _Request) -> None:
    verify_report_integrity(request.report, refusing=request.label)


def _plan_is_intact(request: _Request) -> None:
    verify_plan_integrity(request.plan, refusing=request.label)


def _verified_evaluation_fingerprint(request: _Request) -> str:
    return verify_evaluation_integrity(request.plan, request.evaluation, refusing=request.label)


def _evaluation_is_intact(request: _Request) -> None:
    _verified_evaluation_fingerprint(request)


def _policy_is_unchanged_since_evaluation(request: _Request) -> None:
    verify_policy_snapshot(request.plan, refusing=request.label, after="evaluation")


def _params_derive_from_policy(request: _Request) -> None:
    verify_executable_params(request.plan, report=request.report, refusing=request.label)


def _decision_is_an_approval(request: _AdmissionRequest) -> None:
    if request.decision.decision != "Approve":
        raise PermissionError(f"Refusing {request.label}: human decision is not an approval")


def _decision_is_not_after_issue(request: _AdmissionRequest) -> None:
    # Zero extra skew: a later decided_at would expand the mutation window beyond TTL.
    if request.decided_at > request.issued_at:
        raise PermissionError(
            f"Refusing {request.label}: human decision timestamp is after admission time"
        )


def _admission_has_not_expired(request: _AdmissionRequest) -> None:
    if request.expires_at <= request.issued_at:
        raise PermissionError(f"Refusing {request.label}: apply admission has expired")


def _refuse_conflicting_plan_items(plan: RemediationPlan) -> None:
    executable = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]
    seen_identities: set[tuple[str, str, tuple[str, ...]]] = set()
    for item in executable:
        identity = (
            item.action_id,
            item.table,
            tuple(sorted(evidence.check_id for evidence in item.evidence)),
        )
        if identity in seen_identities:
            raise PermissionError(
                "Refusing admission: duplicate executable items in the remediation plan"
            )
        seen_identities.add(identity)
    evidence_checks: set[str] = set()
    for item in executable:
        item_checks = {evidence.check_id for evidence in item.evidence}
        if item_checks & evidence_checks:
            raise PermissionError(
                "Refusing admission: overlapping executable items share quality evidence"
            )
        evidence_checks.update(item_checks)
    for item in executable:
        if len(item.evidence) != len({evidence.check_id for evidence in item.evidence}):
            raise PermissionError("Refusing admission: executable item repeats quality evidence")
    mutating_tables: set[str] = set()
    source_mutating_tables: dict[str, int] = {}
    referenced_by_item: list[tuple[int, set[str]]] = []
    for idx, item in enumerate(executable):
        action = get_governed_action(item.action_id)
        if action.mutates:
            if item.table in mutating_tables:
                raise PermissionError(
                    "Refusing admission: conflicting mutating actions on the same table"
                )
            mutating_tables.add(item.table)
        if action.mutates_source:
            source_mutating_tables[item.table] = idx
        refs = {
            table
            for evidence in item.evidence
            for table in action.referenced_tables(get_check_spec(evidence.check_id))
        }
        if refs:
            referenced_by_item.append((idx, refs))
    for idx, refs in referenced_by_item:
        if any(source_mutating_tables.get(ref_table) not in (None, idx) for ref_table in refs):
            raise PermissionError(
                "Refusing admission: conflicting source mutation on a referenced table"
            )


def _items_do_not_conflict(request: _AdmissionRequest) -> None:
    _refuse_conflicting_plan_items(request.plan)


def _admission_is_intact(request: _ApplyRequest) -> None:
    verify_admission_integrity(
        request.plan, request.evaluation, request.admission, refusing=request.label
    )


def _policy_is_unchanged_since_admission(request: _ApplyRequest) -> None:
    verify_policy_snapshot(
        request.plan, admission=request.admission, refusing=request.label, after="admission"
    )


def _admission_names_a_predecessor_event(request: _ApplyRequest) -> None:
    if not request.admission.decision_event_id.strip():
        raise ValueError("apply_plan requires a persisted predecessor audit event id")


def _predecessor_event_is_recorded(request: _Request) -> None:
    predecessor = request.evaluation.audit_event_id
    if not predecessor or not predecessor.strip():
        raise ValueError("apply_plan dry run requires a persisted predecessor audit event id")


# Admission asks Audit Lineage whether the human decision is durable between these two tables.
# The lookup is I/O, so it is passed in; nothing in either table touches a connection.
_ADMISSION_CHECKS_BEFORE_APPROVAL_LOOKUP: tuple[Callable[[_AdmissionRequest], None], ...] = (
    _report_is_intact,
    _plan_is_intact,
    _plan_is_not_flagged_blocked,
    _policy_is_unchanged_since_evaluation,
    _params_derive_from_policy,
    _evaluation_passed,
    _evaluation_is_intact,
    _decision_is_an_approval,
)
_ADMISSION_CHECKS_AFTER_APPROVAL_LOOKUP: tuple[Callable[[_AdmissionRequest], None], ...] = (
    _decision_is_not_after_issue,
    _admission_has_not_expired,
    _items_do_not_conflict,
)
_APPLY_CHECKS: tuple[Callable[[_ApplyRequest], None], ...] = (
    _plan_has_no_blocked_or_held_item,
    _evaluation_passed,
    _report_is_intact,
    _plan_is_intact,
    _evaluation_is_intact,
    _admission_is_intact,
    _policy_is_unchanged_since_admission,
    _params_derive_from_policy,
    _admission_names_a_predecessor_event,
)
_DRY_RUN_CHECKS: tuple[Callable[[_Request], None], ...] = (
    _plan_has_no_blocked_or_held_item,
    _evaluation_passed,
    _report_is_intact,
    _plan_is_intact,
    _evaluation_is_intact,
    _policy_is_unchanged_since_evaluation,
    _params_derive_from_policy,
    _predecessor_event_is_recorded,
)


def _run[R: _Request](checks: tuple[Callable[[R], None], ...], request: R) -> None:
    for check in checks:
        check(request)


def authorize_admission(
    plan: RemediationPlan,
    evaluation: EvalReport,
    decision: HumanDecision,
    *,
    report: QualitySuiteReport,
    issued_at: datetime,
    ttl: timedelta,
    verify_approval: Callable[[], str],
) -> AdmissionGrant:
    """Refuse unless one fresh, approved, fully executable plan may receive an admission.

    ``verify_approval`` resolves the Human Decision against Audit Lineage and returns the
    audit event id that records it. It is called exactly once, after the checks that need no
    lookup and before the time and conflict checks.
    """
    request = _AdmissionRequest(
        label=_ADMISSION,
        plan=plan,
        evaluation=evaluation,
        report=report,
        decision=decision,
        issued_at=issued_at,
        ttl=ttl,
    )
    _run(_ADMISSION_CHECKS_BEFORE_APPROVAL_LOOKUP, request)
    decision_event_id = verify_approval()
    _run(_ADMISSION_CHECKS_AFTER_APPROVAL_LOOKUP, request)
    return AdmissionGrant(
        # Pure, and already proven by the table above, so this cannot refuse. It is how the
        # grant reads the verified digest as a str without an assertion.
        evaluation_fingerprint=_verified_evaluation_fingerprint(request),
        decision_event_id=decision_event_id,
        expires_at=request.expires_at,
    )


def authorize_apply(
    plan: RemediationPlan,
    evaluation: EvalReport,
    admission: ApplyAdmission,
    *,
    report: QualitySuiteReport,
) -> None:
    """Refuse unless this admission authorizes mutation of exactly this evaluated plan."""
    _run(
        _APPLY_CHECKS,
        _ApplyRequest(
            label=_APPLY, plan=plan, evaluation=evaluation, report=report, admission=admission
        ),
    )


def authorize_dry_run(
    plan: RemediationPlan,
    evaluation: EvalReport,
    *,
    report: QualitySuiteReport,
) -> None:
    """Refuse unless this evaluated plan may be previewed against the warehouse.

    The dry run event follows the evaluation's own persisted audit event, so an evaluation
    without a recorded ``audit_event_id`` is refused last.
    """
    _run(
        _DRY_RUN_CHECKS,
        _Request(label=_DRY_RUN, plan=plan, evaluation=evaluation, report=report),
    )
