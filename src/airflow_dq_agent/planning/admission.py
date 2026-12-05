"""Whole-plan, time-bounded authorization for controlled mutation."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from airflow_dq_agent.contracts.models import (
    ApplyAdmission,
    EvalReport,
    HumanDecision,
    QualitySuiteReport,
    RemediationPlan,
)
from airflow_dq_agent.planning.authorization import authorize_admission
from airflow_dq_agent.planning.integrity import (
    admission_payload_fingerprint,
    verify_decision_integrity,
)
from airflow_dq_agent.planning.review import build_approval_review
from airflow_dq_agent.traces.repository import AuditLineageLookup

logger = logging.getLogger(__name__)


class AdmissionExpiredError(PermissionError):
    """The apply admission's lifetime ended before the statement it protects could start."""


class AdmissionConsumedError(PermissionError):
    """The apply admission already carries a committed apply result."""


@dataclass(frozen=True)
class CommittedApplyRecord:
    """One row returned by `dq.committed_apply_result(:admission_id)`."""

    run_id: str
    plan_id: str | None
    target_count: int | None
    rowcount: int | None
    event_body: object


def _is_serialization_failure(exc: BaseException) -> bool:
    """Detect a SQLSTATE 40001 abort: the txn rolled back, commit fate unknown."""
    return getattr(getattr(exc, "orig", None), "sqlstate", None) == "40001"


def _read_admission_clock(
    clock: Callable[[], datetime] | None,
    now: datetime | None,
) -> datetime:
    if clock is not None:
        return clock()
    if now is not None:
        return now
    return datetime.now(UTC)


def _remaining_lifetime_ms(admission: ApplyAdmission, reading: datetime) -> int:
    """A spent admission must refuse; a zero timeout would disable the wait bound."""
    remaining_ms = int((admission.expires_at - reading).total_seconds() * 1000)
    if reading > admission.expires_at or remaining_ms <= 0:
        raise AdmissionExpiredError("Refusing apply: apply admission has expired")
    return remaining_ms


def _arm_admission_deadline(
    connection: Connection,
    admission: ApplyAdmission,
    *,
    clock: Callable[[], datetime] | None,
    now: datetime | None,
) -> None:
    """Bound the next statements by the admission's remaining lifetime, or refuse.

    Setting the timeouts takes time, so the clock is read again once they are in place: a
    statement must not start on an admission that expired while it was being armed.
    """
    remaining_ms = _remaining_lifetime_ms(admission, _read_admission_clock(clock, now))
    connection.execute(text(f"SET LOCAL statement_timeout = {remaining_ms}"))
    connection.execute(text(f"SET LOCAL lock_timeout = {remaining_ms}"))
    _remaining_lifetime_ms(admission, _read_admission_clock(clock, now))


def _refuse_consumed_admission(connection: Connection, admission: ApplyAdmission) -> None:
    consumed = connection.execute(
        text("SELECT dq.admission_consumed(:admission_id)"),
        {"admission_id": admission.admission_id},
    ).scalar()
    if consumed:
        raise AdmissionConsumedError("Refusing apply: apply admission has already been consumed")


def _lookup_committed_result(
    database: Engine,
    admission: ApplyAdmission,
) -> CommittedApplyRecord | None:
    """Look up the committed result for this admission in a fresh read-only transaction.

    Deliberately read-only: a repeated or expired call may report the committed outcome, but
    the lookup never authorizes a new mutation and never mints fresh authority.
    """
    with database.begin() as connection:
        connection.execute(text("SET TRANSACTION READ ONLY"))
        row = connection.execute(
            text(
                "SELECT run_id, plan_id, target_count, rowcount, event_body "
                "FROM dq.committed_apply_result(:admission_id)"
            ),
            {"admission_id": admission.admission_id},
        ).first()
    if row is None:
        return None
    run_id, plan_id, target_count, rowcount, event_body = row
    parsed_body = json.loads(event_body) if isinstance(event_body, (str, bytes)) else event_body
    return CommittedApplyRecord(
        run_id=str(run_id),
        plan_id=plan_id if isinstance(plan_id, str) else None,
        target_count=(
            target_count
            if isinstance(target_count, int) and not isinstance(target_count, bool)
            else None
        ),
        rowcount=(
            rowcount if isinstance(rowcount, int) and not isinstance(rowcount, bool) else None
        ),
        event_body=parsed_body,
    )


def admitted_transaction[R](
    database: Engine,
    admission: ApplyAdmission,
    *,
    authorize: Callable[[], None],
    run: Callable[[Connection, Callable[[], None]], R],
    recover: Callable[[CommittedApplyRecord], R],
    on_failure: Callable[[], None],
    clock: Callable[[], datetime] | None = None,
    now: datetime | None = None,
) -> R:
    """Execute one apply transaction under a time-bounded, one-shot Apply Admission.

    Owns the transaction lifecycle without executing warehouse DML itself:
    entry expiry with read-only recovery, SERIALIZABLE isolation, per-statement
    deadline arming with a post-`SET LOCAL lock_timeout` clock recheck,
    in-transaction re-authorization, one-shot consume refusal, commit-time
    recovery for consumed, serialization, and expiry triggers, and `on_failure`
    notification only for non-recovery failures.
    """
    applied_at = _read_admission_clock(clock, now)
    if applied_at > admission.expires_at:
        try:
            record = _lookup_committed_result(database, admission)
        except Exception:
            logger.warning(
                "expired-admission recovery lookup failed; refusing the expired admission"
            )
            record = None
        if record is not None:
            return recover(record)
        raise AdmissionExpiredError("Refusing apply: apply admission has expired")

    try:
        with database.begin() as connection:
            connection.execute(text("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"))

            def arm_deadline() -> None:
                _arm_admission_deadline(connection, admission, clock=clock, now=now)

            arm_deadline()
            authorize()
            _refuse_consumed_admission(connection, admission)
            outcome = run(connection, arm_deadline)
    except AdmissionConsumedError as exc:
        record = _lookup_committed_result(database, admission)
        if record is not None:
            return recover(record)
        raise PermissionError(
            "Refusing apply: apply admission has already been consumed and its "
            "committed result could not be recovered"
        ) from exc
    except Exception as exc:
        if _is_serialization_failure(exc) or isinstance(exc, AdmissionExpiredError):
            record = _lookup_committed_result(database, admission)
            if record is not None:
                return recover(record)
            if _is_serialization_failure(exc):
                raise PermissionError(
                    "Refusing apply: apply could not commit under concurrent access and "
                    "its committed result could not be recovered"
                ) from exc
            raise
        on_failure()
        raise
    return outcome


def _verify_durable_approval(
    plan: RemediationPlan,
    evaluation: EvalReport,
    decision: HumanDecision,
    *,
    ttl: timedelta,
    audit_repository: AuditLineageLookup | None,
) -> str:
    """Resolve the Human Decision against Audit Lineage and the reviewed payload."""
    audit_event_id = decision.audit_event_id
    if not audit_event_id or not audit_event_id.strip():
        raise PermissionError("Refusing admission: human decision has no durable audit event")
    if audit_repository is None:
        raise PermissionError("Refusing admission: audit lineage lookup is required")
    event = audit_repository.get(audit_event_id)
    if event is None or event.event_id != audit_event_id:
        raise PermissionError("Refusing admission: human decision audit event was not found")
    if event.kind != "human_approved" or event.decision_outcome != "Approve":
        raise PermissionError("Refusing admission: audit event is not a human approval")
    if event.decision_id != decision.decision_id:
        raise PermissionError("Refusing admission: human decision does not match audit lineage")
    if event.quality_run_id != plan.quality_run_id:
        raise PermissionError(
            "Refusing admission: human decision does not belong to this quality run"
        )
    if event.plan_id != plan.plan_id or event.plan_fingerprint != plan.fingerprint:
        raise PermissionError(
            "Refusing admission: human decision does not belong to this remediation plan"
        )
    if event.decision_actor != decision.actor:
        raise PermissionError(
            "Refusing admission: human decision actor does not match audit lineage"
        )
    verify_decision_integrity(
        decision,
        refusing="admission",
        event_fingerprint=event.decision_fingerprint,
    )
    if (
        event.evaluation_id != evaluation.evaluation_id
        or event.evaluation_fingerprint != evaluation.fingerprint
    ):
        raise PermissionError(
            "Refusing admission: human decision does not belong to this evaluation"
        )
    review = build_approval_review(plan, evaluation, ttl=ttl)
    bound = decision.review_fingerprint
    if not bound or bound != review.fingerprint or event.review_fingerprint != review.fingerprint:
        raise PermissionError("Refusing admission: human decision does not bind the reviewed plan")
    if not event.predecessor_ids:
        raise PermissionError("Refusing admission: human decision has no reviewed predecessor")
    predecessor = audit_repository.get(event.predecessor_ids[0])
    if predecessor is None or predecessor.kind != "approval_review":
        raise PermissionError("Refusing admission: approval review audit event was not found")
    if (
        predecessor.review_fingerprint != review.fingerprint
        or predecessor.evaluation_id != evaluation.evaluation_id
        or predecessor.evaluation_fingerprint != evaluation.fingerprint
    ):
        raise PermissionError(
            "Refusing admission: approval review does not belong to this evaluation"
        )
    if evaluation.audit_event_id and predecessor.predecessor_ids != [evaluation.audit_event_id]:
        raise PermissionError(
            "Refusing admission: approval review does not belong to this evaluation"
        )
    return audit_event_id


def create_apply_admission(
    plan: RemediationPlan,
    evaluation: EvalReport,
    decision: HumanDecision,
    *,
    report: QualitySuiteReport,
    now: datetime | None = None,
    ttl: timedelta = timedelta(hours=24),
    audit_repository: AuditLineageLookup | None = None,
) -> ApplyAdmission:
    """Create admission only for one fresh, approved, fully executable plan."""
    issued_at = now or datetime.now(UTC)
    grant = authorize_admission(
        plan,
        evaluation,
        decision,
        report=report,
        issued_at=issued_at,
        ttl=ttl,
        verify_approval=lambda: _verify_durable_approval(
            plan,
            evaluation,
            decision,
            ttl=ttl,
            audit_repository=audit_repository,
        ),
    )
    admission_id = uuid4().hex
    fingerprint = admission_payload_fingerprint(
        admission_id=admission_id,
        quality_run_id=plan.quality_run_id,
        plan_id=plan.plan_id,
        plan_fingerprint=plan.fingerprint,
        evaluation_id=evaluation.evaluation_id,
        evaluation_fingerprint=grant.evaluation_fingerprint,
        decision_id=decision.decision_id,
        decision_event_id=grant.decision_event_id,
        policy_fingerprint=plan.policy_fingerprint,
        warehouse_environment_id=plan.warehouse_environment_id,
        issued_at=issued_at,
        expires_at=grant.expires_at,
    )
    return ApplyAdmission(
        admission_id=admission_id,
        quality_run_id=plan.quality_run_id,
        plan_id=plan.plan_id,
        plan_fingerprint=plan.fingerprint,
        evaluation_id=evaluation.evaluation_id,
        evaluation_fingerprint=grant.evaluation_fingerprint,
        decision_id=decision.decision_id,
        decision_event_id=grant.decision_event_id,
        policy_fingerprint=plan.policy_fingerprint,
        warehouse_environment_id=plan.warehouse_environment_id,
        issued_at=issued_at,
        expires_at=grant.expires_at,
        fingerprint=fingerprint,
    )
