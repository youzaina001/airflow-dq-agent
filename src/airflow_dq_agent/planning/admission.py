"""Whole-plan, time-bounded authorization for controlled mutation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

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


class AdmissionExpiredError(PermissionError):
    """The apply admission's lifetime ended before the statement it protects could start."""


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
