import ast
import inspect
import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Literal

import pytest
from sqlalchemy.exc import OperationalError

from airflow_dq_agent.apply import apply_plan
from airflow_dq_agent.contracts import (
    ApplyAdmission,
    AuditEvent,
    CandidateAction,
    DecisionBinding,
    EvalReport,
    ExecutablePlanItem,
    HumanDecision,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
    RemediationPlan,
    TargetSet,
)
from airflow_dq_agent.contracts.fingerprints import report_payload_fingerprint
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.hitl import record_human_decision
from airflow_dq_agent.planning import admission as admission_module
from airflow_dq_agent.planning import compile_remediation_plan, current_policy_fingerprint
from airflow_dq_agent.planning.admission import (
    AdmissionConsumedError,
    AdmissionExpiredError,
    CommittedApplyRecord,
    admitted_transaction,
    create_apply_admission,
)
from airflow_dq_agent.planning.authorization import _refuse_conflicting_plan_items
from airflow_dq_agent.planning.integrity import plan_payload_fingerprint
from airflow_dq_agent.planning.review import build_approval_review
from airflow_dq_agent.quality.registry import CHECK_SPECS, CheckPolicy
from airflow_dq_agent.traces import InMemoryAuditRepository, PostgresAuditRepository
from airflow_dq_agent.traces.lineage import decision_event, quality_report_event, review_event


class _TargetSets:
    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, **_: object) -> TargetSet:
        return TargetSet(count=5, fingerprint="targets:orders-null-v1")


def _evaluated_plan(
    actions: tuple[tuple[str, str], ...] = (
        ("quarantine_nulls", "fact_orders.total_amount.completeness"),
    ),
) -> tuple[RemediationPlan, EvalReport, QualitySuiteReport]:
    report = seeded_failure_report()
    checks = [report.get(check_id) for _, check_id in actions]
    assert all(check is not None for check in checks)
    scoped_report = report.model_copy(update={"checks": checks})
    scoped_report = scoped_report.model_copy(
        update={"fingerprint": report_payload_fingerprint(scoped_report)}
    )
    candidate = Proposal(
        summary="Quarantine failed rows.",
        root_cause_hypothesis="A required value was omitted.",
        candidate_actions=[
            CandidateAction(
                action_id=action_id,
                evidence=[
                    QualityEvidence(
                        check_id=check_id, contract_id=CHECK_SPECS[check_id].contract_id
                    )
                ],
                rationale="Preserve source rows for review.",
            )
            for action_id, check_id in actions
        ],
        confidence=0.9,
    )
    plan = compile_remediation_plan(scoped_report, candidate, target_sets=_TargetSets())
    return plan, evaluate_plan(plan), scoped_report


def test_conflicting_mutating_items_are_refused_before_admission() -> None:
    plan, evaluation, report = _evaluated_plan(
        (
            ("quarantine_nulls", "fact_orders.total_amount.completeness"),
            ("quarantine_invalids", "fact_orders.status.validity"),
        )
    )
    assert not plan.blocked
    assert evaluation.passed
    decision, repository = _bound_approval(plan, evaluation)
    with pytest.raises(PermissionError, match="conflicting"):
        create_apply_admission(
            plan, evaluation, decision, report=report, audit_repository=repository
        )


def _bound_approval(
    plan: RemediationPlan,
    evaluation: EvalReport,
    *,
    actor: str = "approver-1",
    note: str = "Reviewed target set.",
    ttl: timedelta = timedelta(hours=24),
    decided_at: datetime | None = None,
    quality_run_id: str | None = None,
    plan_id: str | None = None,
    plan_fingerprint: str | None = None,
    review_fingerprint: str | None = None,
    outcome: Literal["Approve", "Reject", "Timeout"] = "Approve",
) -> tuple[HumanDecision, InMemoryAuditRepository]:
    review = build_approval_review(plan, evaluation, ttl=ttl)
    shown = review_event(review, evaluation, "evaluation-event-1")
    decision_kwargs: dict[str, object] = {
        "decision": outcome,
        "actor": actor,
        "note": note,
        "review_fingerprint": review.fingerprint
        if review_fingerprint is None
        else review_fingerprint,
    }
    if decided_at is not None:
        decision_kwargs["decided_at"] = decided_at
    decision = HumanDecision(**decision_kwargs)  # type: ignore[arg-type]
    event = decision_event(
        quality_run_id or plan.quality_run_id,
        decision,
        shown,
        binding=DecisionBinding(
            plan_id=plan.plan_id if plan_id is None else plan_id,
            plan_fingerprint=plan.fingerprint if plan_fingerprint is None else plan_fingerprint,
            evaluation_id=evaluation.evaluation_id,
            evaluation_fingerprint=evaluation.fingerprint,
        ),
    )
    return (
        decision.model_copy(update={"audit_event_id": event.event_id}),
        InMemoryAuditRepository([shown, event]),
    )


def _assert_refusal_is_safe(exc: BaseException) -> None:
    message = str(exc)
    lowered = message.lower()
    assert "sample" not in lowered
    assert "sample_failures" not in lowered
    assert "9001" not in message
    assert "shippped" not in lowered


def test_unaudited_human_decision_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()

    with pytest.raises(PermissionError, match="human decision has no durable audit event"):
        create_apply_admission(
            plan,
            evaluation,
            HumanDecision(decision="Approve", actor="approver-1", note="Reviewed target set."),
            report=report,
            audit_repository=InMemoryAuditRepository(),
        )


@pytest.mark.parametrize("audit_event_id", ["", " ", "\t\n"])
def test_blank_audit_event_id_cannot_create_apply_admission(audit_event_id: str) -> None:
    plan, evaluation, report = _evaluated_plan()

    with pytest.raises(PermissionError, match="human decision has no durable audit event"):
        create_apply_admission(
            plan,
            evaluation,
            HumanDecision(
                decision="Approve",
                actor="approver-1",
                note="Reviewed target set.",
                audit_event_id=audit_event_id,
            ),
            report=report,
            audit_repository=InMemoryAuditRepository(),
        )


def test_admission_fails_closed_without_audit_lineage_lookup() -> None:
    plan, evaluation, report = _evaluated_plan()
    review = build_approval_review(plan, evaluation)

    with pytest.raises(PermissionError, match="audit lineage lookup is required") as refused:
        create_apply_admission(
            plan,
            evaluation,
            HumanDecision(
                decision="Approve",
                actor="approver-1",
                note="Reviewed target set.",
                review_fingerprint=review.fingerprint,
                audit_event_id="decision-event-1",
            ),
            report=report,
        )
    _assert_refusal_is_safe(refused.value)


def test_fabricated_decision_event_is_refused_without_a_repository_hit() -> None:
    plan, evaluation, report = _evaluated_plan()
    review = build_approval_review(plan, evaluation)

    with pytest.raises(PermissionError, match="audit event was not found") as refused:
        create_apply_admission(
            plan,
            evaluation,
            HumanDecision(
                decision="Approve",
                actor="approver-1",
                note="Reviewed target set.",
                review_fingerprint=review.fingerprint,
                audit_event_id="decision-event-1",
            ),
            report=report,
            audit_repository=InMemoryAuditRepository(),
        )
    _assert_refusal_is_safe(refused.value)


@pytest.mark.parametrize("outcome", ["Reject", "Timeout"])
def test_non_approval_cannot_create_apply_admission(outcome: str) -> None:
    plan, evaluation, report = _evaluated_plan()
    decision, repository = _bound_approval(plan, evaluation, outcome=outcome)

    with pytest.raises(PermissionError, match="not an approval") as refused:
        create_apply_admission(
            plan, evaluation, decision, report=report, audit_repository=repository
        )
    _assert_refusal_is_safe(refused.value)


def test_reject_audit_event_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    review = build_approval_review(plan, evaluation)
    rejected = HumanDecision(
        decision="Reject",
        actor="approver-1",
        note="Needs another look.",
        fingerprint=review.fingerprint,
    )
    event = decision_event(
        plan.quality_run_id,
        rejected,
        "evaluation-event-1",
        binding=DecisionBinding(
            plan_id=plan.plan_id,
            plan_fingerprint=plan.fingerprint,
        ),
    )
    forged = rejected.model_copy(update={"decision": "Approve", "audit_event_id": event.event_id})

    with pytest.raises(PermissionError, match="not a human approval") as refused:
        create_apply_admission(
            plan,
            evaluation,
            forged,
            report=report,
            audit_repository=InMemoryAuditRepository([event]),
        )
    _assert_refusal_is_safe(refused.value)


def test_timeout_audit_event_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    review = build_approval_review(plan, evaluation)
    timed_out = HumanDecision(
        decision="Timeout",
        actor="airflow-timeout",
        note="waited",
        fingerprint=review.fingerprint,
    )
    event = decision_event(
        plan.quality_run_id,
        timed_out,
        "evaluation-event-1",
        binding=DecisionBinding(
            plan_id=plan.plan_id,
            plan_fingerprint=plan.fingerprint,
        ),
    )
    forged = HumanDecision(
        decision="Approve",
        actor="approver-1",
        note="Reviewed target set.",
        fingerprint=review.fingerprint,
        audit_event_id=event.event_id,
    )

    with pytest.raises(PermissionError, match="not a human approval") as refused:
        create_apply_admission(
            plan,
            evaluation,
            forged,
            report=report,
            audit_repository=InMemoryAuditRepository([event]),
        )
    _assert_refusal_is_safe(refused.value)


def test_approval_for_another_plan_or_run_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    decision, other_run = _bound_approval(plan, evaluation, quality_run_id="other-quality-run")
    with pytest.raises(PermissionError, match="does not belong to this quality run") as refused:
        create_apply_admission(
            plan, evaluation, decision, report=report, audit_repository=other_run
        )
    _assert_refusal_is_safe(refused.value)

    decision, other_plan = _bound_approval(plan, evaluation, plan_id="other-plan")
    with pytest.raises(
        PermissionError, match="does not belong to this remediation plan"
    ) as refused:
        create_apply_admission(
            plan, evaluation, decision, report=report, audit_repository=other_plan
        )
    _assert_refusal_is_safe(refused.value)

    decision, other_fp = _bound_approval(plan, evaluation, plan_fingerprint="sha256:other")
    with pytest.raises(
        PermissionError, match="does not belong to this remediation plan"
    ) as refused:
        create_apply_admission(plan, evaluation, decision, report=report, audit_repository=other_fp)
    _assert_refusal_is_safe(refused.value)


def test_approval_for_another_evaluation_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    other = evaluation.model_copy(update={"evaluation_id": "other-evaluation"})
    assert other.fingerprint == evaluation.fingerprint
    decision, repository = _bound_approval(plan, evaluation)

    with pytest.raises(PermissionError, match="evaluation") as refused:
        create_apply_admission(plan, other, decision, report=report, audit_repository=repository)
    _assert_refusal_is_safe(refused.value)


def test_approval_with_mismatched_decision_id_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    decision, repository = _bound_approval(plan, evaluation)
    swapped = decision.model_copy(update={"decision_id": "forged-decision"})

    with pytest.raises(PermissionError, match="does not match audit lineage") as refused:
        create_apply_admission(
            plan, evaluation, swapped, report=report, audit_repository=repository
        )
    _assert_refusal_is_safe(refused.value)


def test_approval_event_with_non_approve_outcome_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    decision, repository = _bound_approval(plan, evaluation)
    event = repository.get(decision.audit_event_id or "")
    assert event is not None
    lying = event.model_copy(update={"decision_outcome": "Reject"})

    with pytest.raises(PermissionError, match="not a human approval") as refused:
        create_apply_admission(
            plan,
            evaluation,
            decision,
            report=report,
            audit_repository=InMemoryAuditRepository([lying]),
        )
    _assert_refusal_is_safe(refused.value)


def test_postgres_audit_repository_returns_none_for_missing_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _EmptyResult:
        def first(self) -> None:
            return None

    class _Connection:
        def execute(self, statement: object, params: object = None) -> _EmptyResult:
            del statement, params
            return _EmptyResult()

        def __enter__(self) -> object:
            return self

        def __exit__(self, *_: object) -> None:
            return None

    class _Engine:
        def connect(self) -> _Connection:
            return _Connection()

    monkeypatch.setattr(
        "airflow_dq_agent.traces.repository.make_engine", lambda *_a, **_k: _Engine()
    )

    assert PostgresAuditRepository("postgresql+psycopg://unused").get("decision-event-1") is None


def test_approval_from_another_actor_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    decision, repository = _bound_approval(plan, evaluation, actor="approver-1")
    swapped = decision.model_copy(update={"actor": "approver-2"})

    with pytest.raises(PermissionError, match="actor does not match audit lineage") as refused:
        create_apply_admission(
            plan, evaluation, swapped, report=report, audit_repository=repository
        )
    _assert_refusal_is_safe(refused.value)


def test_approval_with_mismatched_review_fingerprint_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    decision, repository = _bound_approval(
        plan, evaluation, review_fingerprint="sha256:not-the-review"
    )

    with pytest.raises(PermissionError, match="does not bind the reviewed plan") as refused:
        create_apply_admission(
            plan, evaluation, decision, report=report, audit_repository=repository
        )
    _assert_refusal_is_safe(refused.value)


def test_audited_approval_of_the_shown_review_receives_time_bounded_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    now = datetime(2026, 8, 30, tzinfo=UTC)
    review = build_approval_review(plan, evaluation, ttl=timedelta(hours=24))
    review_audit = review_event(review, evaluation, "evaluation-event-1")
    events: list[AuditEvent] = [review_audit]
    decision = record_human_decision(
        {
            "chosen_options": ["Approve"],
            "params_input": {"approval_note": "Reviewed target set."},
            "responded_by_user": {"id": "approver-1"},
            "timedout": False,
            "responded_at": "2026-08-29T12:00:00Z",
        },
        approver_ids={"approver-1"},
        quality_run_id=plan.quality_run_id,
        predecessor=review_audit,
        persist=events.append,
        binding=DecisionBinding(
            plan_id=plan.plan_id,
            plan_fingerprint=plan.fingerprint,
            review_fingerprint=review.fingerprint,
            evaluation_id=evaluation.evaluation_id,
            evaluation_fingerprint=evaluation.fingerprint,
        ),
    )

    admission = create_apply_admission(
        plan,
        evaluation,
        decision,
        now=now,
        ttl=timedelta(hours=24),
        report=report,
        audit_repository=InMemoryAuditRepository(events),
    )

    assert admission.plan_id == plan.plan_id
    assert admission.plan_fingerprint == plan.fingerprint
    assert admission.policy_fingerprint == plan.policy_fingerprint
    assert admission.decision_event_id == decision.audit_event_id
    assert admission.expires_at == decision.decided_at + timedelta(hours=24)
    assert admission.fingerprint
    assert decision.review_fingerprint == review.fingerprint
    assert decision.fingerprint != review.fingerprint
    assert events[-1].decision_fingerprint == decision.fingerprint
    assert events[-1].review_fingerprint == review.fingerprint
    assert events[-1].evaluation_id == evaluation.evaluation_id

    with pytest.raises(PermissionError, match="expired"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            clock=lambda: admission.expires_at + timedelta(seconds=1),
        )

    # Mutation without an admission is not a runtime refusal any more: the
    # admission is a required argument, so the call cannot be written.
    with pytest.raises(TypeError, match="apply_admission"):
        apply_plan(plan, evaluation, report=report)  # type: ignore[call-arg]


def test_approval_with_rewritten_decided_at_cannot_extend_admission_ttl() -> None:
    plan, evaluation, report = _evaluated_plan()
    decided_at = datetime(2026, 8, 29, 12, tzinfo=UTC)
    decision, repository = _bound_approval(plan, evaluation, decided_at=decided_at)
    stretched = decision.model_copy(update={"decided_at": datetime(2026, 8, 30, 12, tzinfo=UTC)})

    with pytest.raises(PermissionError, match="fingerprint does not match") as refused:
        create_apply_admission(
            plan,
            evaluation,
            stretched,
            report=report,
            now=datetime(2026, 8, 30, tzinfo=UTC),
            ttl=timedelta(hours=24),
            audit_repository=repository,
        )
    _assert_refusal_is_safe(refused.value)


def test_apply_admission_ttl_starts_from_the_human_decision() -> None:
    plan, evaluation, report = _evaluated_plan()
    decided_at = datetime(2026, 8, 29, 12, tzinfo=UTC)
    issued_at = datetime(2026, 8, 30, tzinfo=UTC)
    decision, repository = _bound_approval(plan, evaluation, decided_at=decided_at)

    admission = create_apply_admission(
        plan,
        evaluation,
        decision,
        report=report,
        now=issued_at,
        ttl=timedelta(hours=24),
        audit_repository=repository,
    )

    assert admission.issued_at == issued_at
    assert admission.expires_at == decided_at + timedelta(hours=24)
    with pytest.raises(PermissionError, match="expired"):
        create_apply_admission(
            plan,
            evaluation,
            decision,
            report=report,
            now=decided_at + timedelta(hours=24, seconds=1),
            ttl=timedelta(hours=24),
            audit_repository=repository,
        )


def test_future_human_decision_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    ttl = timedelta(hours=24)
    issued_at = datetime(2026, 9, 1, tzinfo=UTC)
    future, future_repo = _bound_approval(
        plan, evaluation, decided_at=datetime(2026, 9, 2, tzinfo=UTC)
    )

    with pytest.raises(PermissionError, match="after admission time") as refused:
        create_apply_admission(
            plan,
            evaluation,
            future,
            report=report,
            now=issued_at,
            ttl=ttl,
            audit_repository=future_repo,
        )
    _assert_refusal_is_safe(refused.value)

    on_time, on_time_repo = _bound_approval(plan, evaluation, decided_at=issued_at)
    admission = create_apply_admission(
        plan,
        evaluation,
        on_time,
        report=report,
        now=issued_at,
        ttl=ttl,
        audit_repository=on_time_repo,
    )
    assert admission.expires_at == issued_at + ttl

    stale, stale_repo = _bound_approval(plan, evaluation, decided_at=issued_at - timedelta(days=30))
    with pytest.raises(PermissionError, match="expired") as stale_refused:
        create_apply_admission(
            plan,
            evaluation,
            stale,
            report=report,
            now=issued_at,
            ttl=ttl,
            audit_repository=stale_repo,
        )
    _assert_refusal_is_safe(stale_refused.value)


def test_thirty_day_old_human_decision_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    decided_at = datetime(2026, 8, 1, tzinfo=UTC)
    decision, repository = _bound_approval(plan, evaluation, decided_at=decided_at)

    with pytest.raises(PermissionError, match="expired") as refused:
        create_apply_admission(
            plan,
            evaluation,
            decision,
            report=report,
            now=decided_at + timedelta(days=30),
            ttl=timedelta(hours=24),
            audit_repository=repository,
        )
    _assert_refusal_is_safe(refused.value)


def test_policy_drift_blocks_mutation_before_a_database_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plan, evaluation, report = _evaluated_plan()
    decision, repository = _bound_approval(plan, evaluation)
    admission = create_apply_admission(
        plan, evaluation, decision, report=report, audit_repository=repository
    )
    check_id = "fact_orders.total_amount.completeness"
    spec = CHECK_SPECS[check_id]
    monkeypatch.setitem(CHECK_SPECS, check_id, spec.model_copy(update={"description": "drift"}))

    with pytest.raises(PermissionError, match="policy snapshot drifted"):
        apply_plan(plan, evaluation, apply_admission=admission, report=report)


def test_audited_reject_rewritten_to_approve_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    rejected, repository = _bound_approval(plan, evaluation, outcome="Reject")
    rewritten = rejected.model_copy(
        update={
            "decision": "Approve",
            "note": rejected.note or "Reviewed target set.",
        }
    )
    assert rewritten.review_fingerprint == rejected.review_fingerprint

    with pytest.raises(PermissionError):
        create_apply_admission(
            plan, evaluation, rewritten, report=report, audit_repository=repository
        )

    approved, approved_repository = _bound_approval(plan, evaluation)
    admission = create_apply_admission(
        plan, evaluation, approved, report=report, audit_repository=approved_repository
    )
    assert admission.decision_id == approved.decision_id
    assert admission.decision_event_id == approved.audit_event_id


def test_rewritten_actor_or_note_after_audit_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    events = []
    review = build_approval_review(plan, evaluation)
    approved = record_human_decision(
        {
            "chosen_options": ["Approve"],
            "params_input": {"approval_note": "Reviewed target set."},
            "responded_by_user": {"id": "approver-1"},
            "timedout": False,
        },
        approver_ids={"approver-1"},
        quality_run_id=report.run_id,
        predecessor=quality_report_event(report),
        persist=events.append,
        binding=DecisionBinding(
            plan_id=plan.plan_id,
            plan_fingerprint=plan.fingerprint,
            review_fingerprint=review.fingerprint,
        ),
    )

    for rewritten in (
        approved.model_copy(update={"actor": "forged-approver"}),
        approved.model_copy(update={"note": "forged approval note"}),
    ):
        assert rewritten.fingerprint == approved.fingerprint
        with pytest.raises(PermissionError):
            create_apply_admission(
                plan,
                evaluation,
                rewritten,
                report=report,
                audit_repository=InMemoryAuditRepository(events),
            )


def test_forged_decision_fingerprint_cannot_create_apply_admission() -> None:
    plan, evaluation, report = _evaluated_plan()
    decision, repository = _bound_approval(plan, evaluation)
    forged = decision.model_copy(update={"fingerprint": "sha256:forged-decision"})

    with pytest.raises(PermissionError, match="fingerprint") as refused:
        create_apply_admission(plan, evaluation, forged, report=report, audit_repository=repository)
    _assert_refusal_is_safe(refused.value)


def _plan_with_duplicated_executable_item(
    plan: RemediationPlan,
) -> RemediationPlan:
    executable = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]
    duplicated = plan.model_copy(update={"items": [*executable, executable[0]]})
    policy_fingerprint = current_policy_fingerprint(duplicated)
    return duplicated.model_copy(
        update={
            "policy_fingerprint": policy_fingerprint,
            "fingerprint": plan_payload_fingerprint(
                plan_id=plan.plan_id,
                quality_run_id=plan.quality_run_id,
                candidate_fingerprint=plan.candidate_fingerprint,
                policy_fingerprint=policy_fingerprint,
                warehouse_environment_id=plan.warehouse_environment_id,
                items=duplicated.items,
            ),
        }
    )


def test_admission_refuses_duplicate_executable_items() -> None:
    plan, _, report = _evaluated_plan()
    duplicated = _plan_with_duplicated_executable_item(plan)
    evaluation = evaluate_plan(duplicated)
    assert not duplicated.blocked
    assert evaluation.passed
    decision, repository = _bound_approval(duplicated, evaluation)

    with pytest.raises(
        PermissionError, match="duplicate executable action and quality evidence"
    ) as refused:
        create_apply_admission(
            duplicated, evaluation, decision, report=report, audit_repository=repository
        )
    _assert_refusal_is_safe(refused.value)


def test_conflict_guard_refuses_duplicate_executable_items() -> None:
    plan, _, _ = _evaluated_plan()
    executable = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]

    with pytest.raises(PermissionError, match="duplicate executable items"):
        _refuse_conflicting_plan_items(
            plan.model_copy(update={"items": [*executable, executable[0]]})
        )


def test_conflict_guard_refuses_items_sharing_quality_evidence() -> None:
    plan, _, _ = _evaluated_plan()
    executable = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]
    twin = executable[0].model_copy(update={"action_id": "no_op_alert"})

    with pytest.raises(PermissionError, match="share quality evidence"):
        _refuse_conflicting_plan_items(plan.model_copy(update={"items": [*executable, twin]}))


def _rehashed_plan_with_items(
    plan: RemediationPlan, items: list[ExecutablePlanItem]
) -> RemediationPlan:
    updated = plan.model_copy(
        update={"items": tuple(items), "blocked": False, "blocked_reasons": []}
    )
    policy_fingerprint = current_policy_fingerprint(updated)
    return updated.model_copy(
        update={
            "policy_fingerprint": policy_fingerprint,
            "fingerprint": plan_payload_fingerprint(
                plan_id=updated.plan_id,
                quality_run_id=updated.quality_run_id,
                candidate_fingerprint=updated.candidate_fingerprint,
                policy_fingerprint=policy_fingerprint,
                warehouse_environment_id=updated.warehouse_environment_id,
                items=updated.items,
            ),
        }
    )


def test_compiler_blocks_repeated_and_shared_quality_evidence_before_admission() -> None:
    """Overlapping items citing one failed check are blocked during compilation."""
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped = report.model_copy(update={"checks": [failed]})
    scoped = scoped.model_copy(update={"fingerprint": report_payload_fingerprint(scoped)})
    evidence = QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
    plan = compile_remediation_plan(
        scoped,
        Proposal(
            summary="Quarantine the null amounts twice.",
            root_cause_hypothesis="A required amount was omitted.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence],
                    rationale="Copy the null amounts once.",
                ),
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence, evidence],
                    rationale="Copy the same null amounts under a second item.",
                ),
            ],
            confidence=0.9,
        ),
        target_sets=_TargetSets(),
    )
    assert plan.blocked is True
    assert plan.blocked_reasons == [
        "overlapping candidate actions share quality evidence",
        "overlapping candidate actions share quality evidence",
    ]
    evaluation = evaluate_plan(plan)
    assert evaluation.passed is False
    decision, repository = _bound_approval(plan, evaluation)

    with pytest.raises(PermissionError, match="blocked") as refused:
        create_apply_admission(
            plan, evaluation, decision, report=scoped, audit_repository=repository
        )
    _assert_refusal_is_safe(refused.value)


def test_shared_quality_evidence_is_refused_before_apply_admission() -> None:
    """Defense in depth: a rehashed tampered plan carrying shared evidence is still refused."""
    plan, _, scoped = _evaluated_plan()
    original = plan.items[0]
    assert isinstance(original, ExecutablePlanItem)
    evidence = original.evidence[0]
    overlapping = original.model_copy(
        update={"item_id": "candidate-1", "evidence": (evidence, evidence)}
    )
    tampered = _rehashed_plan_with_items(plan, [original, overlapping])
    evaluation = evaluate_plan(tampered)
    assert not tampered.blocked
    assert evaluation.passed
    decision, repository = _bound_approval(tampered, evaluation)

    with pytest.raises(
        PermissionError, match="overlapping executable items share quality evidence"
    ) as refused:
        create_apply_admission(
            tampered, evaluation, decision, report=scoped, audit_repository=repository
        )
    _assert_refusal_is_safe(refused.value)
    assert "duplicate executable" not in str(refused.value)


def test_single_item_repeated_quality_evidence_is_refused_before_apply_admission() -> None:
    """Defense in depth: one tampered item repeating evidence is refused at admission and guard."""
    plan, _, scoped = _evaluated_plan()
    original = plan.items[0]
    assert isinstance(original, ExecutablePlanItem)
    evidence = original.evidence[0]
    repeated = original.model_copy(update={"evidence": (evidence, evidence)})
    tampered = _rehashed_plan_with_items(plan, [repeated])

    with pytest.raises(PermissionError, match="executable item repeats quality evidence"):
        _refuse_conflicting_plan_items(tampered)

    evaluation = evaluate_plan(tampered)
    assert evaluation.passed
    decision, repository = _bound_approval(tampered, evaluation)

    with pytest.raises(
        PermissionError, match="executable item repeats quality evidence"
    ) as refused:
        create_apply_admission(
            tampered, evaluation, decision, report=scoped, audit_repository=repository
        )
    _assert_refusal_is_safe(refused.value)
    assert "overlapping executable items" not in str(refused.value)


def test_cross_table_source_mutation_on_referenced_table_is_refused_before_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A source-mutating action on a parent table conflicts with orphan checks referencing it."""
    sex_check_id = "dim_patient.sex.completeness"
    orphans_check_id = "fact_visits.patient_sk.referential_integrity"
    monkeypatch.setitem(
        TABLE_CONTRACTS,
        "dim_patient",
        TABLE_CONTRACTS["dim_patient"].model_copy(update={"allow_null_fill": True}),
    )
    sex_spec = CHECK_SPECS[sex_check_id]
    monkeypatch.setitem(
        CHECK_SPECS,
        sex_check_id,
        sex_spec.model_copy(
            update={
                "policies": [
                    *sex_spec.policies,
                    CheckPolicy(action_id="null_fill", parameters={"fill_value": "U"}),
                ]
            }
        ),
    )

    for actions in (
        (("null_fill", sex_check_id), ("quarantine_orphans", orphans_check_id)),
        (("quarantine_orphans", orphans_check_id), ("null_fill", sex_check_id)),
    ):
        plan, evaluation, report = _evaluated_plan(actions)
        assert not plan.blocked
        assert evaluation.passed
        with pytest.raises(
            PermissionError,
            match="Refusing admission: conflicting source mutation on a referenced table",
        ):
            _refuse_conflicting_plan_items(plan)

        decision, repository = _bound_approval(plan, evaluation)
        with pytest.raises(
            PermissionError,
            match="Refusing admission: conflicting source mutation on a referenced table",
        ) as refused:
            create_apply_admission(
                plan, evaluation, decision, report=report, audit_repository=repository
            )
        _assert_refusal_is_safe(refused.value)


@pytest.mark.parametrize(
    "actions",
    [
        (
            ("quarantine_nulls", "fact_orders.total_amount.completeness"),
            ("quarantine_invalids", "dim_customer.email.validity"),
        ),
        (
            ("quarantine_invalids", "dim_customer.email.validity"),
            ("schema_drift_ticket", "dim_customer.schema_drift"),
        ),
        (
            ("quarantine_nulls", "dim_patient.sex.completeness"),
            ("quarantine_orphans", "fact_visits.patient_sk.referential_integrity"),
        ),
    ],
)
def test_non_overlapping_multi_table_and_non_mutating_plans_are_admitted(
    actions: tuple[tuple[str, str], ...],
) -> None:
    plan, evaluation, report = _evaluated_plan(actions)
    assert not plan.blocked
    assert evaluation.passed
    decision, repository = _bound_approval(plan, evaluation)
    admission = create_apply_admission(
        plan, evaluation, decision, report=report, audit_repository=repository
    )
    assert admission.plan_id == plan.plan_id
    assert admission.plan_fingerprint == plan.fingerprint


class _LifecycleConnection:
    """Recording fake connection for admitted_transaction tests (no warehouse DML)."""

    def __init__(self, engine: "_LifecycleEngine") -> None:
        self._engine = engine
        self.calls: list[tuple[str, dict[str, object] | None]] = []
        self.statements: list[str] = []

    def execute(self, statement: object, params: dict[str, object] | None = None) -> object:
        sql = str(statement)
        self.calls.append((sql, params))
        self.statements.append(sql)
        self._engine.trace.append(f"sql:{sql}")
        if "admission_consumed" in sql:
            consumed = self._engine.consumed

            class _ConsumedResult:
                def scalar(self) -> bool:
                    return consumed

            return _ConsumedResult()
        if "committed_apply_result" in sql:
            if self._engine.lookup_error is not None:
                raise self._engine.lookup_error
            row = self._engine.committed_row

            class _CommittedResult:
                def first(self) -> tuple[object, ...] | None:
                    return row

            return _CommittedResult()
        return type("Result", (), {"scalar": lambda self: None, "first": lambda self: None})()


class _LifecycleTransaction:
    def __init__(
        self,
        engine: "_LifecycleEngine",
        *,
        commit_error: Exception | None = None,
    ) -> None:
        self._engine = engine
        self._commit_error = commit_error
        self.connection = _LifecycleConnection(engine)
        self.committed = False
        self.rolled_back = False

    def __enter__(self) -> _LifecycleConnection:
        self._engine.trace.append("tx:begin")
        return self.connection

    def __exit__(self, exc_type: type[BaseException] | None, *_: object) -> None:
        if exc_type is None:
            if self._commit_error is not None:
                self.rolled_back = True
                self._engine.trace.append("tx:commit_error")
                raise self._commit_error
            self.committed = True
            self._engine.trace.append("tx:commit")
        else:
            self.rolled_back = True
            self._engine.trace.append("tx:rollback")


class _LifecycleEngine:
    def __init__(self) -> None:
        self.consumed = False
        self.committed_row: tuple[object, object, object, object, object] | None = None
        self.lookup_error: Exception | None = None
        self.next_commit_error: Exception | None = None
        self.transactions: list[_LifecycleTransaction] = []
        self.trace: list[str] = []

    def begin(self) -> _LifecycleTransaction:
        commit_error = self.next_commit_error
        self.next_commit_error = None
        tx = _LifecycleTransaction(self, commit_error=commit_error)
        self.transactions.append(tx)
        return tx


def _issued_admission(
    now: datetime, *, ttl: timedelta = timedelta(hours=1)
) -> tuple[RemediationPlan, ApplyAdmission]:
    plan, evaluation, report = _evaluated_plan()
    decision, repository = _bound_approval(plan, evaluation, decided_at=now, ttl=ttl)
    admission = create_apply_admission(
        plan,
        evaluation,
        decision,
        report=report,
        now=now,
        ttl=ttl,
        audit_repository=repository,
    )
    return plan, admission


def _serialization_commit_error() -> OperationalError:
    orig = type("SerializationFailure", (Exception,), {"sqlstate": "40001"})(
        "could not serialize access"
    )
    return OperationalError("COMMIT", {}, orig)


def test_admitted_transaction_sets_serializable_once_arms_authorizes_checks_consume_and_commits() -> (
    None
):
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    _plan, admission = _issued_admission(now, ttl=timedelta(seconds=60))
    engine = _LifecycleEngine()
    clock_reads: list[int] = []
    recovered: list[CommittedApplyRecord] = []
    failures: list[str] = []
    sentinel = object()

    def clock() -> datetime:
        clock_reads.append(len(clock_reads) + 1)
        return now

    def authorize() -> None:
        engine.trace.append("authorize")

    def run(connection: object, arm_deadline: object) -> object:
        assert connection is engine.transactions[0].connection
        assert engine.transactions[0].committed is False
        engine.trace.append("run:start")
        arm_deadline()  # type: ignore[operator]
        engine.trace.append("run:end")
        return sentinel

    outcome = admitted_transaction(
        engine,  # type: ignore[arg-type]
        admission,
        authorize=authorize,
        run=run,
        recover=lambda record: (recovered.append(record), object())[1],
        on_failure=lambda: failures.append("failed"),
        clock=clock,
    )

    assert outcome is sentinel
    assert len(engine.transactions) == 1
    tx = engine.transactions[0]
    assert tx.committed is True
    assert tx.rolled_back is False
    assert tx.connection.statements == [
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET LOCAL statement_timeout = 60000",
        "SET LOCAL lock_timeout = 60000",
        "SELECT dq.admission_consumed(:admission_id)",
        "SET LOCAL statement_timeout = 60000",
        "SET LOCAL lock_timeout = 60000",
    ]
    assert tx.connection.statements.count("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE") == 1
    assert tx.connection.calls[3][1] == {"admission_id": admission.admission_id}
    assert engine.trace == [
        "tx:begin",
        "sql:SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "sql:SET LOCAL statement_timeout = 60000",
        "sql:SET LOCAL lock_timeout = 60000",
        "authorize",
        "sql:SELECT dq.admission_consumed(:admission_id)",
        "run:start",
        "sql:SET LOCAL statement_timeout = 60000",
        "sql:SET LOCAL lock_timeout = 60000",
        "run:end",
        "tx:commit",
    ]
    assert len(clock_reads) == 5
    assert recovered == []
    assert failures == []


def test_admitted_transaction_rechecks_clock_after_setting_lock_timeout() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    _plan, admission = _issued_admission(now, ttl=timedelta(seconds=60))
    expired_at = admission.expires_at + timedelta(seconds=1)
    engine = _LifecycleEngine()
    authorize_calls = 0
    body_calls = 0
    failures = 0

    def clock() -> datetime:
        if engine.transactions and any(
            "lock_timeout" in sql for sql in engine.transactions[0].connection.statements
        ):
            return expired_at
        return now

    def authorize() -> None:
        nonlocal authorize_calls
        authorize_calls += 1

    def run(_connection: object, _arm_deadline: object) -> str:
        nonlocal body_calls
        body_calls += 1
        return "fresh"

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    with pytest.raises(AdmissionExpiredError, match="apply admission has expired") as raised:
        admitted_transaction(
            engine,  # type: ignore[arg-type]
            admission,
            authorize=authorize,
            run=run,
            recover=lambda _record: "recovered",
            on_failure=on_failure,
            clock=clock,
        )

    assert raised.value.__cause__ is None
    assert authorize_calls == 0
    assert body_calls == 0
    assert failures == 0
    assert len(engine.transactions) == 2
    first_tx, lookup_tx = engine.transactions
    assert first_tx.rolled_back is True
    assert first_tx.committed is False
    assert first_tx.connection.statements == [
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET LOCAL statement_timeout = 60000",
        "SET LOCAL lock_timeout = 60000",
    ]
    assert lookup_tx.connection.statements[0] == "SET TRANSACTION READ ONLY"
    assert "committed_apply_result" in lookup_tx.connection.statements[1]


def test_admitted_transaction_consumed_precheck_runs_no_body_and_recovers() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    engine.consumed = True
    engine.committed_row = (
        "run-original",
        plan.plan_id,
        5,
        3,
        json.dumps({"kind": "apply_succeeded", "event_id": "evt-1"}),
    )
    body_calls = 0
    failures = 0
    seen_records: list[CommittedApplyRecord] = []

    def run(_connection: object, _arm_deadline: object) -> str:
        nonlocal body_calls
        body_calls += 1
        return "fresh"

    def recover(record: CommittedApplyRecord) -> str:
        seen_records.append(record)
        return "recovered"

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    outcome = admitted_transaction(
        engine,  # type: ignore[arg-type]
        admission,
        authorize=lambda: None,
        run=run,
        recover=recover,
        on_failure=on_failure,
        clock=lambda: now,
    )

    assert outcome == "recovered"
    assert body_calls == 0
    assert failures == 0
    assert len(engine.transactions) == 2
    assert engine.transactions[0].rolled_back is True
    assert engine.transactions[1].connection.statements[0] == "SET TRANSACTION READ ONLY"
    assert engine.transactions[1].connection.calls[1][1] == {"admission_id": admission.admission_id}
    assert seen_records == [
        CommittedApplyRecord(
            run_id="run-original",
            plan_id=plan.plan_id,
            target_count=5,
            rowcount=3,
            event_body={"kind": "apply_succeeded", "event_id": "evt-1"},
        )
    ]


def test_admitted_transaction_body_consumed_error_recovers_in_fresh_read_only_transaction() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    engine.committed_row = ("run-winner", plan.plan_id, 5, 5, {"kind": "apply_succeeded"})
    seen_records: list[CommittedApplyRecord] = []
    failures = 0

    def run(_connection: object, _arm_deadline: object) -> str:
        raise AdmissionConsumedError("Refusing apply: apply admission has already been consumed")

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    outcome = admitted_transaction(
        engine,  # type: ignore[arg-type]
        admission,
        authorize=lambda: None,
        run=run,
        recover=lambda record: (seen_records.append(record), "recovered")[1],
        on_failure=on_failure,
        clock=lambda: now,
    )

    assert outcome == "recovered"
    assert failures == 0
    assert len(engine.transactions) == 2
    assert engine.transactions[0].rolled_back is True
    assert engine.transactions[1].committed is True
    assert engine.transactions[1].connection.statements[0] == "SET TRANSACTION READ ONLY"
    assert seen_records == [
        CommittedApplyRecord(
            run_id="run-winner",
            plan_id=plan.plan_id,
            target_count=5,
            rowcount=5,
            event_body={"kind": "apply_succeeded"},
        )
    ]


def test_admitted_transaction_entry_expiry_recovers_read_only_without_opening_write_txn() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    engine.committed_row = ("run-orig", plan.plan_id, 5, 5, {"kind": "apply_succeeded"})
    authorize_calls = 0
    body_calls = 0
    failures = 0
    seen_records: list[CommittedApplyRecord] = []

    def authorize() -> None:
        nonlocal authorize_calls
        authorize_calls += 1

    def run(_connection: object, _arm_deadline: object) -> str:
        nonlocal body_calls
        body_calls += 1
        return "fresh"

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    outcome = admitted_transaction(
        engine,  # type: ignore[arg-type]
        admission,
        authorize=authorize,
        run=run,
        recover=lambda record: (seen_records.append(record), "recovered")[1],
        on_failure=on_failure,
        clock=lambda: admission.expires_at + timedelta(seconds=1),
    )

    assert outcome == "recovered"
    assert authorize_calls == 0
    assert body_calls == 0
    assert failures == 0
    assert len(engine.transactions) == 1
    assert engine.transactions[0].connection.statements[0] == "SET TRANSACTION READ ONLY"
    assert not any(
        "SERIALIZABLE" in sql or "admission_consumed" in sql
        for sql in engine.transactions[0].connection.statements
    )
    assert len(seen_records) == 1
    assert seen_records[0].run_id == "run-orig"


def test_admitted_transaction_entry_expiry_without_row_raises_expired_error() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    _plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    body_calls = 0
    failures = 0

    def run(_connection: object, _arm_deadline: object) -> str:
        nonlocal body_calls
        body_calls += 1
        return "fresh"

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    with pytest.raises(AdmissionExpiredError, match="apply admission has expired"):
        admitted_transaction(
            engine,  # type: ignore[arg-type]
            admission,
            authorize=lambda: None,
            run=run,
            recover=lambda _record: "recovered",
            on_failure=on_failure,
            clock=lambda: admission.expires_at + timedelta(seconds=1),
        )

    assert body_calls == 0
    assert failures == 0
    assert len(engine.transactions) == 1
    assert engine.transactions[0].connection.statements[0] == "SET TRANSACTION READ ONLY"


def test_admitted_transaction_entry_expiry_swallows_lookup_error_and_logs_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    _plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    engine.lookup_error = RuntimeError("warehouse unreachable")
    body_calls = 0
    failures = 0

    def run(_connection: object, _arm_deadline: object) -> str:
        nonlocal body_calls
        body_calls += 1
        return "fresh"

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    with (
        caplog.at_level(logging.WARNING, logger="airflow_dq_agent.planning.admission"),
        pytest.raises(AdmissionExpiredError, match="apply admission has expired"),
    ):
        admitted_transaction(
            engine,  # type: ignore[arg-type]
            admission,
            authorize=lambda: None,
            run=run,
            recover=lambda _record: "recovered",
            on_failure=on_failure,
            clock=lambda: admission.expires_at + timedelta(seconds=1),
        )

    assert "expired-admission recovery lookup failed" in caplog.text
    assert body_calls == 0
    assert failures == 0


def test_admitted_transaction_in_transaction_expiry_recovers_committed_record() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    engine.committed_row = ("run-orig", plan.plan_id, 5, 5, {"kind": "apply_succeeded"})
    expired_at = admission.expires_at + timedelta(seconds=1)
    reads = {"n": 0}
    body_calls = 0
    failures = 0

    def clock() -> datetime:
        reads["n"] += 1
        return now if reads["n"] == 1 else expired_at

    def run(_connection: object, _arm_deadline: object) -> str:
        nonlocal body_calls
        body_calls += 1
        return "fresh"

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    outcome = admitted_transaction(
        engine,  # type: ignore[arg-type]
        admission,
        authorize=lambda: None,
        run=run,
        recover=lambda record: f"recovered:{record.run_id}",
        on_failure=on_failure,
        clock=clock,
    )

    assert outcome == "recovered:run-orig"
    assert body_calls == 0
    assert failures == 0
    assert len(engine.transactions) == 2
    assert engine.transactions[0].rolled_back is True
    assert engine.transactions[1].connection.statements[0] == "SET TRANSACTION READ ONLY"


def test_admitted_transaction_commit_serialization_failure_recovers_or_reports_unknown() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    plan, admission = _issued_admission(now)

    # With committed row: recovers cleanly.
    engine_with_row = _LifecycleEngine()
    engine_with_row.next_commit_error = _serialization_commit_error()
    engine_with_row.committed_row = ("run-winner", plan.plan_id, 5, 5, {"kind": "apply_succeeded"})
    failures = 0

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    recovered = admitted_transaction(
        engine_with_row,  # type: ignore[arg-type]
        admission,
        authorize=lambda: None,
        run=lambda _conn, _arm: "fresh",
        recover=lambda record: f"recovered:{record.run_id}",
        on_failure=on_failure,
        clock=lambda: now,
    )
    assert recovered == "recovered:run-winner"
    assert failures == 0
    assert len(engine_with_row.transactions) == 2
    assert engine_with_row.transactions[1].connection.statements[0] == "SET TRANSACTION READ ONLY"

    # Without committed row: refuses with chained PermissionError and no on_failure.
    engine_empty = _LifecycleEngine()
    commit_err = _serialization_commit_error()
    engine_empty.next_commit_error = commit_err

    with pytest.raises(
        PermissionError,
        match="could not commit under concurrent access and its committed result could not be recovered",
    ) as raised:
        admitted_transaction(
            engine_empty,  # type: ignore[arg-type]
            admission,
            authorize=lambda: None,
            run=lambda _conn, _arm: "fresh",
            recover=lambda _record: "recovered",
            on_failure=on_failure,
            clock=lambda: now,
        )

    assert raised.value.__cause__ is commit_err
    assert failures == 0


@pytest.mark.parametrize("source", ["precheck", "body"])
def test_admitted_transaction_consumed_without_row_raises_chained_permission_error(
    source: str,
) -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    _plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    if source == "precheck":
        engine.consumed = True
    failures = 0

    def run(_connection: object, _arm_deadline: object) -> str:
        if source == "body":
            raise AdmissionConsumedError("already consumed")
        raise AssertionError("body must not run after consumed precheck")

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    with pytest.raises(
        PermissionError,
        match="already been consumed and its committed result could not be recovered",
    ) as raised:
        admitted_transaction(
            engine,  # type: ignore[arg-type]
            admission,
            authorize=lambda: None,
            run=run,
            recover=lambda _record: "recovered",
            on_failure=on_failure,
            clock=lambda: now,
        )

    assert isinstance(raised.value.__cause__, AdmissionConsumedError)
    assert failures == 0


@pytest.mark.parametrize(
    "trigger",
    ["consumed_precheck", "consumed_body", "serialization_commit", "in_transaction_expiry"],
)
def test_admitted_transaction_propagates_lookup_error_for_in_transaction_triggers(
    trigger: str,
) -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    _plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    lookup_boom = RuntimeError("recovery read failed")
    engine.lookup_error = lookup_boom

    def _fixed_clock() -> datetime:
        return now

    clock: Callable[[], datetime] = _fixed_clock
    failures = 0

    if trigger == "consumed_precheck":
        engine.consumed = True
    elif trigger == "serialization_commit":
        engine.next_commit_error = _serialization_commit_error()
    elif trigger == "in_transaction_expiry":
        expired_at = admission.expires_at + timedelta(seconds=1)
        reads = {"n": 0}

        def _expire_in_txn() -> datetime:
            reads["n"] += 1
            return now if reads["n"] == 1 else expired_at

        clock = _expire_in_txn

    def run(_connection: object, _arm_deadline: object) -> str:
        if trigger == "consumed_body":
            raise AdmissionConsumedError("already consumed")
        return "fresh"

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    with pytest.raises(RuntimeError, match="recovery read failed") as raised:
        admitted_transaction(
            engine,  # type: ignore[arg-type]
            admission,
            authorize=lambda: None,
            run=run,
            recover=lambda _record: "recovered",
            on_failure=on_failure,
            clock=clock,
        )

    assert raised.value is lookup_boom
    assert failures == 0


@pytest.mark.parametrize(
    ("where", "exc"),
    [
        ("authorize", PermissionError("Refusing apply: mismatched human decision")),
        ("run", RuntimeError("mutation failed")),
        ("run", PermissionError("Refusing apply: apply admission has expired")),
    ],
)
def test_admitted_transaction_calls_on_failure_only_for_non_trigger_errors(
    where: str,
    exc: Exception,
) -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    _plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    engine.lookup_error = AssertionError("recovery lookup must not run for non-triggers")
    body_calls = 0
    failures = 0

    def authorize() -> None:
        if where == "authorize":
            raise exc

    def run(_connection: object, _arm_deadline: object) -> str:
        nonlocal body_calls
        body_calls += 1
        if where == "run":
            raise exc
        return "fresh"

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    with pytest.raises(type(exc)) as raised:
        admitted_transaction(
            engine,  # type: ignore[arg-type]
            admission,
            authorize=authorize,
            run=run,
            recover=lambda _record: "recovered",
            on_failure=on_failure,
            clock=lambda: now,
        )

    assert raised.value is exc
    assert failures == 1
    assert len(engine.transactions) == 1
    assert engine.transactions[0].rolled_back is True
    if where == "authorize":
        assert body_calls == 0


def test_admission_module_does_not_import_apply() -> None:
    tree = ast.parse(inspect.getsource(admission_module))
    imported = {
        alias.name if isinstance(node, ast.Import) else (node.module or "")
        for node in ast.walk(tree)
        if isinstance(node, ast.Import | ast.ImportFrom)
        for alias in (node.names if isinstance(node, ast.Import) else [None])
    }
    apply_imports = {name for name in imported if name.startswith("airflow_dq_agent.apply")}
    assert apply_imports == set()


def test_admitted_transaction_requires_clock_and_rejects_static_now_parameter() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    _plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()

    assert "now" not in inspect.signature(admitted_transaction).parameters
    with pytest.raises(TypeError, match="now"):
        admitted_transaction(
            engine,  # type: ignore[arg-type]
            admission,
            authorize=lambda: None,
            run=lambda _conn, _arm: "fresh",
            recover=lambda _record: "recovered",
            on_failure=lambda: None,
            now=now,  # type: ignore[call-arg]
        )
    assert engine.transactions == []


def test_admitted_transaction_entry_expiry_propagates_recover_refusal_on_tampered_record() -> None:
    now = datetime(2026, 8, 30, 12, 0, tzinfo=UTC)
    plan, admission = _issued_admission(now)
    engine = _LifecycleEngine()
    engine.committed_row = ("run-orig", plan.plan_id, 5, 5, {"kind": "apply_succeeded"})
    body_calls = 0
    failures = 0
    tamper_err = PermissionError(
        "Refusing apply recovery: committed result does not bind the supplied payloads"
    )

    def run(_connection: object, _arm_deadline: object) -> str:
        nonlocal body_calls
        body_calls += 1
        return "fresh"

    def recover(_record: CommittedApplyRecord) -> str:
        raise tamper_err

    def on_failure() -> None:
        nonlocal failures
        failures += 1

    with pytest.raises(PermissionError, match="does not bind the supplied payloads") as raised:
        admitted_transaction(
            engine,  # type: ignore[arg-type]
            admission,
            authorize=lambda: None,
            run=run,
            recover=recover,
            on_failure=on_failure,
            clock=lambda: admission.expires_at + timedelta(seconds=1),
        )

    assert raised.value is tamper_err
    assert not isinstance(raised.value, AdmissionExpiredError)
    assert body_calls == 0
    assert failures == 0
    assert len(engine.transactions) == 1
    assert engine.transactions[0].connection.statements[0] == "SET TRANSACTION READ ONLY"
