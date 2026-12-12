import json
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError
from tests.settings_isolation import isolated_settings

from airflow_dq_agent import hitl
from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.contracts import (
    ApprovalReview,
    AuditEvent,
    CandidateAction,
    DecisionBinding,
    EvalReport,
    HumanDecision,
    Proposal,
    QualityEvidence,
    RemediationPlan,
    TargetSet,
)
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.hitl import (
    audit_then_complete_approval,
    parse_approval_output,
    record_human_decision,
    validate_human_decision,
)
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.review import build_approval_review, render_approval_review_body
from airflow_dq_agent.traces import quality_report_event
from airflow_dq_agent.traces.lineage import human_decision_fingerprint


class _TargetSets:
    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, **_: object) -> TargetSet:
        return TargetSet(count=5, fingerprint="targets:orders-null-v1")


def _evaluated_plan() -> tuple[RemediationPlan, EvalReport]:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    plan = compile_remediation_plan(
        report.model_copy(update={"checks": [failed]}),
        Proposal(
            summary="Quarantine failed rows.",
            root_cause_hypothesis="A required value was omitted.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
                    ],
                    rationale="Preserve source rows for review.",
                )
            ],
            confidence=0.9,
        ),
        target_sets=_TargetSets(),
    )
    return plan, evaluate_plan(plan)


_APPROVER_IDS = {"approver-1"}


def _approval_output() -> dict[str, object]:
    return {
        "chosen_options": ["Approve"],
        "params_input": {"approval_note": "Reviewed exact target counts."},
        "responded_by_user": {"id": "approver-1"},
        "timedout": False,
    }


def _record_approval(events: list[AuditEvent]) -> HumanDecision:
    report = seeded_failure_report()
    return record_human_decision(
        _approval_output(),
        approver_ids=_APPROVER_IDS,
        quality_run_id=report.run_id,
        predecessor=quality_report_event(report),
        persist=events.append,
    )


def test_structured_approval_requires_allowlisted_actor_and_note() -> None:
    decision = parse_approval_output(
        {
            "chosen_options": ["Approve"],
            "params_input": {"approval_note": "Reviewed exact target counts."},
            "responded_by_user": {"id": "approver-1", "name": "Reviewer"},
            "responded_at": "2026-08-30T12:00:00Z",
            "timedout": False,
        },
        approver_ids={"approver-1"},
    )

    assert decision.decision == "Approve"
    assert decision.actor == "approver-1"
    assert decision.note == "Reviewed exact target counts."


def test_structured_reject_accepts_allowlisted_numeric_airflow_user_id() -> None:
    # Airflow 3.4.0 stores the FAB user id and the display name, not the username.
    decision = parse_approval_output(
        {
            "chosen_options": ["Reject"],
            "params_input": {"approval_note": "Do not copy."},
            "responded_by_user": {"id": "1", "name": "Airflow Admin"},
            "timedout": False,
        },
        approver_ids={"1"},
    )

    assert decision.decision == "Reject"
    assert decision.actor == "1"


@pytest.mark.parametrize("approver_ids", [{"Airflow Admin"}, {"airflow"}])
def test_structured_response_refuses_a_responder_matched_only_by_name(
    approver_ids: set[str],
) -> None:
    # Display names are editable and not unique, so only the user id may match.
    with pytest.raises(PermissionError, match="Refusing Human Decision: actor is not allow-listed"):
        parse_approval_output(
            {
                "chosen_options": ["Approve"],
                "params_input": {"approval_note": "Looks right."},
                "responded_by_user": {"id": "2", "name": "Airflow Admin"},
                "timedout": False,
            },
            approver_ids=approver_ids,
        )


@pytest.mark.parametrize(
    "responded_by_user",
    [None, {}, {"name": "Airflow Admin"}, {"id": None}],
    ids=["none", "empty-dict", "name-only", "id-none"],
)
def test_structured_response_refuses_missing_actor_id(responded_by_user: object) -> None:
    with pytest.raises(PermissionError, match="Refusing Human Decision: actor is not allow-listed"):
        parse_approval_output(
            {
                "chosen_options": ["Approve"],
                "params_input": {"approval_note": "Looks right."},
                "responded_by_user": responded_by_user,
                "timedout": False,
            },
            approver_ids=_APPROVER_IDS,
        )


@pytest.mark.parametrize(
    "params_input",
    [
        None,
        {},
        {"approval_note": ""},
        {"approval_note": "   "},
        {"approval_note": {"value": "   "}},
    ],
    ids=["none", "missing-key", "empty", "whitespace", "nested-whitespace"],
)
def test_structured_approval_refuses_empty_or_missing_note(params_input: object) -> None:
    with pytest.raises(
        PermissionError, match="Refusing Human Decision: approval requires a non-empty note"
    ):
        parse_approval_output(
            {
                "chosen_options": ["Approve"],
                "params_input": params_input,
                "responded_by_user": {"id": "approver-1"},
                "timedout": False,
            },
            approver_ids=_APPROVER_IDS,
        )


@pytest.mark.parametrize(
    "chosen_options",
    [None, "Approve", [123]],
    ids=["none", "string", "non-str-element"],
)
def test_structured_response_refuses_malformed_chosen_options(chosen_options: object) -> None:
    with pytest.raises(
        PermissionError, match="Malformed ApprovalOperator output: chosen_options is required"
    ):
        parse_approval_output(
            {
                "chosen_options": chosen_options,
                "params_input": {"approval_note": "Looks right."},
                "responded_by_user": {"id": "approver-1"},
                "timedout": False,
            },
            approver_ids=_APPROVER_IDS,
        )


def test_demo_approver_default_is_the_admin_user_id_everywhere() -> None:
    root = Path(__file__).resolve().parents[2]
    assert isolated_settings().hitl_approver_ids == "1"
    assert (
        "HITL_APPROVER_IDS: ${HITL_APPROVER_IDS:-1}" in (root / "docker-compose.yaml").read_text()
    )
    for script in ("compose-hitl-reject-timeout.sh", "compose-hitl-crash-retry.sh"):
        assert "export HITL_APPROVER_IDS=1\n" in (root / "scripts" / script).read_text()


def test_structured_timeout_is_not_a_human_approval() -> None:
    decision = parse_approval_output(
        {
            "chosen_options": ["Reject"],
            "params_input": {"approval_note": ""},
            "responded_by_user": None,
            "timedout": True,
        },
        approver_ids={"approver-1"},
    )

    assert decision.decision == "Timeout"
    assert decision.actor == "airflow-timeout"


def test_audited_approval_persists_the_actor_and_note_before_returning() -> None:
    events: list[AuditEvent] = []
    decision = _record_approval(events)

    assert decision.audit_event_id == events[0].event_id
    assert events[0].decision_actor == "approver-1"
    assert events[0].decision_note == "Reviewed exact target counts."
    assert events[0].decision_fingerprint
    assert decision.fingerprint
    assert decision.fingerprint == events[0].decision_fingerprint


def test_audited_rejection_is_persisted_before_airflow_can_skip_downstream_tasks() -> None:
    report = seeded_failure_report()
    events = []
    decision = record_human_decision(
        {
            "chosen_options": ["Reject"],
            "params_input": {"approval_note": "Target scope needs review."},
            "responded_by_user": {"id": "approver-1"},
            "timedout": False,
        },
        approver_ids={"approver-1"},
        quality_run_id=report.run_id,
        predecessor=quality_report_event(report),
        persist=events.append,
    )

    assert decision.decision == "Reject"
    assert decision.audit_event_id == events[0].event_id
    assert events[0].decision_outcome == "Reject"
    assert decision.fingerprint
    assert decision.fingerprint == events[0].decision_fingerprint


def test_rejection_is_persisted_before_the_provider_branch_callback() -> None:
    report = seeded_failure_report()
    order: list[str] = []

    decision = audit_then_complete_approval(
        {
            "chosen_options": ["Reject"],
            "params_input": {"approval_note": "Target scope needs review."},
            "responded_by_user": {"id": "approver-1"},
            "timedout": False,
        },
        approver_ids={"approver-1"},
        quality_run_id=report.run_id,
        predecessor=quality_report_event(report),
        persist=lambda event: order.append(f"audit:{event.event_id}"),
        complete_provider=lambda: order.append("provider-branch"),
    )

    assert decision.decision == "Reject"
    assert order[0].startswith("audit:")
    assert order[1] == "provider-branch"


def test_approval_review_is_sample_free_and_names_the_executable_plan() -> None:
    plan, evaluation = _evaluated_plan()
    review = build_approval_review(plan, evaluation, ttl=timedelta(hours=24))
    payload = json.dumps(review.model_dump(mode="json"))
    item = review.items[0]

    assert review.plan_id == plan.plan_id
    assert review.plan_fingerprint == plan.fingerprint
    assert review.policy_fingerprint == plan.policy_fingerprint
    assert review.quality_run_id == plan.quality_run_id
    assert review.evaluation_passed is True
    assert review.evaluation_id == evaluation.evaluation_id
    assert review.evaluation_fingerprint == evaluation.fingerprint
    assert {score.name for score in review.evaluation_scores} == {
        score.name for score in evaluation.scores
    }
    assert item.action_id == "quarantine_nulls"
    assert item.table == "fact_orders"
    assert item.evidence_check_ids == ["fact_orders.total_amount.completeness"]
    assert item.target_count == 5
    assert item.target_fingerprint == "targets:orders-null-v1"
    assert item.mutates is True
    assert item.reversible is True
    assert review.admission_ttl_hours == 24
    assert "recompile" in review.expiry_guidance.lower()
    assert "sample_failures" not in payload
    assert "params" not in payload
    assert '"order_id": 9001' not in payload
    assert "SHIPPPED" not in payload

    with pytest.raises(ValidationError):
        ApprovalReview.model_validate({**review.model_dump(mode="json"), "sample_failures": []})


def test_approval_review_body_renders_the_canonical_payload() -> None:
    plan, evaluation = _evaluated_plan()
    review = build_approval_review(plan, evaluation, ttl=timedelta(hours=24))
    body = render_approval_review_body(review)

    # The operator needs the proposed action and its limits before the lineage identifiers.
    before_ids, separator, _ = body.partition("Plan fingerprint:")
    assert separator
    assert "quarantine_nulls" in before_ids
    assert "count=5" in before_ids
    assert "Apply Admission TTL: 24 hours" in before_ids
    assert "ordered primary keys" in before_ids
    assert "same count" in before_ids
    assert plan.plan_id in body
    assert plan.fingerprint in body
    assert plan.policy_fingerprint in body
    assert "quarantine_nulls" in body
    assert "fact_orders" in body
    assert "fact_orders.total_amount.completeness" in body
    assert "count=5" in body
    assert "targets:orders-null-v1" in body
    assert "mutates=yes" in body
    assert "reversible=yes" in body
    assert "Evaluation: passed" in body
    assert review.expiry_guidance in body
    assert "Approve the whole plan or reject it. A note is required." in body
    assert "sample_failures" not in body
    assert '"order_id": 9001' not in body
    assert "SHIPPPED" not in body


@pytest.mark.parametrize(
    ("updates", "reason"),
    [
        ({"evaluation_passed": False}, "The plan failed evaluation."),
        ({"items": []}, "The plan has no executable items."),
    ],
)
def test_failed_or_empty_plan_does_not_prompt_for_approval(
    updates: dict[str, object], reason: str
) -> None:
    plan, evaluation = _evaluated_plan()
    blocked = build_approval_review(plan, evaluation).model_copy(update=updates)
    body = render_approval_review_body(blocked)

    assert body.startswith(f"No Human Decision requested. {reason}\n")
    assert "Approve the whole plan" not in body
    assert "Apply Admission TTL:" not in body
    assert "request a new Human Decision" not in body
    assert f"\n\nRemediation Plan {blocked.plan_id}\n" in body
    assert blocked.plan_fingerprint in body


def test_approval_review_fingerprint_changes_when_reversible_flips(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plan, evaluation = _evaluated_plan()
    honest = build_approval_review(plan, evaluation)
    assert honest.items[0].reversible is True

    action = get_governed_action("quarantine_nulls")
    flipped_action = replace(
        action, metadata=action.metadata.model_copy(update={"reversible": False})
    )
    monkeypatch.setattr(
        "airflow_dq_agent.planning.review.get_governed_action",
        lambda action_id: (
            flipped_action if action_id == "quarantine_nulls" else get_governed_action(action_id)
        ),
    )
    flipped = build_approval_review(plan, evaluation)

    assert flipped.items[0].reversible is False
    assert flipped.fingerprint != honest.fingerprint
    assert "sample_failures" not in json.dumps(flipped.model_dump(mode="json"))


def test_audited_approval_binds_the_shown_review_fingerprint() -> None:
    plan, evaluation = _evaluated_plan()
    review = build_approval_review(plan, evaluation)
    events: list[AuditEvent] = []
    decision = record_human_decision(
        _approval_output(),
        approver_ids=_APPROVER_IDS,
        quality_run_id=plan.quality_run_id,
        predecessor=quality_report_event(seeded_failure_report()),
        persist=events.append,
        binding=DecisionBinding(
            plan_id=plan.plan_id,
            plan_fingerprint=plan.fingerprint,
            review_fingerprint=review.fingerprint,
        ),
    )

    assert decision.review_fingerprint == review.fingerprint
    assert decision.fingerprint != review.fingerprint
    assert events[0].review_fingerprint == review.fingerprint
    assert events[0].decision_fingerprint == decision.fingerprint
    assert events[0].plan_id == plan.plan_id
    assert events[0].plan_fingerprint == plan.fingerprint
    assert events[0].kind == "human_approved"


def test_dag_skips_honest_non_approve_and_refuses_invalid_decisions() -> None:
    source = Path(__file__).resolve().parents[2] / "dags" / "dq_daily.py"
    text = source.read_text(encoding="utf-8")
    admit = text[text.index("def admit_apply_task") : text.index("def apply_after_admission_task")]
    assert 'if parsed_decision.decision in {"Reject", "Timeout"}:' in admit
    assert 'raise AirflowSkipException("HITL did not approve this remediation plan")' in admit
    assert "create_apply_admission(" in admit
    assert "Reject/Timeout" in admit
    assert "skip the apply branch" in admit
    assert "fail loudly" in admit


def test_glossary_names_decision_recording_and_fingerprint() -> None:
    text = (Path(__file__).resolve().parents[2] / "CONTEXT.md").read_text(encoding="utf-8")
    recording = text[text.index("**Decision Recording**") : text.index("**Decision Fingerprint**")]
    fingerprint = text[text.index("**Decision Fingerprint**") :]
    assert "validate" in recording.lower()
    assert "fingerprint" in recording.lower()
    assert "persist" in recording.lower()
    assert "hand-forged" in recording
    assert "Apply Admission" in recording
    assert "Human Decision" in fingerprint
    assert "decision_id" in fingerprint or "decision id" in fingerprint.lower()


def test_validator_accepts_approve_with_allowlisted_actor_and_note() -> None:
    decision = HumanDecision(
        decision="Approve",
        actor="approver-1",
        note="Reviewed exact target counts.",
    )

    assert validate_human_decision(decision, approver_ids=_APPROVER_IDS) is decision


@pytest.mark.parametrize("note", [None, "", "   "])
def test_validator_refuses_approve_without_note(note: str | None) -> None:
    decision = HumanDecision(decision="Approve", actor="approver-1", note=note)

    with pytest.raises(PermissionError, match="non-empty note"):
        validate_human_decision(decision, approver_ids=_APPROVER_IDS)


@pytest.mark.parametrize("kind", ["Approve", "Reject"])
def test_validator_refuses_non_allowlisted_actor(kind: str) -> None:
    decision = HumanDecision(
        decision=kind,  # type: ignore[arg-type]
        actor="stranger",
        note="Reviewed exact target counts.",
    )

    with pytest.raises(PermissionError, match="allow-listed"):
        validate_human_decision(decision, approver_ids=_APPROVER_IDS)


def test_validator_accepts_reject_from_allowlisted_actor() -> None:
    decision = HumanDecision(decision="Reject", actor="approver-1", note=None)

    assert validate_human_decision(decision, approver_ids=_APPROVER_IDS) is decision


def test_validator_accepts_timeout_without_identity() -> None:
    decision = HumanDecision(decision="Timeout", actor="airflow-timeout", note=None)

    assert validate_human_decision(decision, approver_ids=_APPROVER_IDS) is decision


def test_recorder_does_not_attribute_timeout_to_a_human_actor() -> None:
    report = seeded_failure_report()
    events = []

    with pytest.raises(PermissionError, match="no identity"):
        record_human_decision(
            HumanDecision(decision="Timeout", actor="approver-1", note=None),
            approver_ids=_APPROVER_IDS,
            quality_run_id=report.run_id,
            predecessor=quality_report_event(report),
            persist=events.append,
        )

    assert events == []


def test_validator_refuses_unknown_outcome_kind() -> None:
    decision = HumanDecision(decision="shadow_skip", actor="approver-1", note="n/a")

    with pytest.raises(PermissionError, match="outcome kind"):
        validate_human_decision(decision, approver_ids=_APPROVER_IDS)


def test_recorder_returns_audit_event_id_matching_persisted_fingerprint() -> None:
    report = seeded_failure_report()
    events = []
    decision = record_human_decision(
        HumanDecision(
            decision="Approve",
            actor="approver-1",
            note="Reviewed exact target counts.",
        ),
        approver_ids=_APPROVER_IDS,
        quality_run_id=report.run_id,
        predecessor=quality_report_event(report),
        persist=events.append,
    )

    assert len(events) == 1
    assert decision.audit_event_id
    assert decision.audit_event_id.strip()
    assert decision.audit_event_id == events[0].event_id
    assert decision.fingerprint
    assert decision.fingerprint == events[0].decision_fingerprint
    assert decision.fingerprint == human_decision_fingerprint(decision)


def test_recorder_persists_once_before_returning() -> None:
    report = seeded_failure_report()
    order: list[str] = []
    events = []

    def persist(event: object) -> None:
        order.append("persist")
        events.append(event)

    decision = record_human_decision(
        HumanDecision(
            decision="Approve",
            actor="approver-1",
            note="Reviewed exact target counts.",
        ),
        approver_ids=_APPROVER_IDS,
        quality_run_id=report.run_id,
        predecessor=quality_report_event(report),
        persist=persist,
    )
    order.append("return")

    assert order == ["persist", "return"]
    assert len(events) == 1
    assert decision.audit_event_id == events[0].event_id


_PROVIDER_OUTCOMES = [
    pytest.param(
        {
            "chosen_options": ["Approve"],
            "params_input": {"approval_note": "Reviewed exact target counts."},
            "responded_by_user": {"id": "approver-1"},
            "timedout": False,
        },
        "Approve",
        id="approve",
    ),
    pytest.param(
        {
            "chosen_options": ["Reject"],
            "params_input": {"approval_note": "Target scope needs review."},
            "responded_by_user": {"id": "approver-1"},
            "timedout": False,
        },
        "Reject",
        id="reject",
    ),
    pytest.param(
        {
            "chosen_options": ["Reject"],
            "params_input": {"approval_note": ""},
            "responded_by_user": None,
            "timedout": True,
        },
        "Timeout",
        id="timeout",
    ),
]


@pytest.mark.parametrize(("output", "expected_decision"), _PROVIDER_OUTCOMES)
def test_parse_approval_output_delegates_once_to_validate_human_decision(
    monkeypatch: pytest.MonkeyPatch,
    output: dict[str, object],
    expected_decision: str,
) -> None:
    calls = 0
    real_validate = hitl.validate_human_decision

    def spy(decision: HumanDecision, *, approver_ids: set[str]) -> HumanDecision:
        nonlocal calls
        calls += 1
        return real_validate(decision, approver_ids=approver_ids)

    monkeypatch.setattr(hitl, "validate_human_decision", spy)

    decision = parse_approval_output(output, approver_ids=_APPROVER_IDS)

    assert decision.decision == expected_decision
    assert calls == 1


@pytest.mark.parametrize(("output", "expected_decision"), _PROVIDER_OUTCOMES)
def test_record_human_decision_validates_provider_output_once(
    monkeypatch: pytest.MonkeyPatch,
    output: dict[str, object],
    expected_decision: str,
) -> None:
    calls = 0
    real_validate = hitl.validate_human_decision

    def spy(decision: HumanDecision, *, approver_ids: set[str]) -> HumanDecision:
        nonlocal calls
        calls += 1
        return real_validate(decision, approver_ids=approver_ids)

    monkeypatch.setattr(hitl, "validate_human_decision", spy)
    report = seeded_failure_report()
    events: list[AuditEvent] = []

    decision = record_human_decision(
        output,
        approver_ids=_APPROVER_IDS,
        quality_run_id=report.run_id,
        predecessor=quality_report_event(report),
        persist=events.append,
    )

    assert calls == 1
    assert decision.decision == expected_decision
    assert len(events) == 1
    assert decision.audit_event_id == events[0].event_id
    assert decision.fingerprint == events[0].decision_fingerprint
    assert decision.fingerprint == human_decision_fingerprint(decision)


def test_record_human_decision_validates_existing_decision_once_without_parsing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    real_validate = hitl.validate_human_decision

    def spy(decision: HumanDecision, *, approver_ids: set[str]) -> HumanDecision:
        nonlocal calls
        calls += 1
        return real_validate(decision, approver_ids=approver_ids)

    def fail_parse(*_: object, **__: object) -> HumanDecision:
        raise AssertionError("parse_approval_output must not run for an existing HumanDecision")

    monkeypatch.setattr(hitl, "validate_human_decision", spy)
    monkeypatch.setattr(hitl, "parse_approval_output", fail_parse)
    report = seeded_failure_report()
    events: list[AuditEvent] = []

    decision = record_human_decision(
        HumanDecision(
            decision="Approve",
            actor="approver-1",
            note="Reviewed exact target counts.",
        ),
        approver_ids=_APPROVER_IDS,
        quality_run_id=report.run_id,
        predecessor=quality_report_event(report),
        persist=events.append,
    )

    assert calls == 1
    assert len(events) == 1
    assert decision.audit_event_id == events[0].event_id
