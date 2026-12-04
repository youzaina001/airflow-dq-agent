"""The refusal matrix for admission, apply, and dry run (issue #57).

Three public entry points refuse a payload through three separately written check chains.
This file pins what each one does today, so a shared implementation cannot change which
refusal a payload receives. Two kinds of case matter:

* one fault per check per mode: the payload breaks exactly one check, and the refusal
  carries that check's text and that mode's label;
* two faults at once: the earlier check in that mode's order must win. A single fault per
  case cannot pin order, because any permutation of the checks passes it.

The warehouse is a trap. Apply and dry run are given a DSN that no engine can be built from,
so every refusal here must happen before the code tries to build one. Getting past the checks
shows up as that failure, which is how the asymmetry cases are recognized.
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Literal

import pytest
from sqlalchemy.exc import NoSuchModuleError
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.apply.executor import apply_plan
from airflow_dq_agent.contracts.fingerprints import report_payload_fingerprint
from airflow_dq_agent.contracts.models import (
    ApplyAdmission,
    CandidateAction,
    DecisionBinding,
    EvalReport,
    ExecutablePlanItem,
    HumanDecision,
    NonExecutablePlanItem,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
    RemediationPlan,
    TargetSet,
)
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.planning import compile_remediation_plan, current_policy_fingerprint
from airflow_dq_agent.planning.admission import create_apply_admission
from airflow_dq_agent.planning.integrity import (
    admission_payload_fingerprint,
    evaluation_payload_fingerprint,
    plan_payload_fingerprint,
)
from airflow_dq_agent.planning.review import build_approval_review
from airflow_dq_agent.quality.registry import CHECK_SPECS
from airflow_dq_agent.traces import InMemoryAuditRepository
from airflow_dq_agent.traces.lineage import decision_event, review_event

Mode = Literal["admission", "apply", "dry run"]

NOW = datetime(2026, 8, 30, tzinfo=UTC)
EVALUATION_EVENT_ID = "evaluation-event-1"
NULLS = ("fact_orders.total_amount.completeness", "quarantine_nulls")
INVALIDS = ("fact_orders.status.validity", "quarantine_invalids")


@pytest.fixture(autouse=True)
def _settings_ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)
    for name in ("APPLY_MODE", "TRACE_POSTGRES", "WAREHOUSE_DSN", "APPLY_DSN", "AUDIT_DSN"):
        monkeypatch.delenv(name, raising=False)


class _TargetSets:
    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, **_: object) -> TargetSet:
        return TargetSet(count=5, fingerprint="targets:orders-null-v1")


# Building an engine from this fails with NoSuchModuleError, with no network involved. So a
# refusal that arrives after the code tried to build an engine cannot be mistaken for one that
# arrived before it.
UNCONSTRUCTIBLE_DSN = "trap+unconstructible://"


# ---------------------------------------------------------------------------
# Building an honest payload and one fault per check


@dataclass(frozen=True)
class Case:
    plan: RemediationPlan
    evaluation: EvalReport
    report: QualitySuiteReport
    decision: HumanDecision
    repository: InMemoryAuditRepository
    admission: ApplyAdmission
    now: datetime = NOW
    drift: bool = False


def _compile(
    *check_actions: tuple[str, str],
) -> tuple[RemediationPlan, EvalReport, QualitySuiteReport]:
    report = seeded_failure_report()
    failed = [report.get(check_id) for check_id, _ in check_actions]
    assert all(check is not None for check in failed)
    scoped = report.model_copy(update={"checks": failed})
    scoped = scoped.model_copy(update={"fingerprint": report_payload_fingerprint(scoped)})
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
            for check_id, action_id in check_actions
        ],
        confidence=0.9,
    )
    plan = compile_remediation_plan(scoped, candidate, target_sets=_TargetSets())
    evaluation = evaluate_plan(plan).model_copy(update={"audit_event_id": EVALUATION_EVENT_ID})
    assert not plan.blocked
    assert evaluation.passed
    return plan, evaluation, scoped


def _approval(
    plan: RemediationPlan, evaluation: EvalReport
) -> tuple[HumanDecision, InMemoryAuditRepository]:
    review = build_approval_review(plan, evaluation, ttl=timedelta(hours=24))
    shown = review_event(review, evaluation, EVALUATION_EVENT_ID)
    decision = HumanDecision(
        decision="Approve",
        actor="approver-1",
        note="Reviewed target set.",
        decided_at=NOW,
        review_fingerprint=review.fingerprint,
    )
    event = decision_event(
        plan.quality_run_id,
        decision,
        shown,
        binding=DecisionBinding(
            plan_id=plan.plan_id,
            plan_fingerprint=plan.fingerprint,
            evaluation_id=evaluation.evaluation_id,
            evaluation_fingerprint=evaluation.fingerprint,
        ),
    )
    return (
        decision.model_copy(update={"audit_event_id": event.event_id}),
        InMemoryAuditRepository([shown, event]),
    )


def _forge_admission(admission: ApplyAdmission, **updates: object) -> ApplyAdmission:
    """An admission whose fingerprint is valid for fields the real function would refuse."""
    forged = admission.model_copy(update=updates)
    return forged.model_copy(
        update={
            "fingerprint": admission_payload_fingerprint(
                admission_id=forged.admission_id,
                quality_run_id=forged.quality_run_id,
                plan_id=forged.plan_id,
                plan_fingerprint=forged.plan_fingerprint,
                evaluation_id=forged.evaluation_id,
                evaluation_fingerprint=forged.evaluation_fingerprint,
                decision_id=forged.decision_id,
                decision_event_id=forged.decision_event_id,
                policy_fingerprint=forged.policy_fingerprint,
                warehouse_environment_id=forged.warehouse_environment_id,
                issued_at=forged.issued_at,
                expires_at=forged.expires_at,
            )
        }
    )


def _rehash_plan(plan: RemediationPlan, **updates: object) -> RemediationPlan:
    changed = plan.model_copy(update=updates)
    return changed.model_copy(
        update={
            "fingerprint": plan_payload_fingerprint(
                plan_id=changed.plan_id,
                quality_run_id=changed.quality_run_id,
                candidate_fingerprint=changed.candidate_fingerprint,
                policy_fingerprint=changed.policy_fingerprint,
                warehouse_environment_id=changed.warehouse_environment_id,
                items=changed.items,
            )
        }
    )


def _rebind_evaluation(evaluation: EvalReport, plan: RemediationPlan) -> EvalReport:
    bound = evaluation.model_copy(update={"plan_fingerprint": plan.fingerprint})
    return bound.model_copy(
        update={
            "fingerprint": evaluation_payload_fingerprint(
                evaluation_id=bound.evaluation_id,
                plan_id=bound.plan_id,
                plan_fingerprint=bound.plan_fingerprint,
                passed=bound.passed,
                scores=bound.scores,
                blocked_reasons=bound.blocked_reasons,
            )
        }
    )


def _consistent_case(
    plan: RemediationPlan,
    evaluation: EvalReport,
    report: QualitySuiteReport,
    admission: ApplyAdmission,
) -> Case:
    """Approve and admit exactly this plan and evaluation, as an attacker holding the hash code could."""
    decision, repository = _approval(plan, evaluation)
    forged = _forge_admission(
        admission,
        quality_run_id=plan.quality_run_id,
        warehouse_environment_id=plan.warehouse_environment_id,
        plan_id=plan.plan_id,
        plan_fingerprint=plan.fingerprint,
        evaluation_id=evaluation.evaluation_id,
        evaluation_fingerprint=evaluation.fingerprint,
        decision_id=decision.decision_id,
        decision_event_id=decision.audit_event_id,
        policy_fingerprint=plan.policy_fingerprint,
    )
    return Case(plan, evaluation, report, decision, repository, forged)


def honest_case() -> Case:
    plan, evaluation, report = _compile(NULLS)
    decision, repository = _approval(plan, evaluation)
    admission = create_apply_admission(
        plan, evaluation, decision, now=NOW, report=report, audit_repository=repository
    )
    return Case(plan, evaluation, report, decision, repository, admission)


def _first_item(plan: RemediationPlan) -> ExecutablePlanItem:
    item = plan.items[0]
    assert isinstance(item, ExecutablePlanItem)
    return item


def _conflicting_base() -> Case:
    """Two mutating actions on one table: each is valid alone, together they conflict."""
    plan, evaluation, report = _compile(NULLS, INVALIDS)
    return _consistent_case(plan, evaluation, report, honest_case().admission)


def _with_params_not_derived_from_check_policy(case: Case) -> Case:
    item = _first_item(case.plan)
    swapped = case.plan.model_copy(
        update={
            "items": [
                item.model_copy(update={"params": {**item.params, "column": "status"}}),
                *case.plan.items[1:],
            ]
        }
    )
    plan = _rehash_plan(swapped)
    return _consistent_case(
        plan, _rebind_evaluation(case.evaluation, plan), case.report, case.admission
    )


def _with_unexamined_non_executable_item(case: Case) -> Case:
    """The blocked flag is not fingerprinted, so a plan can carry a held item and say False."""
    held = NonExecutablePlanItem(
        item_id="candidate-9",
        evidence=_first_item(case.plan).evidence,
        reason="Needs a human before it can run.",
    )
    items = (*case.plan.items, held)
    policy_fingerprint = current_policy_fingerprint(case.plan.model_copy(update={"items": items}))
    plan = _rehash_plan(
        case.plan, items=items, policy_fingerprint=policy_fingerprint, blocked=False
    )
    evaluation = evaluate_plan(plan).model_copy(update={"audit_event_id": EVALUATION_EVENT_ID})
    return _consistent_case(plan, evaluation, case.report, case.admission)


# Faults are named after the check they break. Each one is a pure edit of a case.
STRUCTURAL = ("conflict", "params", "non_executable")


def materialize(faults: frozenset[str] | set[str]) -> Case:
    """Build a case carrying every named fault, in an order that cannot lose one."""
    case = _conflicting_base() if "conflict" in faults else honest_case()
    if "params" in faults:
        case = _with_params_not_derived_from_check_policy(case)
    if "non_executable" in faults:
        case = _with_unexamined_non_executable_item(case)
    if "blank_event_id" in faults:
        case = replace(case, admission=_forge_admission(case.admission, decision_event_id=""))
    if "admission" in faults:
        case = replace(case, admission=case.admission.model_copy(update={"admission_id": "forged"}))
    if "report" in faults:
        case = replace(
            case, report=case.report.model_copy(update={"fingerprint": "tampered-report"})
        )
    if "plan" in faults:
        case = replace(case, plan=case.plan.model_copy(update={"plan_id": "tampered-plan"}))
    if "blocked" in faults:
        case = replace(case, plan=case.plan.model_copy(update={"blocked": True}))
    if "eval_passed" in faults:
        case = replace(case, evaluation=case.evaluation.model_copy(update={"passed": False}))
    if "eval_integrity" in faults:
        score = case.evaluation.scores[0].model_copy(update={"rationale": "tampered result"})
        scores = [score, *case.evaluation.scores[1:]]
        case = replace(case, evaluation=case.evaluation.model_copy(update={"scores": scores}))
    if "missing_predecessor" in faults:
        case = replace(case, evaluation=case.evaluation.model_copy(update={"audit_event_id": None}))
    if "not_approve" in faults:
        case = replace(case, decision=case.decision.model_copy(update={"decision": "Reject"}))
    if "durable" in faults:
        case = replace(case, decision=case.decision.model_copy(update={"audit_event_id": None}))
    if "future_decision" in faults:
        case = replace(case, now=NOW - timedelta(seconds=1))
    if "expired" in faults:
        case = replace(case, now=NOW + timedelta(hours=24, seconds=1))
    if "policy" in faults:
        case = replace(case, drift=True)
    return case


# ---------------------------------------------------------------------------
# Running one case through one public entry point


def _drift_check_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    check_id = NULLS[0]
    drifted = CHECK_SPECS[check_id].model_copy(update={"description": "drifted"})
    monkeypatch.setitem(CHECK_SPECS, check_id, drifted)


def observe(mode: Mode, case: Case, monkeypatch: pytest.MonkeyPatch) -> tuple[str, str]:
    """What the entry point did: the exception type and text, or that it got past the checks."""
    if case.drift:
        _drift_check_policy(monkeypatch)
    try:
        if mode == "admission":
            create_apply_admission(
                case.plan,
                case.evaluation,
                case.decision,
                now=case.now,
                report=case.report,
                audit_repository=case.repository,
            )
        elif mode == "apply":
            apply_plan(
                case.plan,
                case.evaluation,
                case.admission,
                report=case.report,
                dry_run=False,
                dsn=UNCONSTRUCTIBLE_DSN,
                now=case.now,
            )
        else:
            apply_plan(
                case.plan,
                case.evaluation,
                report=case.report,
                dry_run=True,
                dsn=UNCONSTRUCTIBLE_DSN,
                now=case.now,
            )
    except NoSuchModuleError:
        return ("past the checks", "")
    except (PermissionError, ValueError) as exc:
        return (type(exc).__name__, str(exc))
    return ("past the checks", "")


# ---------------------------------------------------------------------------
# What each mode must do. The order of each list is that mode's precedence.
#
# These strings are the specification. They are written out, not computed, so a change to a
# label, a check, or the order has to be made here on purpose.

REFUSALS: dict[Mode, list[tuple[str, str, str]]] = {
    "admission": [
        (
            "report",
            "PermissionError",
            "Refusing admission: quality report fingerprint does not match received payload",
        ),
        (
            "plan",
            "PermissionError",
            "Refusing admission: remediation plan fingerprint does not match received payload",
        ),
        ("blocked", "PermissionError", "Refusing admission: remediation plan is blocked"),
        (
            "policy",
            "PermissionError",
            "Refusing admission: policy snapshot drifted after evaluation",
        ),
        (
            "params",
            "PermissionError",
            "Refusing admission: item parameters do not match Check Policy",
        ),
        (
            "eval_passed",
            "PermissionError",
            "Refusing admission: remediation-plan evaluation did not pass",
        ),
        (
            "eval_integrity",
            "PermissionError",
            "Refusing admission: evaluation fingerprint does not match received payload",
        ),
        ("not_approve", "PermissionError", "Refusing admission: human decision is not an approval"),
        (
            "durable",
            "PermissionError",
            "Refusing admission: human decision has no durable audit event",
        ),
        (
            "future_decision",
            "PermissionError",
            "Refusing admission: human decision timestamp is after admission time",
        ),
        ("expired", "PermissionError", "Refusing admission: apply admission has expired"),
        (
            "conflict",
            "PermissionError",
            "Refusing admission: conflicting mutating actions on the same table",
        ),
    ],
    "apply": [
        ("blocked", "PermissionError", "Refusing apply: remediation plan is blocked"),
        (
            "eval_passed",
            "PermissionError",
            "Refusing apply: remediation-plan evaluation did not pass",
        ),
        (
            "report",
            "PermissionError",
            "Refusing apply: quality report fingerprint does not match received payload",
        ),
        (
            "plan",
            "PermissionError",
            "Refusing apply: remediation plan fingerprint does not match received payload",
        ),
        (
            "eval_integrity",
            "PermissionError",
            "Refusing apply: evaluation fingerprint does not match received payload",
        ),
        (
            "admission",
            "PermissionError",
            "Refusing apply: apply admission fingerprint does not match received payload",
        ),
        ("policy", "PermissionError", "Refusing apply: policy snapshot drifted after admission"),
        ("params", "PermissionError", "Refusing apply: item parameters do not match Check Policy"),
        (
            "blank_event_id",
            "ValueError",
            "apply_plan requires a persisted predecessor audit event id",
        ),
    ],
    "dry run": [
        ("blocked", "PermissionError", "Refusing dry run: remediation plan is blocked"),
        (
            "eval_passed",
            "PermissionError",
            "Refusing dry run: remediation-plan evaluation did not pass",
        ),
        (
            "report",
            "PermissionError",
            "Refusing dry run: quality report fingerprint does not match received payload",
        ),
        (
            "plan",
            "PermissionError",
            "Refusing dry run: remediation plan fingerprint does not match received payload",
        ),
        (
            "eval_integrity",
            "PermissionError",
            "Refusing dry run: evaluation fingerprint does not match received payload",
        ),
        ("policy", "PermissionError", "Refusing dry run: policy snapshot drifted after evaluation"),
        (
            "params",
            "PermissionError",
            "Refusing dry run: item parameters do not match Check Policy",
        ),
        (
            "missing_predecessor",
            "ValueError",
            "apply_plan dry run requires a persisted predecessor audit event id",
        ),
    ],
}

# Faults a mode has no check for. The payload must get past that mode's checks.
UNEXAMINED: dict[Mode, list[str]] = {
    "admission": ["admission", "blank_event_id", "missing_predecessor"],
    "apply": [
        "not_approve",
        "durable",
        "future_decision",
        "expired",
        "conflict",
        "missing_predecessor",
    ],
    "dry run": [
        "not_approve",
        "durable",
        "future_decision",
        "expired",
        "conflict",
        "admission",
        "blank_event_id",
    ],
}


def _adjacent(mode: Mode) -> list[tuple[str, str]]:
    names = [fault for fault, _, _ in REFUSALS[mode]]
    return list(itertools.pairwise(names))


# A decision cannot be both after the admission time and old enough to have expired, so that
# pair cannot be built. Order against the checks on either side is pinned instead.
PAIRS: dict[Mode, list[tuple[str, str]]] = {
    "admission": [pair for pair in _adjacent("admission") if pair != ("future_decision", "expired")]
    + [("durable", "expired"), ("future_decision", "conflict")],
    "apply": _adjacent("apply"),
    "dry run": _adjacent("dry run"),
}

MODES: list[Mode] = ["admission", "apply", "dry run"]
PAST = ("past the checks", "")


@pytest.mark.parametrize("mode", MODES)
def test_an_honest_payload_gets_past_every_check(
    mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert observe(mode, honest_case(), monkeypatch) == PAST


@pytest.mark.parametrize(
    ("mode", "fault", "exception", "message"),
    [(mode, fault, exc, msg) for mode, rows in REFUSALS.items() for fault, exc, msg in rows],
    ids=lambda value: str(value)[:40],
)
def test_one_fault_is_refused_by_its_own_check_with_the_mode_label(
    mode: Mode, fault: str, exception: str, message: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert observe(mode, materialize({fault}), monkeypatch) == (exception, message)


@pytest.mark.parametrize(
    ("mode", "earlier", "later"),
    [(mode, earlier, later) for mode, pairs in PAIRS.items() for earlier, later in pairs],
    ids=lambda value: str(value),
)
def test_the_earlier_check_wins_when_two_faults_are_present(
    mode: Mode, earlier: str, later: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    refusals = {fault: (exc, msg) for fault, exc, msg in REFUSALS[mode]}
    assert refusals[earlier] != refusals[later], "equal refusals cannot show which check ran first"
    assert observe(mode, materialize({earlier, later}), monkeypatch) == refusals[earlier]


@pytest.mark.parametrize("mode", MODES)
def test_every_fault_at_once_is_refused_by_the_first_check(
    mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = REFUSALS[mode][0]
    faults = {fault for fault, _, _ in REFUSALS[mode]}
    assert observe(mode, materialize(faults), monkeypatch) == (first[1], first[2])


@pytest.mark.parametrize(
    ("mode", "fault"),
    [(mode, fault) for mode, faults in UNEXAMINED.items() for fault in faults],
    ids=lambda value: str(value),
)
def test_a_mode_does_not_examine_what_it_has_no_check_for(
    mode: Mode, fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert observe(mode, materialize({fault}), monkeypatch) == PAST


def test_a_held_item_is_blocked_for_apply_and_dry_run_but_not_for_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Admission reads only the plan's blocked flag. Apply and dry run also read every item."""
    case = materialize({"non_executable"})
    assert not case.plan.blocked
    assert observe("apply", case, monkeypatch) == (
        "PermissionError",
        "Refusing apply: remediation plan is blocked",
    )
    assert observe("dry run", case, monkeypatch) == (
        "PermissionError",
        "Refusing dry run: remediation plan is blocked",
    )
    assert observe("admission", case, monkeypatch) == (
        "PermissionError",
        "Refusing admission: remediation-plan evaluation did not pass",
    )
