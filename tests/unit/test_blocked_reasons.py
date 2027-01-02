import json
import re
from uuid import UUID

import pytest
from sqlalchemy.exc import OperationalError

from airflow_dq_agent.contracts import (
    CandidateAction,
    Proposal,
    QualityEvidence,
    RemediationPlan,
    TargetSet,
)
from airflow_dq_agent.contracts.fingerprints import canonical_fingerprint
from airflow_dq_agent.contracts.models import CheckResult, CheckStatus, QualitySuiteReport
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.quality.registry import CHECK_SPECS, CheckPolicy, CheckSpec
from airflow_dq_agent.traces.lineage import plan_event

INCOMPLETE_SUITE_REASON = "quality suite is incomplete"
UNKNOWN_CHECK_REASON = "unknown check is not in the quality catalog"
INVALID_EVIDENCE_REASON = "candidate evidence is invalid for this quality report"
UNSUPPORTED_ACTION_REASON = "requested action is unsupported by the check policy"
TARGET_RESOLUTION_REASON = "remediation target set could not be resolved"
TARGET_LIMIT_EXCEEDED_REASON = "remediation target set exceeded configured row safety cap"
GENERIC_UNAVAILABLE_REASON = "candidate action is unavailable under the controlled policy"
OMITTED_COVERAGE_REASON = "candidate proposal omitted failed-check coverage"
OVERLAPPING_EVIDENCE_REASON = "overlapping candidate actions share quality evidence"
REPEATED_EVIDENCE_REASON = "candidate action repeats quality evidence"
DUPLICATE_STEP_REASON = "conflicting candidate actions target the same remediation step"
OVERLAPPING_TARGET_KEYS_REASON = "overlapping remediation target sets share primary keys"

_FORBIDDEN_LINEAGE_TOKENS = ("sample_failures", "9001", "SHIPPPED", "prompt")
_HEX_IDENTIFIER = re.compile(r"\b[0-9a-fA-F]{32,}\b")


class _NoTargetLookup:
    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, **_: object) -> TargetSet:
        raise AssertionError("unreviewed actions must not resolve a target set")


def _one_failure_report() -> tuple[QualitySuiteReport, CheckResult]:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    return report.model_copy(update={"checks": [failed]}), failed


def _candidate(action_id: str, check_id: str, contract_id: str) -> Proposal:
    return Proposal(
        summary="Quarantine the rows that failed the declared completeness check.",
        root_cause_hypothesis="The source omitted a required total.",
        candidate_actions=[
            CandidateAction(
                action_id=action_id,
                evidence=[QualityEvidence(check_id=check_id, contract_id=contract_id)],
                rationale="Preserve source rows while routing the failed target set for review.",
            )
        ],
        confidence=0.1,
    )


def _assert_sample_free_blocked_lineage(plan: RemediationPlan, reason: str) -> None:
    assert plan.blocked is True
    assert reason in plan.blocked_reasons
    assert GENERIC_UNAVAILABLE_REASON not in plan.blocked_reasons
    for blocked in plan.blocked_reasons:
        for token in _FORBIDDEN_LINEAGE_TOKENS:
            assert token not in blocked
        assert "@" not in blocked
        assert "secret" not in blocked.lower()
        assert "c101.invalid" not in blocked
    event = plan_event(plan, "quality-report-predecessor")
    assert event.kind == "plan_blocked"
    assert reason in event.reasons
    body = json.dumps(event.model_dump(mode="json"))
    comparable = _HEX_IDENTIFIER.sub("", body)
    for token in _FORBIDDEN_LINEAGE_TOKENS:
        assert token not in comparable
    assert "c101.invalid" not in body
    assert "secret" not in body.lower()


def test_incomplete_suite_precedes_invalid_evidence_and_unsupported_action() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    errored = report.get("fact_orders.status.validity")
    assert failed is not None and errored is not None
    incomplete_report = report.model_copy(
        update={"checks": [failed, errored.model_copy(update={"status": CheckStatus.ERROR})]}
    )
    candidate = _candidate("null_fill", failed.check_id, "warehouse.dim_customer")

    plan = compile_remediation_plan(incomplete_report, candidate, target_sets=_NoTargetLookup())

    # One reason for the held item and one for the incomplete suite.
    assert plan.items[0].kind == "non_executable"
    assert plan.blocked_reasons == [INCOMPLETE_SUITE_REASON, INCOMPLETE_SUITE_REASON]
    assert INVALID_EVIDENCE_REASON not in plan.blocked_reasons
    assert UNSUPPORTED_ACTION_REASON not in plan.blocked_reasons
    _assert_sample_free_blocked_lineage(plan, INCOMPLETE_SUITE_REASON)


@pytest.mark.parametrize("action_id", ["null_fill", "unknown_action"])
def test_invalid_evidence_precedes_unsupported_action_on_complete_suite(action_id: str) -> None:
    one_failure_report, failed = _one_failure_report()
    candidate = _candidate(action_id, failed.check_id, "warehouse.dim_customer")

    plan = compile_remediation_plan(one_failure_report, candidate, target_sets=_NoTargetLookup())

    assert plan.items[0].kind == "non_executable"
    assert plan.blocked_reasons == [INVALID_EVIDENCE_REASON]
    assert UNSUPPORTED_ACTION_REASON not in plan.blocked_reasons
    assert UNKNOWN_CHECK_REASON not in plan.blocked_reasons
    _assert_sample_free_blocked_lineage(plan, INVALID_EVIDENCE_REASON)


def test_compiler_blocks_catalogued_but_unreviewed_null_fill_without_target_lookup() -> None:
    one_failure_report, failed = _one_failure_report()
    candidate = _candidate("null_fill", failed.check_id, failed.contract_id)

    plan = compile_remediation_plan(one_failure_report, candidate, target_sets=_NoTargetLookup())

    assert plan.items[0].kind == "non_executable"
    assert plan.blocked_reasons == [UNSUPPORTED_ACTION_REASON]
    _assert_sample_free_blocked_lineage(plan, UNSUPPORTED_ACTION_REASON)


def test_compiler_blocks_unknown_check_not_in_the_quality_catalog() -> None:
    one_failure_report, failed = _one_failure_report()
    candidate = _candidate(
        "quarantine_nulls",
        "not.a.catalogued.quality.check",
        failed.contract_id,
    )

    plan = compile_remediation_plan(one_failure_report, candidate, target_sets=_NoTargetLookup())

    assert plan.items[0].kind == "non_executable"
    assert UNKNOWN_CHECK_REASON in plan.blocked_reasons
    assert INVALID_EVIDENCE_REASON not in plan.blocked_reasons
    assert OMITTED_COVERAGE_REASON in plan.blocked_reasons
    _assert_sample_free_blocked_lineage(plan, UNKNOWN_CHECK_REASON)


def test_compiler_blocks_invalid_evidence_for_this_quality_report() -> None:
    one_failure_report, failed = _one_failure_report()
    candidate = _candidate("quarantine_nulls", failed.check_id, "warehouse.dim_customer")

    plan = compile_remediation_plan(one_failure_report, candidate, target_sets=_NoTargetLookup())

    assert plan.items[0].kind == "non_executable"
    assert plan.blocked_reasons == [INVALID_EVIDENCE_REASON]
    assert UNKNOWN_CHECK_REASON not in plan.blocked_reasons
    _assert_sample_free_blocked_lineage(plan, INVALID_EVIDENCE_REASON)


def test_compiler_blocks_when_remediation_target_set_cannot_be_resolved() -> None:
    one_failure_report, failed = _one_failure_report()
    candidate = _candidate("quarantine_nulls", failed.check_id, failed.contract_id)

    class FailingTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise ValueError("target lookup failed for order_id 9001 SHIPPPED")

    plan = compile_remediation_plan(one_failure_report, candidate, target_sets=FailingTargets())

    assert plan.items[0].kind == "non_executable"
    assert plan.blocked_reasons == [TARGET_RESOLUTION_REASON]
    assert "target lookup failed" not in "".join(plan.blocked_reasons)
    _assert_sample_free_blocked_lineage(plan, TARGET_RESOLUTION_REASON)


def test_compiler_surfaces_resolver_bugs_instead_of_blocking() -> None:
    one_failure_report, failed = _one_failure_report()
    candidate = _candidate("quarantine_nulls", failed.check_id, failed.contract_id)

    class BuggyResolver:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise TypeError("resolver signature mismatch is a programming bug")

    with pytest.raises(TypeError):
        compile_remediation_plan(one_failure_report, candidate, target_sets=BuggyResolver())


def test_compiler_blocks_with_bounded_reason_when_the_warehouse_is_unavailable() -> None:
    one_failure_report, failed = _one_failure_report()
    candidate = _candidate("quarantine_nulls", failed.check_id, failed.contract_id)

    class UnavailableWarehouse:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise OperationalError(
                "SELECT 1", {}, Exception("warehouse connection refused during compilation")
            )

    plan = compile_remediation_plan(
        one_failure_report, candidate, target_sets=UnavailableWarehouse()
    )

    assert plan.items[0].kind == "non_executable"
    assert plan.blocked_reasons == [TARGET_RESOLUTION_REASON]
    assert "connection refused" not in "".join(plan.blocked_reasons)
    _assert_sample_free_blocked_lineage(plan, TARGET_RESOLUTION_REASON)


def test_sample_free_blocked_lineage_ignores_9001_inside_hex_identifiers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "airflow_dq_agent.contracts.models.uuid4",
        lambda: UUID("90010000-0000-4000-8000-000000000000"),
    )
    one_failure_report, failed = _one_failure_report()
    candidate = _candidate("null_fill", failed.check_id, failed.contract_id)

    plan = compile_remediation_plan(one_failure_report, candidate, target_sets=_NoTargetLookup())

    _assert_sample_free_blocked_lineage(plan, UNSUPPORTED_ACTION_REASON)


def test_compiler_blocks_when_target_set_exceeds_safety_cap() -> None:
    from airflow_dq_agent.planning.targets import TargetSetLimitExceededError

    one_failure_report, failed = _one_failure_report()
    candidate = _candidate("quarantine_nulls", failed.check_id, failed.contract_id)

    class OversizedTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise TargetSetLimitExceededError(
                "target set for fact_orders exceeded safety cap of 10"
            )

    plan = compile_remediation_plan(one_failure_report, candidate, target_sets=OversizedTargets())

    assert plan.items[0].kind == "non_executable"
    assert plan.blocked_reasons == [TARGET_LIMIT_EXCEEDED_REASON]
    assert TARGET_RESOLUTION_REASON not in plan.blocked_reasons
    _assert_sample_free_blocked_lineage(plan, TARGET_LIMIT_EXCEEDED_REASON)


def test_compiler_blocks_overlapping_and_repeated_evidence_with_sample_free_lineage() -> None:
    one_failure_report, failed = _one_failure_report()
    evidence = QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)

    overlapping = compile_remediation_plan(
        one_failure_report,
        Proposal(
            summary="Two actions sharing one check.",
            root_cause_hypothesis="A required total was omitted.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence],
                    rationale="First item.",
                ),
                CandidateAction(
                    action_id="no_op_alert",
                    evidence=[evidence],
                    rationale="Second item.",
                ),
            ],
            confidence=0.2,
        ),
        target_sets=_NoTargetLookup(),
    )
    _assert_sample_free_blocked_lineage(overlapping, OVERLAPPING_EVIDENCE_REASON)

    repeated = compile_remediation_plan(
        one_failure_report,
        Proposal(
            summary="One action repeating one check.",
            root_cause_hypothesis="A required total was omitted.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence, evidence],
                    rationale="Repeated item.",
                ),
            ],
            confidence=0.2,
        ),
        target_sets=_NoTargetLookup(),
    )
    _assert_sample_free_blocked_lineage(repeated, REPEATED_EVIDENCE_REASON)


def test_compiler_blocks_duplicate_step_and_pk_overlap_with_sample_free_lineage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = seeded_failure_report()
    nulls = report.get("fact_orders.total_amount.completeness")
    invalids = report.get("fact_orders.status.validity")
    assert nulls is not None and invalids is not None

    alias_id = "fact_orders.total_amount.completeness_alias"
    monkeypatch.setitem(
        CHECK_SPECS,
        alias_id,
        CheckSpec(
            check_id=alias_id,
            table="fact_orders",
            column="total_amount",
            dimension=nulls.dimension,
            description="alias completeness check",
            policies=[CheckPolicy(action_id="quarantine_nulls")],
        ),
    )
    alias_result = nulls.model_copy(update={"check_id": alias_id})
    alias_report = report.model_copy(update={"checks": [nulls, alias_result]})

    class _SimpleTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=2, fingerprint="targets:step")

    duplicate_step_plan = compile_remediation_plan(
        alias_report,
        Proposal(
            summary="Two distinct checks map to the same controlled step.",
            root_cause_hypothesis="Alias check duplicates target step.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(check_id=nulls.check_id, contract_id=nulls.contract_id)
                    ],
                    rationale="Primary.",
                ),
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(check_id=alias_id, contract_id=alias_result.contract_id)
                    ],
                    rationale="Alias.",
                ),
            ],
            confidence=0.2,
        ),
        target_sets=_SimpleTargets(),
    )
    _assert_sample_free_blocked_lineage(duplicate_step_plan, DUPLICATE_STEP_REASON)

    class _OverlappingKeyTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **kwargs: object) -> TargetSet:
            target_set, _ = self.resolve_with_keys(**kwargs)
            return target_set

        def resolve_with_keys(
            self, *, check_id: str, table: str, **_: object
        ) -> tuple[TargetSet, frozenset[tuple[object, ...]]]:
            rows = [(9001,), (9999,)] if check_id == nulls.check_id else [(9101,), (9999,)]
            return (
                TargetSet(
                    count=len(rows),
                    fingerprint=canonical_fingerprint({"table": table, "primary_keys": rows}),
                ),
                frozenset(rows),
            )

    overlap_report = report.model_copy(update={"checks": [nulls, invalids]})
    pk_overlap_plan = compile_remediation_plan(
        overlap_report,
        Proposal(
            summary="Two actions on fact_orders share a failing row.",
            root_cause_hypothesis="One order failed two checks.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(check_id=nulls.check_id, contract_id=nulls.contract_id)
                    ],
                    rationale="Nulls.",
                ),
                CandidateAction(
                    action_id="quarantine_invalids",
                    evidence=[
                        QualityEvidence(
                            check_id=invalids.check_id, contract_id=invalids.contract_id
                        )
                    ],
                    rationale="Invalids.",
                ),
            ],
            confidence=0.2,
        ),
        target_sets=_OverlappingKeyTargets(),
    )
    _assert_sample_free_blocked_lineage(pk_overlap_plan, OVERLAPPING_TARGET_KEYS_REASON)
    event_json = _HEX_IDENTIFIER.sub(
        "",
        json.dumps(
            plan_event(pk_overlap_plan, "quality-report-predecessor").model_dump(mode="json")
        ),
    )
    assert "9999" not in event_json
    assert "9999" not in _HEX_IDENTIFIER.sub("", pk_overlap_plan.model_dump_json())
