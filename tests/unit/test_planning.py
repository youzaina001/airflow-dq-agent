import re

import pytest

from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.config import DEFAULT_MAX_TARGET_ROWS
from airflow_dq_agent.contracts import (
    CandidateAction,
    CheckResult,
    ExecutablePlanItem,
    HumanDecision,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
    TargetSet,
)
from airflow_dq_agent.contracts.fingerprints import (
    canonical_fingerprint,
    report_payload_fingerprint,
)
from airflow_dq_agent.contracts.models import CheckStatus, NonExecutablePlanItem
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.evals import evaluate_plan, evaluate_proposal
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.admission import create_apply_admission
from airflow_dq_agent.planning.integrity import plan_payload_fingerprint, verify_executable_params
from airflow_dq_agent.quality.registry import CHECK_SPECS, CheckPolicy, CheckSpec, get_check_spec

_HEX_IDENTIFIER = re.compile(r"\b[0-9a-fA-F]{32,}\b")


class _TargetSets:
    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, **_: object) -> TargetSet:
        return TargetSet(count=5, fingerprint="targets:orders-null-v1")


def test_compiler_creates_an_executable_item_from_declared_check_policy() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    candidate = Proposal(
        summary="Quarantine the rows that failed the declared completeness check.",
        root_cause_hypothesis="The source omitted a required total.",
        candidate_actions=[
            CandidateAction(
                action_id="quarantine_nulls",
                evidence=[
                    QualityEvidence(
                        check_id=failed.check_id,
                        contract_id=failed.contract_id,
                    )
                ],
                rationale="Preserve source rows while routing the failed target set for review.",
            )
        ],
        confidence=0.8,
    )

    plan = compile_remediation_plan(report, candidate, target_sets=_TargetSets())

    assert plan.blocked is True  # Other failures were deliberately not proposed in this slice.
    item = plan.items[0]
    assert item.kind == "executable"
    assert item.action_id == "quarantine_nulls"
    assert item.table == "fact_orders"
    assert item.params == {"column": "total_amount", "pk_column": "order_id"}
    assert item.evidence == (
        QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id),
    )
    assert item.target_set == TargetSet(count=5, fingerprint="targets:orders-null-v1")
    assert item.policy_fingerprint
    assert "target_keys" not in plan.model_dump_json()


def test_compiler_blocks_catalogued_but_unreviewed_null_fill_without_target_lookup() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    one_failure_report = report.model_copy(update={"checks": [failed]})

    class NoTargetLookup:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise AssertionError("unreviewed actions must not resolve a target set")

    candidate = Proposal(
        summary="Fill the missing values.",
        root_cause_hypothesis="An unsafe automated fill was requested.",
        candidate_actions=[
            CandidateAction(
                action_id="null_fill",
                evidence=[
                    QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
                ],
                rationale="This catalogued action has no reviewed policy.",
            )
        ],
        confidence=0.1,
    )

    plan = compile_remediation_plan(one_failure_report, candidate, target_sets=NoTargetLookup())

    assert plan.blocked is True
    assert plan.items[0].kind == "non_executable"
    assert plan.blocked_reasons == ["requested action is unsupported by the check policy"]


def test_governed_action_renders_an_executable_compiled_item() -> None:
    item = ExecutablePlanItem(
        item_id="candidate-0",
        action_id="quarantine_nulls",
        table="fact_orders",
        params={"column": "total_amount", "pk_column": "order_id"},
        evidence=[
            QualityEvidence(
                check_id="fact_orders.total_amount.completeness",
                contract_id="warehouse.fact_orders",
            )
        ],
        target_set=TargetSet(count=5, fingerprint="targets:orders-null-v1"),
        policy_fingerprint="policy:orders-null-v1",
    )

    rendered = get_governed_action(item.action_id).render(
        table=item.table, params=item.params, run_id="test-run"
    )

    assert (
        rendered.target_sql
        == 'SELECT t."order_id" FROM "warehouse"."fact_orders" t WHERE t."total_amount" IS NULL ORDER BY t."order_id" LIMIT :row_limit'
    )
    assert rendered.target_params == {"row_limit": DEFAULT_MAX_TARGET_ROWS + 1}
    assert "FOR UPDATE" not in rendered.target_sql
    assert rendered.params["run_id"] == "test-run"


def test_compiler_does_not_treat_error_status_as_executable_evidence() -> None:
    report = seeded_failure_report()
    errored = report.get("fact_orders.total_amount.completeness")
    assert errored is not None
    errored = errored.model_copy(
        update={"status": CheckStatus.ERROR, "n_failed": 0, "sample_failures": []}
    )
    assert not errored.failed
    scoped_report = report.model_copy(update={"checks": [errored]})
    assert scoped_report.failed_count == 0

    candidate = Proposal(
        summary="Quarantine rows for a check that could not be evaluated.",
        root_cause_hypothesis="ERROR is not failed-check Quality Evidence.",
        candidate_actions=[
            CandidateAction(
                action_id="quarantine_nulls",
                evidence=[
                    QualityEvidence(check_id=errored.check_id, contract_id=errored.contract_id)
                ],
                rationale="This check never produced failed-row evidence.",
            )
        ],
        confidence=0.1,
    )

    plan = compile_remediation_plan(scoped_report, candidate, target_sets=_TargetSets())

    assert plan.blocked is True
    assert plan.items[0].kind == "non_executable"
    assert not any(item.kind == "executable" for item in plan.items)


def test_incomplete_suite_cannot_become_apply_ready() -> None:
    failed = seeded_failure_report().get("fact_orders.total_amount.completeness")
    assert failed is not None
    errored = failed.model_copy(
        update={"status": CheckStatus.ERROR, "n_failed": 0, "sample_failures": []}
    )
    candidate = Proposal(
        summary="Quarantine rows from a completed completeness failure.",
        root_cause_hypothesis="A required total was omitted.",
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
    )

    completed = seeded_failure_report().model_copy(update={"checks": [failed]})
    completed_plan = compile_remediation_plan(completed, candidate, target_sets=_TargetSets())
    assert completed.incomplete is False
    assert completed_plan.blocked is False
    assert evaluate_plan(completed_plan).passed is True

    empty = QualitySuiteReport(checks=[], observed_columns={})
    empty = empty.model_copy(update={"fingerprint": report_payload_fingerprint(empty)})
    empty_plan = compile_remediation_plan(
        empty,
        Proposal(
            summary="No checks ran.",
            root_cause_hypothesis="The suite was empty.",
            candidate_actions=[],
            confidence=0.1,
        ),
        target_sets=_TargetSets(),
    )
    assert empty.incomplete is True
    assert empty_plan.blocked is True
    assert evaluate_plan(empty_plan).passed is False
    empty_eval = evaluate_proposal(
        empty,
        Proposal(
            summary="No checks ran.",
            root_cause_hypothesis="The suite was empty.",
            candidate_actions=[],
            confidence=0.1,
        ),
    )
    assert empty_eval.passed is False
    assert "PASS — compile this candidate." not in empty_eval.summary_markdown
    with pytest.raises(PermissionError, match="blocked"):
        create_apply_admission(
            empty_plan,
            evaluate_plan(empty_plan),
            HumanDecision(decision="Approve", actor="approver-1"),
            report=empty,
        )

    mixed = seeded_failure_report().model_copy(update={"checks": [failed, errored]})
    mixed = mixed.model_copy(update={"fingerprint": report_payload_fingerprint(mixed)})
    mixed_plan = compile_remediation_plan(mixed, candidate, target_sets=_TargetSets())
    assert mixed.incomplete is True
    assert mixed_plan.blocked is True
    assert evaluate_plan(mixed_plan).passed is False
    assert not any(item.kind == "executable" for item in mixed_plan.items)
    with pytest.raises(PermissionError, match=r"blocked|incomplete"):
        create_apply_admission(
            mixed_plan,
            evaluate_plan(mixed_plan),
            HumanDecision(decision="Approve", actor="approver-1"),
            report=mixed,
        )


def test_red_dim_product_uniqueness_does_not_block_executable_completeness() -> None:
    report = seeded_failure_report()
    completeness = report.get("fact_orders.total_amount.completeness")
    uniqueness_spec = get_check_spec("dim_product.sku.uniqueness")
    assert completeness is not None
    uniqueness = CheckResult(
        check_id=uniqueness_spec.check_id,
        table=uniqueness_spec.table,
        column=uniqueness_spec.column,
        dimension=uniqueness_spec.dimension,
        status=CheckStatus.FAIL,
        n_failed=2,
        n_total=40,
        message="sku is unique",
        contract_id=uniqueness_spec.contract_id,
        predicate=uniqueness_spec.description,
    )
    scoped_report = report.model_copy(update={"checks": [completeness, uniqueness]})
    candidate = Proposal(
        summary="Remediate the failed completeness and uniqueness checks.",
        root_cause_hypothesis="A required total was omitted and a product sku collided.",
        candidate_actions=[
            CandidateAction(
                action_id=get_check_spec(completeness.check_id).policies[0].action_id,
                evidence=[
                    QualityEvidence(
                        check_id=completeness.check_id, contract_id=completeness.contract_id
                    )
                ],
                rationale="Request the reviewed completeness action.",
            ),
            CandidateAction(
                action_id=uniqueness_spec.policies[0].action_id,
                evidence=[
                    QualityEvidence(
                        check_id=uniqueness.check_id, contract_id=uniqueness.contract_id
                    )
                ],
                rationale="Request the reviewed uniqueness action.",
            ),
        ],
        confidence=0.9,
    )

    plan = compile_remediation_plan(scoped_report, candidate, target_sets=_TargetSets())

    completeness_item = next(
        item
        for item in plan.items
        if any(evidence.check_id == completeness.check_id for evidence in item.evidence)
    )
    uniqueness_item = next(
        item
        for item in plan.items
        if any(evidence.check_id == uniqueness.check_id for evidence in item.evidence)
    )
    assert completeness_item.kind == "executable"
    assert completeness_item.action_id == "quarantine_nulls"
    assert uniqueness_item.kind == "executable"
    assert uniqueness_item.action_id == "no_op_alert"
    assert plan.blocked is False


def test_compiler_refuses_duplicate_action_and_evidence() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    evidence = [QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)]
    duplicate = CandidateAction(
        action_id="quarantine_nulls",
        evidence=evidence,
        rationale="Preserve source rows for review.",
    )
    candidate = Proposal(
        summary="Quarantine the same failed rows twice.",
        root_cause_hypothesis="Duplicate candidate actions must not compile into two inserts.",
        candidate_actions=[duplicate, duplicate],
        confidence=0.9,
    )

    plan = compile_remediation_plan(scoped_report, candidate, target_sets=_TargetSets())

    assert plan.blocked is True
    assert [item.kind for item in plan.items] == ["non_executable", "non_executable"]
    assert not any(item.kind == "executable" for item in plan.items)


def test_verify_executable_params_refuses_duplicate_action_and_evidence() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    plan = compile_remediation_plan(
        scoped_report,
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
    original = plan.items[0]
    assert isinstance(original, ExecutablePlanItem)
    duplicate = original.model_copy(update={"item_id": "candidate-1"})
    items = [original, duplicate]
    tampered = plan.model_copy(
        update={
            "items": items,
            "fingerprint": plan_payload_fingerprint(
                plan_id=plan.plan_id,
                quality_run_id=plan.quality_run_id,
                candidate_fingerprint=plan.candidate_fingerprint,
                policy_fingerprint=plan.policy_fingerprint,
                warehouse_environment_id=plan.warehouse_environment_id,
                items=items,
            ),
        }
    )

    with pytest.raises(PermissionError, match="duplicate"):
        verify_executable_params(tampered, report=scoped_report, refusing="admission")


def test_compiler_refuses_repeated_evidence_across_items_without_target_lookup() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    evidence = QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)

    class NoTargetLookup:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise AssertionError("overlapping actions must not resolve targets")

    plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Quarantine null amounts via overlapping evidence lists.",
            root_cause_hypothesis="A required amount was omitted.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence],
                    rationale="First item.",
                ),
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence, evidence],
                    rationale="Second overlapping item.",
                ),
            ],
            confidence=0.9,
        ),
        target_sets=NoTargetLookup(),
    )

    assert plan.blocked is True
    assert [item.kind for item in plan.items] == ["non_executable", "non_executable"]
    assert plan.blocked_reasons == [
        "overlapping candidate actions share quality evidence",
        "overlapping candidate actions share quality evidence",
    ]
    assert evaluate_plan(plan).passed is False


def test_compiler_refuses_single_item_repeated_evidence_without_target_lookup() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    evidence = QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)

    class NoTargetLookup:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise AssertionError("repeated-evidence action must not resolve targets")

    plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Repeat the same evidence twice inside one action.",
            root_cause_hypothesis="A required amount was omitted.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence, evidence],
                    rationale="Repeated check reference.",
                )
            ],
            confidence=0.9,
        ),
        target_sets=NoTargetLookup(),
    )

    assert plan.blocked is True
    assert [item.kind for item in plan.items] == ["non_executable"]
    assert plan.blocked_reasons == ["candidate action repeats quality evidence"]
    assert evaluate_plan(plan).passed is False


@pytest.mark.parametrize("second_action", ["no_op_alert", "null_fill"])
def test_compiler_refuses_different_actions_citing_same_check(
    second_action: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    spec = get_check_spec(failed.check_id)
    if second_action == "null_fill":
        monkeypatch.setitem(
            TABLE_CONTRACTS,
            failed.table,
            TABLE_CONTRACTS[failed.table].model_copy(update={"allow_null_fill": True}),
        )
        monkeypatch.setitem(
            CHECK_SPECS,
            failed.check_id,
            spec.model_copy(
                update={
                    "policies": [
                        *spec.policies,
                        CheckPolicy(action_id="null_fill", parameters={"fill_value": 0.0}),
                    ]
                }
            ),
        )
    scoped_report = report.model_copy(update={"checks": [failed]})
    evidence = QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)

    class NoTargetLookup:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise AssertionError("overlapping actions must not resolve targets")

    plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Two different actions citing the same failed check.",
            root_cause_hypothesis="A required amount was omitted.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence],
                    rationale="Quarantine null rows.",
                ),
                CandidateAction(
                    action_id=second_action,
                    evidence=[evidence],
                    rationale="Second action on the same check.",
                ),
            ],
            confidence=0.9,
        ),
        target_sets=NoTargetLookup(),
    )

    assert plan.blocked is True
    assert [item.kind for item in plan.items] == ["non_executable", "non_executable"]
    assert plan.blocked_reasons == [
        "overlapping candidate actions share quality evidence",
        "overlapping candidate actions share quality evidence",
    ]


def test_compiler_refuses_partial_evidence_overlap() -> None:
    report = seeded_failure_report()
    first = report.get("fact_orders.total_amount.completeness")
    second = report.get("fact_orders.status.validity")
    assert first is not None and second is not None
    scoped_report = report.model_copy(update={"checks": [first, second]})
    e1 = QualityEvidence(check_id=first.check_id, contract_id=first.contract_id)
    e2 = QualityEvidence(check_id=second.check_id, contract_id=second.contract_id)

    plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Partially overlapping evidence lists.",
            root_cause_hypothesis="Two checks failed on fact_orders.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[e1],
                    rationale="Handle check 1.",
                ),
                CandidateAction(
                    action_id="quarantine_invalids",
                    evidence=[e1, e2],
                    rationale="Cite check 1 again alongside check 2.",
                ),
            ],
            confidence=0.9,
        ),
        target_sets=_TargetSets(),
    )

    assert plan.blocked is True
    assert [item.kind for item in plan.items] == ["non_executable", "non_executable"]
    assert plan.blocked_reasons == [
        "overlapping candidate actions share quality evidence",
        "overlapping candidate actions share quality evidence",
    ]


def test_compiler_refuses_duplicate_controlled_remediation_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = seeded_failure_report()
    primary = report.get("fact_orders.total_amount.completeness")
    assert primary is not None
    alias_id = "fact_orders.total_amount.completeness_alias"
    alias_spec = CheckSpec(
        check_id=alias_id,
        table="fact_orders",
        column="total_amount",
        dimension=primary.dimension,
        description="duplicate completeness rule on total_amount",
        policies=[CheckPolicy(action_id="quarantine_nulls")],
    )
    monkeypatch.setitem(CHECK_SPECS, alias_id, alias_spec)
    alias_result = primary.model_copy(update={"check_id": alias_id})
    scoped_report = report.model_copy(update={"checks": [primary, alias_result]})

    plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Two distinct checks compile to the same controlled quarantine step.",
            root_cause_hypothesis="Duplicate check definitions cover the same column.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(check_id=primary.check_id, contract_id=primary.contract_id)
                    ],
                    rationale="First completeness check.",
                ),
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(check_id=alias_id, contract_id=alias_result.contract_id)
                    ],
                    rationale="Alias completeness check.",
                ),
            ],
            confidence=0.9,
        ),
        target_sets=_TargetSets(),
    )

    assert plan.blocked is True
    assert [item.kind for item in plan.items] == ["non_executable", "non_executable"]
    assert plan.blocked_reasons == [
        "conflicting candidate actions target the same remediation step",
        "conflicting candidate actions target the same remediation step",
    ]
    assert evaluate_plan(plan).passed is False


def test_compiler_refuses_overlapping_target_primary_keys_without_leaking_keys() -> None:
    report = seeded_failure_report()
    nulls = report.get("fact_orders.total_amount.completeness")
    invalids = report.get("fact_orders.status.validity")
    drift = report.get("dim_customer.schema_drift")
    assert nulls is not None and invalids is not None and drift is not None
    scoped_report = report.model_copy(update={"checks": [nulls, invalids, drift]})

    class _KeyAwareTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **kwargs: object) -> TargetSet:
            target_set, _ = self.resolve_with_keys(**kwargs)
            return target_set

        def resolve_with_keys(
            self, *, check_id: str, table: str, **_: object
        ) -> tuple[TargetSet, frozenset[tuple[object, ...]]]:
            by_check: dict[str, list[tuple[object, ...]]] = {
                nulls.check_id: [(9001,), (9999,)],
                invalids.check_id: [(9101,), (9999,)],
                drift.check_id: [],
            }
            rows = by_check[check_id]
            return (
                TargetSet(
                    count=len(rows),
                    fingerprint=canonical_fingerprint({"table": table, "primary_keys": rows}),
                ),
                frozenset(rows),
            )

    plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Quarantine overlapping rows on fact_orders and open a drift ticket.",
            root_cause_hypothesis="Order 9999 failed both checks.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(check_id=nulls.check_id, contract_id=nulls.contract_id)
                    ],
                    rationale="Quarantine null amounts.",
                ),
                CandidateAction(
                    action_id="quarantine_invalids",
                    evidence=[
                        QualityEvidence(
                            check_id=invalids.check_id, contract_id=invalids.contract_id
                        )
                    ],
                    rationale="Quarantine invalid statuses.",
                ),
                CandidateAction(
                    action_id="schema_drift_ticket",
                    evidence=[
                        QualityEvidence(check_id=drift.check_id, contract_id=drift.contract_id)
                    ],
                    rationale="Open a drift ticket.",
                ),
            ],
            confidence=0.9,
        ),
        target_sets=_KeyAwareTargets(),
    )

    assert plan.blocked is True
    assert isinstance(plan.items[0], NonExecutablePlanItem)
    assert isinstance(plan.items[1], NonExecutablePlanItem)
    assert isinstance(plan.items[2], ExecutablePlanItem)
    assert plan.items[0].reason == "overlapping remediation target sets share primary keys"
    assert plan.items[1].reason == "overlapping remediation target sets share primary keys"
    assert plan.blocked_reasons == [
        "overlapping remediation target sets share primary keys",
        "overlapping remediation target sets share primary keys",
    ]
    dumped = _HEX_IDENTIFIER.sub("", plan.model_dump_json())
    assert "9999" not in dumped
    assert "9001" not in dumped
    assert "9101" not in dumped
    assert evaluate_plan(plan).passed is False


def test_compiler_allows_disjoint_same_table_targets_with_key_aware_resolver() -> None:
    report = seeded_failure_report()
    nulls = report.get("fact_orders.total_amount.completeness")
    invalids = report.get("fact_orders.status.validity")
    assert nulls is not None and invalids is not None
    scoped_report = report.model_copy(update={"checks": [nulls, invalids]})

    class _DisjointKeyAwareTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **kwargs: object) -> TargetSet:
            target_set, _ = self.resolve_with_keys(**kwargs)
            return target_set

        def resolve_with_keys(
            self, *, check_id: str, table: str, **_: object
        ) -> tuple[TargetSet, frozenset[tuple[object, ...]]]:
            rows = [(9001,)] if check_id == nulls.check_id else [(9101,)]
            return (
                TargetSet(
                    count=len(rows),
                    fingerprint=canonical_fingerprint({"table": table, "primary_keys": rows}),
                ),
                frozenset(rows),
            )

    plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Disjoint mutating targets on fact_orders for shadow review.",
            root_cause_hypothesis="Distinct orders failed two checks.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(check_id=nulls.check_id, contract_id=nulls.contract_id)
                    ],
                    rationale="Quarantine null amounts.",
                ),
                CandidateAction(
                    action_id="quarantine_invalids",
                    evidence=[
                        QualityEvidence(
                            check_id=invalids.check_id, contract_id=invalids.contract_id
                        )
                    ],
                    rationale="Quarantine invalid statuses.",
                ),
            ],
            confidence=0.9,
        ),
        target_sets=_DisjointKeyAwareTargets(),
    )

    assert plan.blocked is False
    assert [item.kind for item in plan.items] == ["executable", "executable"]
    assert evaluate_plan(plan).passed is True


def test_verify_executable_params_refuses_overlapping_and_repeated_evidence() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    evidence = QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
    base_plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Quarantine failed rows.",
            root_cause_hypothesis="A required value was omitted.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[evidence],
                    rationale="Preserve source rows for review.",
                )
            ],
            confidence=0.9,
        ),
        target_sets=_TargetSets(),
    )
    original = base_plan.items[0]
    assert isinstance(original, ExecutablePlanItem)
    repeated_item = original.model_copy(
        update={"item_id": "candidate-1", "evidence": (evidence, evidence)}
    )

    def _with_items(items: list[ExecutablePlanItem]):
        return base_plan.model_copy(
            update={
                "items": tuple(items),
                "fingerprint": plan_payload_fingerprint(
                    plan_id=base_plan.plan_id,
                    quality_run_id=base_plan.quality_run_id,
                    candidate_fingerprint=base_plan.candidate_fingerprint,
                    policy_fingerprint=base_plan.policy_fingerprint,
                    warehouse_environment_id=base_plan.warehouse_environment_id,
                    items=items,
                ),
            }
        )

    for ordering in ([original, repeated_item], [repeated_item, original]):
        with pytest.raises(
            PermissionError, match="overlapping executable items share quality evidence"
        ):
            verify_executable_params(
                _with_items(ordering), report=scoped_report, refusing="admission"
            )

    with pytest.raises(PermissionError, match="executable item repeats quality evidence"):
        verify_executable_params(
            _with_items([repeated_item]), report=scoped_report, refusing="apply"
        )
