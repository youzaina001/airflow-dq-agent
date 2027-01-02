"""Unit tests for the opted-in governed null_fill remediation policy (issues #10, #111)."""

from __future__ import annotations

import importlib.util
import inspect
import json
import re
import sys
import types
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from pydantic import ValidationError
from tests.null_fill_helpers import opt_in_null_fill
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent import action_definitions
from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.agent import run_proposal_agent, safe_proposal_for_xcom
from airflow_dq_agent.cli import main
from airflow_dq_agent.contracts.models import (
    ApprovalReviewItem,
    AuditEvent,
    CandidateAction,
    Dimension,
    EvalReport,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
    RemediationPlan,
    TargetSet,
)
from airflow_dq_agent.contracts.tables import (
    TABLE_CONTRACTS,
    ColumnContract,
    TableContract,
    get_table_contract,
    register_contract,
)
from airflow_dq_agent.evals import evaluate_plan, evaluate_proposal
from airflow_dq_agent.lineage.graph import LINEAGE
from airflow_dq_agent.load import load_registry
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.policy_snapshot import RENDERER_VERSION
from airflow_dq_agent.planning.review import build_approval_review, render_approval_review_body
from airflow_dq_agent.quality import run_suite_on_frames
from airflow_dq_agent.quality.registry import (
    CHECK_SPECS,
    CheckPolicy,
    CheckSpec,
    get_check_spec,
    register_check,
)
from airflow_dq_agent.shadow import render_shadow_review
from airflow_dq_agent.traces import MirrorOutcome, RecordedReport, quality_report_event

REPO = Path(__file__).resolve().parents[2]
EXAMPLE_YAML = REPO / "examples" / "null_fill_patient_sex.yaml"
EXAMPLE_DAG = REPO / "examples" / "dq_null_fill_patient_sex.py"
DEMO_REGISTRY = REPO / "src" / "airflow_dq_agent" / "demo" / "registry.yaml"
DDL = REPO / "src" / "airflow_dq_agent" / "demo" / "ddl.sql"
_HEX_IDENTIFIER = re.compile(r"\b[0-9a-fA-F]{32,}\b")


@pytest.fixture(autouse=True)
def restore_registries() -> Iterator[None]:
    contracts = dict(TABLE_CONTRACTS)
    checks = dict(CHECK_SPECS)
    lineage_edges = list(LINEAGE.edges)
    yield
    TABLE_CONTRACTS.clear()
    TABLE_CONTRACTS.update(contracts)
    CHECK_SPECS.clear()
    CHECK_SPECS.update(checks)
    LINEAGE.edges[:] = lineage_edges


@pytest.fixture
def only_null_fill_patient_sex() -> Iterator[None]:
    from airflow_dq_agent.adoption import register_null_fill_patient_sex

    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    register_null_fill_patient_sex()
    yield


def _patient_frames(*, include_nulls: bool = True) -> dict[str, pl.DataFrame]:
    sexes = ["M", None, "F", "U", None] if include_nulls else ["M", "U", "F", "U", "U"]
    return {
        "dim_patient": pl.DataFrame(
            {
                "patient_sk": [500, 501, 502, 503, 504],
                "subject_id": ["SUBJ-0500", "SUBJ-0501", "SUBJ-0502", "SUBJ-0503", "SUBJ-0504"],
                "site_sk": [1, 1, 2, 2, 1],
                "sex": pl.Series("sex", sexes, dtype=pl.String),
                "birth_year": [1982, 1985, 1979, 1991, 1988],
                "enrolled_on": [
                    date(2025, 1, 10),
                    date(2025, 1, 11),
                    date(2025, 1, 12),
                    date(2025, 1, 13),
                    date(2025, 1, 14),
                ],
            }
        )
    }


def _compile_null_fill_plan() -> tuple[QualitySuiteReport, RemediationPlan, EvalReport]:
    report = run_suite_on_frames(_patient_frames(include_nulls=True))
    proposal = run_proposal_agent(report).proposal
    assert evaluate_proposal(report, proposal).passed

    class _Targets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=2, fingerprint="targets:dim-patient-sex-nulls")

    plan = compile_remediation_plan(report, proposal, target_sets=_Targets())
    assert plan.blocked is False
    evaluation = evaluate_plan(plan)
    assert evaluation.passed is True
    return report, plan, evaluation


def _assert_no_patient_samples(text: str) -> None:
    stripped = _HEX_IDENTIFIER.sub("", text)
    assert "sample_failures" not in stripped
    for marker in ("SUBJ-0500", "SUBJ-0501", "SUBJ-0502", "SUBJ-0503", "SUBJ-0504"):
        assert marker not in stripped
    for pk in ("501", "504"):
        assert not re.search(rf"\b{pk}\b", stripped)


# --- 1. Derivation, validation, and rendering rules ---


def test_null_fill_derives_and_validates_completeness_with_typed_fill_value(
    only_null_fill_patient_sex: None,
) -> None:
    action = get_governed_action("null_fill")
    spec = get_check_spec("dim_patient.sex.completeness")

    assert action.mutates is True
    assert action.mutates_source is True
    assert action.metadata.reversible is False
    assert action.target_membership == "all_failed_rows"

    params = action.derive_params(spec)
    assert params == {"column": "sex", "fill_value": "U"}
    assert action.validate_params("dim_patient", params) == []

    rendered = action.render(table="dim_patient", params=params, run_id="null-fill-run")
    assert (
        rendered.sql
        == 'UPDATE "warehouse"."dim_patient" SET "sex" = :fill_value WHERE "sex" IS NULL'
    )
    assert rendered.params == {"fill_value": "U"}
    assert rendered.target_sql is not None
    assert 'SELECT t."patient_sk" FROM "warehouse"."dim_patient" t' in rendered.target_sql
    assert 'WHERE t."sex" IS NULL ORDER BY t."patient_sk" LIMIT :row_limit' in rendered.target_sql
    assert RENDERER_VERSION == "controlled-renderer-v2"


def test_null_fill_derivation_preserves_json_iso_date_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opt_in_null_fill(monkeypatch, "fact_visits")
    spec = CheckSpec(
        check_id="fact_visits.visit_date.null_fill_date",
        table="fact_visits",
        column="visit_date",
        dimension=Dimension.COMPLETENESS,
        description="visit_date must be present",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": "2025-01-15"})],
    )
    action = get_governed_action("null_fill")
    derived = action.derive_params(spec)
    assert derived == {"column": "visit_date", "fill_value": "2025-01-15"}
    assert isinstance(derived["fill_value"], str)
    rendered = action.render(table="fact_visits", params=derived, run_id="date-run")
    assert rendered.params == {"fill_value": date(2025, 1, 15)}


@pytest.mark.parametrize(
    ("dimension", "extra"),
    [
        (Dimension.VALIDITY, {}),
        (Dimension.UNIQUENESS, {"business_key": ["sex"]}),
        (Dimension.REFERENTIAL_INTEGRITY, {}),
        (Dimension.SCHEMA_DRIFT, {}),
    ],
)
def test_null_fill_rejects_non_completeness_dimensions(
    dimension: Dimension, extra: dict[str, Any]
) -> None:
    column: str | None = "sex"
    if dimension is Dimension.REFERENTIAL_INTEGRITY:
        column = "site_sk"
    elif dimension is Dimension.SCHEMA_DRIFT:
        column = None
    spec = CheckSpec(
        check_id=f"dim_patient.non_completeness.{dimension.value}",
        table="dim_patient",
        column=column,
        dimension=dimension,
        description="non-completeness check cannot opt into null_fill",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": "U"})],
        **extra,
    )
    with pytest.raises(ValueError, match="completeness"):
        get_governed_action("null_fill").derive_params(spec)
    with pytest.raises(ValueError, match="completeness"):
        register_check(spec)
    assert spec.check_id not in CHECK_SPECS


def test_null_fill_validation_rejects_none_dtype_mismatch_disallowed_value_pk_and_composite_pk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opt_in_null_fill(monkeypatch, "dim_patient", "fact_orders")
    action = get_governed_action("null_fill")

    null_errors = action.validate_params("dim_patient", {"column": "sex", "fill_value": None})
    assert null_errors

    bad_float_errors = action.validate_params(
        "fact_orders", {"column": "total_amount", "fill_value": "not-a-float"}
    )
    assert any("float64" in err for err in bad_float_errors)

    bad_utf8_errors = action.validate_params("dim_patient", {"column": "sex", "fill_value": 123})
    assert any("utf8" in err for err in bad_utf8_errors)

    bad_allowed_errors = action.validate_params("dim_patient", {"column": "sex", "fill_value": "X"})
    assert any("allowed_values" in err for err in bad_allowed_errors)

    pk_errors = action.validate_params("dim_patient", {"column": "patient_sk", "fill_value": 999})
    assert any("primary-key" in err for err in pk_errors)

    disallowed_table_errors = action.validate_params(
        "dim_site", {"column": "region", "fill_value": "north"}
    )
    assert any("not allowed on dim_site" in err for err in disallowed_table_errors)

    composite = TABLE_CONTRACTS["dim_patient"].model_copy(
        update={"primary_key": ["patient_sk", "site_sk"], "allow_null_fill": True}
    )
    monkeypatch.setattr(action_definitions, "get_table_contract", lambda _: composite)
    composite_errors = action.validate_params("dim_patient", {"column": "sex", "fill_value": "U"})
    assert any("single-column primary key" in err for err in composite_errors)

    bad_spec = CheckSpec(
        check_id="dim_patient.sex.bad_value",
        table="dim_patient",
        column="sex",
        dimension=Dimension.COMPLETENESS,
        description="invalid fill value must not register",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": "Z"})],
    )
    with pytest.raises(ValueError, match="composite primary key"):
        register_check(bad_spec)
    assert bad_spec.check_id not in CHECK_SPECS


def test_register_check_rejects_disallowed_fill_value_and_pk_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opt_in_null_fill(monkeypatch, "dim_patient")
    bad_allowed = CheckSpec(
        check_id="dim_patient.sex.disallowed_fill",
        table="dim_patient",
        column="sex",
        dimension=Dimension.COMPLETENESS,
        description="disallowed value",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": "INVALID"})],
    )
    with pytest.raises(ValueError, match="allowed_values"):
        register_check(bad_allowed)
    assert bad_allowed.check_id not in CHECK_SPECS

    pk_fill = CheckSpec(
        check_id="dim_patient.patient_sk.pk_fill",
        table="dim_patient",
        column="patient_sk",
        dimension=Dimension.COMPLETENESS,
        description="cannot fill PK column",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": 1})],
    )
    with pytest.raises(ValueError, match="primary-key"):
        register_check(pk_fill)
    assert pk_fill.check_id not in CHECK_SPECS


# --- 2. ActionReviewDetails, ApprovalReview, and Shadow Review ---


def test_describe_review_covers_null_fill_all_actions_and_unregistered_tables() -> None:
    from airflow_dq_agent.action_definitions import ActionReviewDetails

    null_fill = get_governed_action("null_fill")
    details = null_fill.describe_review("dim_patient", {"column": "sex", "fill_value": "U"})
    assert details == ActionReviewDetails(
        column="sex",
        fill_value="U",
        effect_kind="source_update",
        effect="Source UPDATE: sets warehouse.dim_patient.sex from NULL to 'U' in place.",
        reversibility="Not reversible: modifies source rows in place with no automatic undo.",
    )
    assert "quarantine" not in details.effect.lower()
    assert "quarantine" not in details.reversibility.lower()

    synthetic = null_fill.describe_review("synthetic_table", {"column": "code", "fill_value": 0})
    assert synthetic.effect == "Source UPDATE: sets synthetic_table.code from NULL to 0 in place."

    date_details = null_fill.describe_review(
        "fact_visits", {"column": "visit_date", "fill_value": date(2025, 1, 15)}
    )
    assert date_details.fill_value == "2025-01-15"
    assert "'2025-01-15'" in date_details.effect

    missing_value = null_fill.describe_review("dim_patient", {"column": "sex"})
    assert missing_value.fill_value is None

    all_params: dict[str, tuple[str, dict[str, Any], str]] = {
        "no_op_alert": (
            "fact_orders",
            {"check_id": "fact_orders.total_amount.completeness"},
            "none",
        ),
        "schema_drift_ticket": ("dim_customer", {"check_id": "dim_customer.schema_drift"}, "none"),
        "quarantine_nulls": (
            "fact_orders",
            {"column": "total_amount", "pk_column": "order_id"},
            "quarantine_copy",
        ),
        "quarantine_invalids": (
            "fact_orders",
            {
                "check_id": "fact_orders.status.validity",
                "column": "status",
                "pk_column": "order_id",
            },
            "quarantine_copy",
        ),
        "quarantine_orphans": (
            "fact_orders",
            {
                "fk_column": "customer_sk",
                "ref_table": "dim_customer",
                "ref_column": "customer_sk",
                "pk_column": "order_id",
            },
            "quarantine_copy",
        ),
        "dedupe_keep_min_pk": (
            "fact_orders",
            {"business_key": ["customer_sk", "order_ts"], "pk_column": "order_id"},
            "quarantine_copy",
        ),
    }
    for action_id, (table, params, expected_kind) in all_params.items():
        described = get_governed_action(action_id).describe_review(table, params)
        assert described.effect_kind == expected_kind
        assert "{table}" not in described.effect
        assert "{column}" not in described.effect
        assert ":fill_value" not in described.effect
        assert described.reversibility

    flipped_noop = replace(
        get_governed_action("no_op_alert"),
        metadata=get_governed_action("no_op_alert").metadata.model_copy(
            update={"reversible": False}
        ),
    )
    assert "Not reversible" in flipped_noop.describe_review("fact_orders", {}).reversibility


def test_null_fill_approval_review_and_shadow_review_are_honest_and_sample_free(
    only_null_fill_patient_sex: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _report, plan, evaluation = _compile_null_fill_plan()
    review = build_approval_review(plan, evaluation)
    item = review.items[0]

    assert item.action_id == "null_fill"
    assert item.table == "dim_patient"
    assert item.column == "sex"
    assert item.fill_value == "U"
    assert item.effect_kind == "source_update"
    assert item.effect == "Source UPDATE: sets warehouse.dim_patient.sex from NULL to 'U' in place."
    assert (
        item.reversibility
        == "Not reversible: modifies source rows in place with no automatic undo."
    )
    assert item.mutates is True
    assert item.reversible is False
    assert item.target_membership == "all_failed_rows"

    serialized = json.dumps(review.model_dump(mode="json"))
    assert "params" not in serialized
    assert "quarantine" not in serialized.lower()
    _assert_no_patient_samples(serialized)

    with pytest.raises(ValidationError):
        ApprovalReviewItem.model_validate({**item.model_dump(mode="json"), "params": {}})

    body = render_approval_review_body(review)
    assert "null_fill on dim_patient.sex; mutates=yes; reversible=no" in body
    assert (
        "Effect: Source UPDATE: sets warehouse.dim_patient.sex from NULL to 'U' in place." in body
    )
    assert "Fixed fill value: 'U'" in body
    assert (
        "Reversibility: Not reversible: modifies source rows in place with no automatic undo."
        in body
    )
    assert "Quality Evidence: dim_patient.sex.completeness" in body
    assert "Remediation Target Set count=2 fingerprint=targets:dim-patient-sex-nulls" in body
    assert "Target membership: all failing rows" in body
    assert "quarantine" not in body.lower()
    _assert_no_patient_samples(body)

    shadow = render_shadow_review(
        {
            "plan": plan.model_dump(mode="json"),
            "approval_review": review.model_dump(mode="json"),
        }
    )
    assert "Table: warehouse.dim_patient" in shadow
    assert "Failed checks: dim_patient.sex.completeness" in shadow
    assert (
        "Proposed effect: Source UPDATE: sets warehouse.dim_patient.sex from NULL to 'U' in place."
        in shadow
    )
    assert "Exact target count: 2" in shadow
    assert "Risk: low" in shadow
    assert (
        "Reversibility: not reversible "
        "(Not reversible: modifies source rows in place with no automatic undo.)" in shadow
    )
    assert "This plan proposes an in-place source UPDATE; no source rows were changed." in shadow
    assert "{table}" not in shadow
    assert "{column}" not in shadow
    assert ":fill_value" not in shadow
    assert "quarantine" not in shadow.lower()
    _assert_no_patient_samples(shadow)

    # Fingerprint changes when fill_value changes.
    changed_item = plan.items[0].model_copy(  # type: ignore[union-attr]
        update={"params": {"column": "sex", "fill_value": "F"}}
    )
    changed_plan = plan.model_copy(update={"items": (changed_item,)})
    changed_review = build_approval_review(changed_plan, evaluation)
    assert changed_review.items[0].fill_value == "F"
    assert changed_review.fingerprint != review.fingerprint

    # Fingerprint changes when reversible flips.
    action = get_governed_action("null_fill")
    flipped_action = replace(
        action, metadata=action.metadata.model_copy(update={"reversible": True})
    )
    monkeypatch.setattr(
        "airflow_dq_agent.planning.review.get_governed_action",
        lambda action_id: (
            flipped_action if action_id == "null_fill" else get_governed_action(action_id)
        ),
    )
    flipped_review = build_approval_review(plan, evaluation)
    assert flipped_review.items[0].reversible is True
    assert flipped_review.items[0].reversibility == "Reversible: source updates can be undone."
    assert "quarantine" not in flipped_review.items[0].reversibility.lower()
    assert flipped_review.fingerprint != review.fingerprint


def test_shadow_review_handles_mixed_source_update_and_quarantine_and_legacy_items(
    only_null_fill_patient_sex: None,
) -> None:
    register_contract(
        TableContract(
            table="ext_invoice",
            grain="one row per invoice_id",
            description="Invoice table.",
            primary_key=["invoice_id"],
            columns=[
                ColumnContract(name="invoice_id", dtype="int64", unique=True),
                ColumnContract(name="amount", dtype="float64", nullable=True),
            ],
        )
    )
    register_check(
        CheckSpec(
            check_id="ext_invoice.amount.completeness",
            table="ext_invoice",
            column="amount",
            dimension=Dimension.COMPLETENESS,
            description="amount must be present",
            policies=[CheckPolicy(action_id="quarantine_nulls")],
        )
    )
    frames = {
        **_patient_frames(include_nulls=True),
        "ext_invoice": pl.DataFrame({"invoice_id": [1, 2], "amount": [10.0, None]}),
    }
    report = run_suite_on_frames(frames)
    proposal = run_proposal_agent(report).proposal

    class _Targets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, *, action_id: str, **_: object) -> TargetSet:
            return TargetSet(count=1, fingerprint=f"targets:{action_id}")

    plan = compile_remediation_plan(report, proposal, target_sets=_Targets())
    evaluation = evaluate_plan(plan)
    review = build_approval_review(plan, evaluation)
    mixed_shadow = render_shadow_review(
        {
            "plan": plan.model_dump(mode="json"),
            "approval_review": review.model_dump(mode="json"),
        }
    )
    assert "both an in-place source UPDATE and quarantine copies" in mixed_shadow

    # Legacy item without effect/reversibility strings still renders cleanly.
    stripped_items = [
        item.model_copy(update={"effect": "", "reversibility": ""}) for item in review.items
    ]
    legacy_review = review.model_copy(update={"items": stripped_items})
    legacy_body = render_approval_review_body(legacy_review)
    assert "Effect:" not in legacy_body
    assert "Reversibility:" not in legacy_body
    legacy_shadow = render_shadow_review(
        {
            "plan": plan.model_dump(mode="json"),
            "approval_review": legacy_review.model_dump(mode="json"),
        }
    )
    assert "Reversibility: not reversible\n" in legacy_shadow


# --- 3. Candidate isolation and default quarantine-only guardrails ---


def test_null_fill_candidate_isolation_rejects_extra_fields_and_strips_prose(
    only_null_fill_patient_sex: None,
) -> None:
    report = run_suite_on_frames(_patient_frames(include_nulls=True))
    with pytest.raises(ValidationError):
        CandidateAction.model_validate(
            {
                "action_id": "null_fill",
                "evidence": [
                    {
                        "check_id": "dim_patient.sex.completeness",
                        "contract_id": "warehouse.dim_patient",
                    }
                ],
                "rationale": "Fill nulls.",
                "fill_value": "F",
            }
        )
    untrusted = Proposal(
        summary="Row SUBJ-0501 had NULL sex; fill with F!",
        root_cause_hypothesis="Subject 501 omitted sex in feed.",
        candidate_actions=[
            CandidateAction(
                action_id="null_fill",
                evidence=[
                    QualityEvidence(
                        check_id="dim_patient.sex.completeness",
                        contract_id="warehouse.dim_patient",
                    )
                ],
                rationale="Set SUBJ-0501 sex='F' via UPDATE warehouse.dim_patient",
            )
        ],
        do_not_apply_reasons=["contains SUBJ-0504"],
        confidence=0.9,
    )
    sanitized = safe_proposal_for_xcom(report, untrusted)
    dumped = json.dumps(sanitized)
    _assert_no_patient_samples(dumped)
    assert "SET" not in dumped
    assert sanitized["candidate_actions"][0]["action_id"] == "null_fill"


def test_default_demo_and_ddl_stay_quarantine_only() -> None:
    assert "null_fill" not in DEMO_REGISTRY.read_text(encoding="utf-8")
    assert "GRANT UPDATE" not in DDL.read_text(encoding="utf-8")
    assert all(contract.allow_null_fill is False for contract in TABLE_CONTRACTS.values())
    spec = get_check_spec("dim_patient.sex.completeness")
    assert [policy.action_id for policy in spec.policies] == ["quarantine_nulls"]


def test_null_fill_fails_closed_by_default_on_demo_and_custom_tables() -> None:
    default_contract = TableContract(
        table="ext_patient_opt_out",
        grain="one row per patient_sk",
        description="Custom table without null_fill opt-in.",
        primary_key=["patient_sk"],
        columns=[
            ColumnContract(name="patient_sk", dtype="int64", unique=True),
            ColumnContract(name="sex", dtype="utf8", nullable=True, allowed_values=["M", "F", "U"]),
        ],
    )
    assert default_contract.allow_null_fill is False

    action = get_governed_action("null_fill")
    demo_errors = action.validate_params(
        "fact_orders", {"column": "total_amount", "fill_value": 0.0}
    )
    assert any("not allowed on fact_orders" in err for err in demo_errors), demo_errors

    register_contract(default_contract)
    closed_spec = CheckSpec(
        check_id="ext_patient_opt_out.sex.completeness",
        table="ext_patient_opt_out",
        column="sex",
        dimension=Dimension.COMPLETENESS,
        description="sex must be present",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": "U"})],
    )
    with pytest.raises(ValueError, match="not allowed on ext_patient_opt_out"):
        register_check(closed_spec)
    assert closed_spec.check_id not in CHECK_SPECS

    opt_in_contract = TableContract(
        table="ext_patient_opt_in",
        grain="one row per patient_sk",
        description="Custom table with explicit null_fill opt-in.",
        primary_key=["patient_sk"],
        allow_null_fill=True,
        columns=[
            ColumnContract(name="patient_sk", dtype="int64", unique=True),
            ColumnContract(name="sex", dtype="utf8", nullable=True, allowed_values=["M", "F", "U"]),
        ],
    )
    register_contract(opt_in_contract)
    opt_in_spec = CheckSpec(
        check_id="ext_patient_opt_in.sex.completeness",
        table="ext_patient_opt_in",
        column="sex",
        dimension=Dimension.COMPLETENESS,
        description="sex must be present",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": "U"})],
    )
    register_check(opt_in_spec)

    report = run_suite_on_frames(
        {
            "ext_patient_opt_in": pl.DataFrame(
                {
                    "patient_sk": [1, 2],
                    "sex": pl.Series("sex", ["M", None], dtype=pl.String),
                }
            )
        }
    )
    failed = report.get("ext_patient_opt_in.sex.completeness")
    assert failed is not None
    scoped = report.model_copy(update={"checks": [failed]})
    candidate = Proposal(
        summary="Fill NULL sex with 'U'.",
        root_cause_hypothesis="sex was omitted for row 2.",
        candidate_actions=[
            CandidateAction(
                action_id="null_fill",
                evidence=[
                    QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
                ],
                rationale="Approved opt-in null_fill policy.",
            )
        ],
        confidence=0.95,
    )

    class _Targets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=1, fingerprint="targets:ext-patient-opt-in")

    assert evaluate_proposal(scoped, candidate).passed is True
    plan = compile_remediation_plan(scoped, candidate, target_sets=_Targets())
    assert plan.blocked is False
    assert evaluate_plan(plan).passed is True

    # Policy drift: withdrawing allow_null_fill must fail closed across eval, compile, and re-eval.
    TABLE_CONTRACTS["ext_patient_opt_in"] = opt_in_contract.model_copy(
        update={"allow_null_fill": False}
    )
    drifted_eval = evaluate_proposal(scoped, candidate)
    assert drifted_eval.passed is False
    check_policy_score = drifted_eval.get("check_policy")
    assert check_policy_score is not None and check_policy_score.score == 0.0

    class _NoLookup:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise AssertionError("withdrawn allow_null_fill must block before target lookup")

    blocked_plan = compile_remediation_plan(scoped, candidate, target_sets=_NoLookup())
    assert blocked_plan.blocked is True
    snapshot_score = evaluate_plan(plan).get("policy_snapshot")
    assert snapshot_score is not None and snapshot_score.score == 0.0


@pytest.mark.parametrize("raw_value", ["1", "true", "yes", "on", "false", 1, 0])
def test_table_contract_allow_null_fill_requires_strict_bool(
    raw_value: object, tmp_path: Path
) -> None:
    with pytest.raises(ValidationError):
        TableContract(
            table="ext_coercion_guard",
            grain="one row per id",
            description="Strict boolean opt-in guard.",
            primary_key=["id"],
            allow_null_fill=raw_value,  # type: ignore[arg-type]
            columns=[
                ColumnContract(name="id", dtype="int64", unique=True),
                ColumnContract(name="sex", dtype="utf8", nullable=True),
            ],
        )

    yaml_value = f'"{raw_value}"' if isinstance(raw_value, str) else repr(raw_value)
    bad_yaml = tmp_path / "lax-bool.yaml"
    bad_yaml.write_text(
        f"""\
tables:
  - table: ext_coercion_guard
    grain: one row per id
    description: Reject lax YAML bool coercion on allow_null_fill.
    primary_key: [id]
    allow_null_fill: {yaml_value}
    columns:
      - name: id
        dtype: int64
        unique: true
      - name: sex
        dtype: utf8
        nullable: true
""",
        encoding="utf-8",
    )
    saved_contracts = dict(TABLE_CONTRACTS)
    with pytest.raises(ValueError, match="allow_null_fill"):
        load_registry(bad_yaml)
    assert saved_contracts == TABLE_CONTRACTS


@pytest.mark.parametrize(
    ("spelling", "expected"),
    [("true", True), ("yes", True), ("on", True), ("false", False), ("no", False), ("off", False)],
)
def test_allow_null_fill_accepts_unquoted_yaml_booleans(
    spelling: str, expected: bool, tmp_path: Path
) -> None:
    registry = tmp_path / "boolean.yaml"
    registry.write_text(
        f"""tables:
  - table: ext_flags
    grain: one row per id
    description: YAML boolean opt-in
    primary_key: [id]
    columns: [{{name: id, dtype: int64}}]
    allow_null_fill: {spelling}
"""
    )
    load_registry(registry)
    assert get_table_contract("ext_flags").allow_null_fill is expected


def test_table_contract_forbids_unknown_fields_and_typo_keys(tmp_path: Path) -> None:
    with pytest.raises(ValidationError, match="allow_null_fil"):
        TableContract(
            table="ext_typo_guard",
            grain="one row per id",
            description="Reject unknown TableContract fields.",
            primary_key=["id"],
            allow_null_fil=True,  # type: ignore[call-arg]
            columns=[ColumnContract(name="id", dtype="int64", unique=True)],
        )

    typo_yaml = tmp_path / "typo-opt-in.yaml"
    typo_yaml.write_text(
        """\
tables:
  - table: ext_typo_guard
    grain: one row per id
    description: Reject allow_null_fil typo instead of ignoring it.
    primary_key: [id]
    allow_null_fil: true
    columns:
      - name: id
        dtype: int64
        unique: true
""",
        encoding="utf-8",
    )
    saved_contracts = dict(TABLE_CONTRACTS)
    with pytest.raises(ValueError, match="allow_null_fil"):
        load_registry(typo_yaml)
    assert saved_contracts == TABLE_CONTRACTS


# --- 4. Opted-in helpers, YAML example, CLI shadow, and Airflow DAG ---


def test_register_null_fill_patient_sex_is_idempotent_and_refuses_policy_conflict() -> None:
    from airflow_dq_agent.adoption import (
        NULL_FILL_PATIENT_CHECK_ID,
        NULL_FILL_PATIENT_TABLE,
        NULL_FILL_PATIENT_VALUE,
        register_null_fill_patient_sex,
    )

    # Demo is registered by conftest with quarantine_nulls; opting in without clearing fails loudly.
    with pytest.raises(ValueError, match="different Check Policy"):
        register_null_fill_patient_sex()

    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    register_null_fill_patient_sex()
    register_null_fill_patient_sex()

    contract = get_table_contract(NULL_FILL_PATIENT_TABLE)
    assert contract.allow_null_fill is True
    assert contract.primary_key == ["patient_sk"]
    assert contract.column("sex").nullable is True
    assert contract.column("sex").allowed_values == ["M", "F", "U"]
    spec = get_check_spec(NULL_FILL_PATIENT_CHECK_ID)
    assert spec.dimension is Dimension.COMPLETENESS
    assert spec.policies == [
        CheckPolicy(action_id="null_fill", parameters={"fill_value": NULL_FILL_PATIENT_VALUE})
    ]

    TABLE_CONTRACTS[NULL_FILL_PATIENT_TABLE] = contract.model_copy(
        update={"allow_null_fill": False}
    )
    CHECK_SPECS.clear()
    with pytest.raises(ValueError, match="allow_null_fill=False"):
        register_null_fill_patient_sex()


@pytest.mark.parametrize(
    ("fill_value", "refusal"), [("U", "incompatible CheckSpec"), ("F", "different Check Policy")]
)
def test_refused_patient_adoption_preserves_both_registries(
    only_null_fill_patient_sex: None, fill_value: str, refusal: str
) -> None:
    from airflow_dq_agent.adoption import NULL_FILL_PATIENT_CHECK_ID, register_null_fill_patient_sex

    contract = TABLE_CONTRACTS.pop("dim_patient").model_copy(update={"table": "other_patient"})
    CHECK_SPECS.clear()
    register_contract(contract)
    register_check(
        CheckSpec(
            check_id=NULL_FILL_PATIENT_CHECK_ID,
            table=contract.table,
            column="sex",
            dimension=Dimension.COMPLETENESS,
            description="Reserved ID on another table",
            policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": fill_value})],
        )
    )
    contracts, checks = dict(TABLE_CONTRACTS), dict(CHECK_SPECS)

    with pytest.raises(ValueError, match=refusal):
        register_null_fill_patient_sex()
    assert contracts == TABLE_CONTRACTS
    assert checks == CHECK_SPECS


def test_invalid_patient_policy_rolls_back_new_opt_in(monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow_dq_agent import adoption

    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    monkeypatch.setattr(adoption, "NULL_FILL_PATIENT_VALUE", "Z")
    with pytest.raises(ValueError, match="allowed_values"):
        adoption.register_null_fill_patient_sex()
    assert not TABLE_CONTRACTS
    assert not CHECK_SPECS


def test_patient_adoption_reraises_lookup_errors_without_leaving_a_check(
    only_null_fill_patient_sex: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_dq_agent.adoption import register_null_fill_patient_sex

    def unavailable_action(action_id: str) -> None:
        raise RuntimeError(f"cannot load {action_id}")

    contract = get_table_contract("dim_patient")
    CHECK_SPECS.clear()
    monkeypatch.setattr(action_definitions, "get_governed_action", unavailable_action)
    with pytest.raises(RuntimeError, match="cannot load null_fill"):
        register_null_fill_patient_sex()
    assert get_table_contract("dim_patient") is contract
    assert not CHECK_SPECS


@pytest.mark.parametrize(
    ("updates", "expected_fields"),
    [
        ({"grain": "different"}, "grain"),
        ({"description": "different"}, "description"),
        ({"grain": "different", "description": "other"}, "grain, description"),
    ],
)
def test_patient_adoption_rejects_contract_metadata_drift(
    only_null_fill_patient_sex: None, updates: dict[str, str], expected_fields: str
) -> None:
    from airflow_dq_agent.adoption import register_null_fill_patient_sex

    contract = get_table_contract("dim_patient").model_copy(update=updates)
    TABLE_CONTRACTS[contract.table] = contract
    CHECK_SPECS.clear()
    with pytest.raises(
        ValueError,
        match=rf"incompatible TableContract \(differing fields: {re.escape(expected_fields)}\)",
    ):
        register_null_fill_patient_sex()
    assert get_table_contract(contract.table) is contract
    assert not CHECK_SPECS


def test_register_null_fill_patient_sex_refuses_wrong_schema_and_shape() -> None:
    from airflow_dq_agent.adoption import (
        NULL_FILL_PATIENT_CHECK_ID,
        NULL_FILL_PATIENT_TABLE,
        NULL_FILL_PATIENT_VALUE,
        register_null_fill_patient_sex,
    )

    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    load_registry(EXAMPLE_YAML)
    register_null_fill_patient_sex()

    expected_contract = get_table_contract(NULL_FILL_PATIENT_TABLE)

    # Wrong schema_name pre-registered (even with matching check policy) must raise.
    TABLE_CONTRACTS[NULL_FILL_PATIENT_TABLE] = expected_contract.model_copy(
        update={"schema_name": "other"}
    )
    with pytest.raises(ValueError, match=r"incompatible TableContract.*other\.dim_patient"):
        register_null_fill_patient_sex()

    # Altered column allowed_values must raise.
    altered_columns = [
        col.model_copy(update={"allowed_values": ["M", "F"]}) if col.name == "sex" else col
        for col in expected_contract.columns
    ]
    TABLE_CONTRACTS[NULL_FILL_PATIENT_TABLE] = expected_contract.model_copy(
        update={"columns": altered_columns}
    )
    with pytest.raises(ValueError, match="incompatible TableContract"):
        register_null_fill_patient_sex()

    # Matching contract but pre-registered CheckSpec on a wrong column must raise.
    TABLE_CONTRACTS[NULL_FILL_PATIENT_TABLE] = expected_contract
    CHECK_SPECS.clear()
    CHECK_SPECS[NULL_FILL_PATIENT_CHECK_ID] = CheckSpec(
        check_id=NULL_FILL_PATIENT_CHECK_ID,
        table=NULL_FILL_PATIENT_TABLE,
        column="subject_id",
        dimension=Dimension.COMPLETENESS,
        description="wrong column",
        policies=[
            CheckPolicy(action_id="null_fill", parameters={"fill_value": NULL_FILL_PATIENT_VALUE})
        ],
    )
    with pytest.raises(ValueError, match="incompatible CheckSpec"):
        register_null_fill_patient_sex()


def test_example_yaml_loads_and_runs_shadow_cli(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    load_registry(EXAMPLE_YAML)
    spec = get_check_spec("dim_patient.sex.completeness")
    assert spec.policies == [CheckPolicy(action_id="null_fill", parameters={"fill_value": "U"})]

    use_settings_without_dotenv(monkeypatch)
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("TRACE_POSTGRES", "true")
    monkeypatch.setenv("READ_DSN", "postgresql+psycopg://dq_read_login:r@localhost:5433/warehouse")
    monkeypatch.setenv(
        "AUDIT_DSN", "postgresql+psycopg://dq_audit_login:a@localhost:5433/warehouse"
    )
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)

    events: list[AuditEvent] = []

    class _FakeEngine:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

        def dispose(self) -> None:
            return None

    class _Trail:
        def record_report(self, item: QualitySuiteReport) -> RecordedReport:
            event = quality_report_event(item)
            events.append(event)
            return RecordedReport(
                report=item.model_copy(update={"audit_event_id": event.event_id}),
                event=event,
                mirror=MirrorOutcome(ok=True),
            )

        def append(self, event: AuditEvent) -> MirrorOutcome:
            events.append(event)
            return MirrorOutcome(ok=True)

    class _Targets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def __init__(self, **_: object) -> None:
            pass

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=2, fingerprint="targets:dim-patient-sex-nulls")

    monkeypatch.setattr("airflow_dq_agent.cli.make_engine", _FakeEngine)
    monkeypatch.setattr(
        "airflow_dq_agent.cli.read_quality_suite",
        lambda _engine: run_suite_on_frames(_patient_frames(include_nulls=True)),
    )
    monkeypatch.setattr("airflow_dq_agent.cli.audit_trail_for_settings", lambda _s: _Trail())
    monkeypatch.setattr("airflow_dq_agent.cli.PostgresTargetSetResolver", _Targets)

    assert main(["shadow", "--registry", str(EXAMPLE_YAML)]) == 1
    output = capsys.readouterr().out
    assert "Table: warehouse.dim_patient" in output
    assert (
        "Proposed effect: Source UPDATE: sets warehouse.dim_patient.sex from NULL to 'U' in place."
        in output
    )
    assert "Reversibility: not reversible" in output
    assert "This plan proposes an in-place source UPDATE; no source rows were changed." in output
    assert "quarantine" not in output.lower()
    _assert_no_patient_samples(output)
    assert [event.kind for event in events] == [
        "quality_report",
        "candidate_proposal",
        "plan_compiled",
        "evaluation",
        "approval_review",
    ]


def _load_null_fill_dag(
    monkeypatch: pytest.MonkeyPatch,
    *,
    apply_mode: str = "hitl",
    module_name: str = "dq_null_fill_patient_sex_under_test",
) -> tuple[
    types.ModuleType,
    dict[str, Callable[..., Any]],
    list[dict[str, Any]],
    frozenset[tuple[str, str]],
]:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.delenv("REGISTRY_PATH", raising=False)
    monkeypatch.setenv("WAREHOUSE_DSN", "postgresql+psycopg://dq:dq@localhost:5433/warehouse")
    monkeypatch.setenv(
        "READ_DSN", "postgresql+psycopg://dq_read_login:read@localhost:5433/warehouse"
    )
    monkeypatch.setenv(
        "AUDIT_DSN", "postgresql+psycopg://dq_audit_login:audit@localhost:5433/warehouse"
    )
    monkeypatch.setenv(
        "APPLY_DSN",
        "postgresql+psycopg://dq_null_fill_apply_login:apply@localhost:5433/warehouse",
    )
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setenv("APPLY_MODE", apply_mode)
    monkeypatch.setenv("HITL_APPROVER_IDS", "1")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)

    exceptions_module = types.ModuleType("airflow.exceptions")

    class AirflowSkipException(Exception):
        pass

    class AirflowFailException(Exception):
        pass

    exceptions_module.AirflowSkipException = AirflowSkipException
    exceptions_module.AirflowFailException = AirflowFailException
    sdk_module = types.ModuleType("airflow.sdk")
    tasks: dict[str, Callable[..., Any]] = {}
    edges: set[tuple[str, str]] = set()

    def _task_id(node: object) -> str | None:
        task_id = getattr(node, "task_id", None)
        return task_id if isinstance(task_id, str) else None

    class _XComRef:
        def __init__(self, name: str) -> None:
            self.task_id = name
            self.__name__ = name

        def __call__(self, *args: Any, **kwargs: Any) -> _XComRef:
            for value in (*args, *kwargs.values()):
                upstream = _task_id(value)
                if upstream is not None:
                    edges.add((upstream, self.task_id))
            return self

        def __rshift__(self, other: object) -> object:
            downstream = _task_id(other)
            if downstream is not None:
                edges.add((self.task_id, downstream))
            return other

    def _stub_dag(
        *_args: Any, **_kwargs: Any
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def wrap(fn: Callable[..., Any]) -> Callable[..., Any]:
            return fn

        return wrap

    def _stub_task(
        fn: Callable[..., Any] | None = None, **_kwargs: Any
    ) -> Callable[..., Any] | Callable[[Callable[..., Any]], Callable[..., Any]]:
        def register(candidate: Callable[..., Any]) -> Callable[..., Any]:
            tasks[candidate.__name__] = candidate
            return _XComRef(candidate.__name__)

        return register if fn is None else register(fn)

    sdk_module.dag = _stub_dag
    sdk_module.task = _stub_task
    monkeypatch.setitem(sys.modules, "airflow", types.ModuleType("airflow"))
    monkeypatch.setitem(sys.modules, "airflow.exceptions", exceptions_module)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk_module)

    operator_kwargs: list[dict[str, Any]] = []

    class _FakeApproval:
        def __init__(self, **kwargs: Any) -> None:
            operator_kwargs.append(kwargs)
            task_id = kwargs["task_id"]
            self.task_id = task_id
            self.output = _XComRef(task_id)

        def __rshift__(self, other: object) -> object:
            return other

    import airflow_dq_agent.airflow_hitl as hitl

    monkeypatch.setattr(hitl, "AuditedApprovalOperator", _FakeApproval)

    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    sys.modules.pop(module_name, None)
    spec = importlib.util.spec_from_file_location(module_name, EXAMPLE_DAG)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, tasks, operator_kwargs, frozenset(edges)


def test_null_fill_example_dag_topology_hitl_config_and_apply_mode_off_skips(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = EXAMPLE_DAG.read_text(encoding="utf-8")
    assert "register_null_fill_patient_sex()" in source
    assert "if settings.registry_path is None:" in source
    assert 'dag_id="dq_null_fill_patient_sex"' in source
    assert "execution_timeout=_HITL_TIMEOUT" in source
    assert "response_timeout=" not in source
    assert "assigned_users=" not in source
    decorator_block = source[: source.index("def apply_after_admission_task")]
    apply_decorator = decorator_block[decorator_block.rfind("@task") :]
    assert "retries=2" in apply_decorator
    assert "retry_delay=timedelta(seconds=5)" in apply_decorator

    module, tasks, operator_kwargs, edges = _load_null_fill_dag(monkeypatch, apply_mode="hitl")
    assert operator_kwargs[0]["subject"] == "Approve governed DQ null_fill source UPDATE plan"
    assert operator_kwargs[0]["audit_dsn"] == module.settings.audit_dsn
    assert "read_dsn" in inspect.getsource(tasks["run_suite_task"])
    assert "audit_dsn" in inspect.getsource(tasks["admit_apply_task"])
    assert "apply_dsn" in inspect.getsource(tasks["apply_after_admission_task"])
    assert ("require_approval", "approve_remediation_plan") in edges
    assert ("approve_remediation_plan", "admit_apply_task") in edges
    assert ("admit_apply_task", "apply_after_admission_task") in edges

    off_module, off_tasks, _, _ = _load_null_fill_dag(
        monkeypatch, apply_mode="off", module_name="dq_null_fill_patient_sex_off"
    )
    skip_exc = sys.modules["airflow.exceptions"].AirflowSkipException
    with pytest.raises(skip_exc):
        off_tasks["require_approval"]({})
    with pytest.raises(skip_exc):
        off_tasks["admit_apply_task"]({}, {}, {})
    with pytest.raises(skip_exc):
        off_tasks["apply_after_admission_task"]({}, {}, {})
    assert off_module.settings.apply_mode == "off"


@pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf")])
def test_null_fill_rejects_non_finite_floats(
    bad_value: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    opt_in_null_fill(monkeypatch, "fact_orders")
    action = get_governed_action("null_fill")
    errors = action.validate_params(
        "fact_orders", {"column": "total_amount", "fill_value": bad_value}
    )
    assert any("finite" in err for err in errors)
    spec = CheckSpec(
        check_id="fact_orders.total_amount.non_finite",
        table="fact_orders",
        column="total_amount",
        dimension=Dimension.COMPLETENESS,
        description="non-finite fill_value must not register",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": bad_value})],
    )
    with pytest.raises(ValueError, match="finite"):
        register_check(spec)
    assert spec.check_id not in CHECK_SPECS


def test_null_fill_normalizes_unquoted_yaml_date_and_datetime_for_xcom_roundtrip(
    tmp_path: Path,
) -> None:
    from airflow_dq_agent.planning.integrity import verify_executable_params

    # Unquoted YAML date loads via yaml.safe_load as datetime.date; must normalize to ISO str.
    yaml_path = tmp_path / "visits.yaml"
    yaml_path.write_text(
        """
tables:
  - table: fact_visits
    grain: one row per visit_id
    description: Visits.
    primary_key: [visit_id]
    allow_null_fill: true
    columns:
      - name: visit_id
        dtype: int64
        unique: true
      - name: visit_date
        dtype: date
        nullable: true
checks:
  - check_id: fact_visits.visit_date.completeness
    table: fact_visits
    column: visit_date
    dimension: completeness
    description: visit_date must be present
    policies:
      - action_id: null_fill
        parameters:
          fill_value: 2025-01-15
""",
        encoding="utf-8",
    )
    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    load_registry(yaml_path)

    report = run_suite_on_frames(
        {
            "fact_visits": pl.DataFrame(
                {
                    "visit_id": [1, 2],
                    "visit_date": pl.Series("visit_date", [date(2025, 1, 10), None], dtype=pl.Date),
                }
            )
        }
    )
    proposal = run_proposal_agent(report).proposal

    class _Targets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=1, fingerprint="targets:visit-null")

    plan = compile_remediation_plan(report, proposal, target_sets=_Targets())
    assert plan.blocked is False
    roundtripped = RemediationPlan.model_validate(
        json.loads(json.dumps(plan.model_dump(mode="json")))
    )
    assert roundtripped.items[0].params == {"column": "visit_date", "fill_value": "2025-01-15"}  # type: ignore[union-attr]
    verify_executable_params(roundtripped, report=report, refusing="admission")

    # datetime on a date column is still rejected.
    bad_dt_spec = CheckSpec(
        check_id="fact_visits.visit_date.bad_dt",
        table="fact_visits",
        column="visit_date",
        dimension=Dimension.COMPLETENESS,
        description="datetime rejected on date column",
        policies=[
            CheckPolicy(action_id="null_fill", parameters={"fill_value": datetime(2025, 1, 15, 12)})
        ],
    )
    with pytest.raises(ValueError, match="not a datetime"):
        get_governed_action("null_fill").derive_params(bad_dt_spec)

    # datetime on a datetime column normalizes to ISO string.
    register_contract(
        TableContract(
            table="fact_orders",
            grain="one row per order_id",
            description="Orders.",
            primary_key=["order_id"],
            allow_null_fill=True,
            columns=[
                ColumnContract(name="order_id", dtype="int64", unique=True),
                ColumnContract(name="order_ts", dtype="datetime", nullable=True),
            ],
        )
    )
    dt_spec = CheckSpec(
        check_id="fact_orders.order_ts.completeness",
        table="fact_orders",
        column="order_ts",
        dimension=Dimension.COMPLETENESS,
        description="order_ts must be present",
        policies=[
            CheckPolicy(
                action_id="null_fill", parameters={"fill_value": datetime(2025, 1, 15, 9, 30)}
            )
        ],
    )
    assert get_governed_action("null_fill").derive_params(dt_spec) == {
        "column": "order_ts",
        "fill_value": "2025-01-15T09:30:00",
    }


def test_yaml_and_programmatic_null_fill_policy_snapshot_fingerprints_match() -> None:
    from airflow_dq_agent.adoption import (
        NULL_FILL_PATIENT_CHECK_ID,
        register_null_fill_patient_sex,
    )
    from airflow_dq_agent.planning.policy_snapshot import policy_snapshot_fingerprint

    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    load_registry(EXAMPLE_YAML)
    yaml_fp = policy_snapshot_fingerprint([get_check_spec(NULL_FILL_PATIENT_CHECK_ID)], "null_fill")

    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    register_null_fill_patient_sex()
    py_fp = policy_snapshot_fingerprint([get_check_spec(NULL_FILL_PATIENT_CHECK_ID)], "null_fill")

    assert yaml_fp == py_fp


def test_provision_null_fill_apply_login_never_leaks_password_in_sql_or_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from contextlib import contextmanager

    from sqlalchemy.exc import ProgrammingError

    from airflow_dq_agent import adoption

    secret_pw = "super_secret_null_fill_pw_123456"
    seen_sql: list[str] = []
    disposed = False

    class _Scalar:
        def scalar_one(self) -> str:
            return "warehouse"

    class _FakeConn:
        def execute(self, statement: object, params: object = None) -> _Scalar:
            sql = str(statement)
            seen_sql.append(sql)
            assert secret_pw not in sql
            if "DO $null_fill_roles$" in sql:
                raise ProgrammingError(sql, params or {"password": secret_pw}, Exception(secret_pw))
            return _Scalar()

    class _FakeEngine:
        @contextmanager
        def begin(self) -> Iterator[_FakeConn]:
            yield _FakeConn()

        def dispose(self) -> None:
            nonlocal disposed
            disposed = True

    monkeypatch.setattr(adoption.secrets, "token_hex", lambda _n: secret_pw)
    monkeypatch.setattr(adoption, "make_engine", lambda _dsn: _FakeEngine())

    with pytest.raises(RuntimeError, match="Failed to provision null_fill apply login") as exc_info:
        adoption.provision_null_fill_apply_login(
            "postgresql+psycopg://dq:admin@localhost/warehouse"
        )

    assert secret_pw not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__suppress_context__ is True
    assert disposed is True
    assert any("set_config('dq.null_fill_pw'" in sql for sql in seen_sql)


# --- PR #170 adversarial review findings ---


@pytest.mark.parametrize(
    ("raw_value", "reason"),
    [
        (9007199254740993, "exactly"),
        (2**63 + 1, "exactly"),
        (10**400, "outside the float64 range"),
    ],
)
def test_null_fill_rejects_float_fill_values_the_bind_would_change(
    raw_value: int, reason: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    opt_in_null_fill(monkeypatch, "fact_orders")
    action = get_governed_action("null_fill")
    errors = action.validate_params(
        "fact_orders", {"column": "total_amount", "fill_value": raw_value}
    )
    assert any(reason in err for err in errors), errors
    spec = CheckSpec(
        check_id="fact_orders.total_amount.lossy_fill",
        table="fact_orders",
        column="total_amount",
        dimension=Dimension.COMPLETENESS,
        description="lossy fill_value must not register",
        policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": raw_value})],
    )
    with pytest.raises(ValueError, match=reason):
        register_check(spec)
    assert spec.check_id not in CHECK_SPECS


@pytest.mark.parametrize("raw_value", [2**63, -(2**63) - 1])
def test_null_fill_rejects_int64_fill_values_outside_the_column_range(
    raw_value: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    opt_in_null_fill(monkeypatch, "fact_orders")
    action = get_governed_action("null_fill")
    errors = action.validate_params(
        "fact_orders", {"column": "customer_sk", "fill_value": raw_value}
    )
    assert any("int64 range" in err for err in errors), errors


def test_null_fill_review_shows_the_exact_value_the_update_binds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opt_in_null_fill(monkeypatch, "fact_orders")
    action = get_governed_action("null_fill")
    params = {"column": "total_amount", "fill_value": 3}
    assert action.validate_params("fact_orders", params) == []
    details = action.describe_review("fact_orders", params)
    step = action.render(table="fact_orders", params=params, run_id="run-1")
    assert step.params["fill_value"] == 3.0
    assert isinstance(details.fill_value, float)
    assert details.fill_value == step.params["fill_value"]
    assert repr(step.params["fill_value"]) in details.effect


def test_null_fill_apply_task_refuses_any_login_but_the_dedicated_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module, tasks, _, _ = _load_null_fill_dag(monkeypatch, apply_mode="hitl")
    fail_exc = sys.modules["airflow.exceptions"].AirflowFailException
    applied: list[object] = []
    monkeypatch.setattr(module, "apply_plan", lambda *a, **k: applied.append(a))

    class _Engine:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn
            self.disposed = False

        def dispose(self) -> None:
            self.disposed = True

    engines: list[_Engine] = []

    def _make_engine(dsn: str) -> _Engine:
        engines.append(_Engine(dsn))
        return engines[-1]

    monkeypatch.setattr(module, "make_engine", _make_engine)

    monkeypatch.setattr(module.settings, "apply_dsn", None)
    with pytest.raises(fail_exc, match="APPLY_DSN"):
        tasks["apply_after_admission_task"]({}, {}, {})
    assert engines == []

    from airflow_dq_agent.adoption import NullFillCredentialError

    def _refuse(engine: object) -> None:
        raise NullFillCredentialError("connected as dq, not dq_null_fill_apply_login")

    monkeypatch.setattr(module.settings, "apply_dsn", module.settings.warehouse_dsn)
    monkeypatch.setattr(module, "verify_null_fill_apply_identity", _refuse)
    with pytest.raises(fail_exc, match="dq_null_fill_apply_login"):
        tasks["apply_after_admission_task"]({}, {}, {})
    assert [engine.dsn for engine in engines] == [module.settings.warehouse_dsn]
    assert all(engine.disposed for engine in engines)
    assert applied == []


def test_null_fill_docs_cover_pending_approvals_and_the_required_login() -> None:
    doc = (REPO / "docs" / "null-fill-policy.md").read_text(encoding="utf-8")
    assert "## Upgrading with approvals in progress" in doc
    assert "re-run" in doc.lower() and "fresh review" in doc
    assert "APPLY_DSN" in doc and "dq_null_fill_apply_login" in doc
    assert "disposable" in doc and "TRUNCATE" in doc
    assert "SECURITY DEFINER" in doc and "CREATE on the database" in doc
    assert "`dags/`" in doc and "`traces/`" in doc and "`.env`" in doc
