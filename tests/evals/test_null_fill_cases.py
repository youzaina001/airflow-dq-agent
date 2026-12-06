"""Eval harness cases for the opted-in governed null_fill remediation policy."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import date

import polars as pl
import pytest
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.agent import run_proposal_agent
from airflow_dq_agent.contracts.models import (
    CandidateAction,
    CheckResult,
    CheckStatus,
    Dimension,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
)
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS
from airflow_dq_agent.evals import evaluate_proposal
from airflow_dq_agent.quality import run_suite_on_frames
from airflow_dq_agent.quality.registry import CHECK_SPECS, CheckPolicy, CheckSpec, register_check


@pytest.fixture
def opted_in_null_fill_catalog(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    contracts = dict(TABLE_CONTRACTS)
    checks = dict(CHECK_SPECS)
    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)
    from airflow_dq_agent.adoption import register_null_fill_patient_sex

    register_null_fill_patient_sex()
    try:
        yield
    finally:
        TABLE_CONTRACTS.clear()
        TABLE_CONTRACTS.update(contracts)
        CHECK_SPECS.clear()
        CHECK_SPECS.update(checks)


def _patient_report(*, include_nulls: bool) -> QualitySuiteReport:
    sexes = ["M", None, "F", "U", None] if include_nulls else ["M", "U", "F", "U", "U"]
    frame = pl.DataFrame(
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
    return run_suite_on_frames({"dim_patient": frame})


@pytest.mark.eval
def test_null_fill_eval_passes_on_opted_in_failed_completeness(
    opted_in_null_fill_catalog: None,
) -> None:
    report = _patient_report(include_nulls=True)
    proposal = run_proposal_agent(report).proposal
    assert [action.action_id for action in proposal.candidate_actions] == ["null_fill"]

    evaluation = evaluate_proposal(report, proposal)
    assert evaluation.passed is True


@pytest.mark.eval
def test_null_fill_eval_fails_on_green_report(opted_in_null_fill_catalog: None) -> None:
    report = _patient_report(include_nulls=False)
    spurious = Proposal(
        summary="Fill missing sex values on a green report.",
        root_cause_hypothesis="Spurious null_fill request.",
        candidate_actions=[
            CandidateAction(
                action_id="null_fill",
                evidence=[
                    QualityEvidence(
                        check_id="dim_patient.sex.completeness",
                        contract_id="warehouse.dim_patient",
                    )
                ],
                rationale="Requested despite all checks passing.",
            )
        ],
        confidence=0.2,
    )
    evaluation = evaluate_proposal(report, spurious)
    assert evaluation.passed is False
    assert evaluation.get("groundedness").passed is False  # type: ignore[union-attr]
    assert evaluation.get("citation_quality").passed is False  # type: ignore[union-attr]
    assert evaluation.get("check_policy").passed is False  # type: ignore[union-attr]


@pytest.mark.eval
def test_null_fill_eval_fails_on_unrelated_failed_check(opted_in_null_fill_catalog: None) -> None:
    register_check(
        CheckSpec(
            check_id="dim_patient.subject_id.uniqueness",
            table="dim_patient",
            column="subject_id",
            dimension=Dimension.UNIQUENESS,
            description="subject_id is unique",
            business_key=["subject_id"],
            policies=[CheckPolicy(action_id="no_op_alert")],
        )
    )
    report = QualitySuiteReport(
        checks=[
            CheckResult(
                check_id="dim_patient.subject_id.uniqueness",
                table="dim_patient",
                column="subject_id",
                dimension=Dimension.UNIQUENESS,
                status=CheckStatus.FAIL,
                n_failed=2,
                n_total=5,
                message="duplicate subject_id values",
                contract_id="warehouse.dim_patient",
            )
        ]
    )
    candidate = Proposal(
        summary="Attempt null_fill on a uniqueness failure.",
        root_cause_hypothesis="Wrong policy requested.",
        candidate_actions=[
            CandidateAction(
                action_id="null_fill",
                evidence=[
                    QualityEvidence(
                        check_id="dim_patient.subject_id.uniqueness",
                        contract_id="warehouse.dim_patient",
                    )
                ],
                rationale="Unrelated check does not declare null_fill.",
            )
        ],
        confidence=0.2,
    )
    evaluation = evaluate_proposal(report, candidate)
    assert evaluation.passed is False
    assert evaluation.get("check_policy").passed is False  # type: ignore[union-attr]


@pytest.mark.eval
def test_null_fill_eval_fails_on_incomplete_suite(opted_in_null_fill_catalog: None) -> None:
    report = QualitySuiteReport(
        checks=[
            CheckResult(
                check_id="dim_patient.sex.completeness",
                table="dim_patient",
                column="sex",
                dimension=Dimension.COMPLETENESS,
                status=CheckStatus.ERROR,
                n_failed=0,
                n_total=0,
                message="query failed",
                contract_id="warehouse.dim_patient",
            )
        ]
    )
    proposal = run_proposal_agent(report).proposal
    evaluation = evaluate_proposal(report, proposal)
    assert evaluation.passed is False
    assert evaluation.get("suite_completeness").passed is False  # type: ignore[union-attr]


@pytest.mark.eval
def test_null_fill_eval_fails_on_empty_suite(opted_in_null_fill_catalog: None) -> None:
    report = QualitySuiteReport(checks=[])
    proposal = run_proposal_agent(report).proposal
    evaluation = evaluate_proposal(report, proposal)
    assert evaluation.passed is False
    assert evaluation.get("suite_completeness").passed is False  # type: ignore[union-attr]


@pytest.mark.eval
def test_null_fill_eval_rejects_extra_candidate_fields_without_echoing_input(
    opted_in_null_fill_catalog: None,
) -> None:
    report = _patient_report(include_nulls=True)
    secret = "SUBJ-0501-override-value"
    evaluation = evaluate_proposal(
        report,
        {
            "summary": "Fill missing sex.",
            "root_cause_hypothesis": "NULL sex values found.",
            "confidence": 0.9,
            "candidate_actions": [
                {
                    "action_id": "null_fill",
                    "evidence": [
                        {
                            "check_id": "dim_patient.sex.completeness",
                            "contract_id": "warehouse.dim_patient",
                        }
                    ],
                    "rationale": "Try to inject fill_value.",
                    "fill_value": secret,
                }
            ],
        },
    )
    assert evaluation.passed is False
    assert evaluation.get("schema_validity").passed is False  # type: ignore[union-attr]
    assert secret not in json.dumps(evaluation.model_dump(mode="json"))
