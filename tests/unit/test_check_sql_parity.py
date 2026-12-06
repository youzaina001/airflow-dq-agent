from dataclasses import replace
from datetime import date, datetime

import polars as pl
import pytest

from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.contracts import (
    CandidateAction,
    Dimension,
    ExecutablePlanItem,
    Proposal,
    QualityEvidence,
    TargetSet,
)
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS, get_table_contract
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.review import build_approval_review, render_approval_review_body
from airflow_dq_agent.quality import run_suite_on_frames
from airflow_dq_agent.quality.registry import get_check_spec
from airflow_dq_agent.shadow import render_shadow_review


def _contracted_frames() -> dict[str, pl.DataFrame]:
    return {
        "dim_customer": pl.DataFrame(
            {
                "customer_sk": [1],
                "customer_nk": ["C1"],
                "email": ["c1@example.test"],
                "country": ["US"],
                "signup_date": [date(2025, 1, 1)],
                "is_active": [True],
            }
        ),
        "dim_product": pl.DataFrame(
            {
                "product_sk": [1],
                "sku": ["S1"],
                "category": ["devices"],
                "unit_price": [1.0],
                "active_flag": [True],
            }
        ),
        "fact_orders": pl.DataFrame(
            {
                "order_id": [1],
                "customer_sk": [1],
                "order_ts": [datetime(2025, 1, 1)],
                "status": ["paid"],
                "total_amount": [1.0],
                "currency": ["USD"],
            }
        ),
        "fact_order_items": pl.DataFrame(
            {
                "order_item_id": [1],
                "order_id": [1],
                "product_sk": [1],
                "qty": [1],
                "unit_price": [1.0],
            }
        ),
        "dim_site": pl.DataFrame(
            {"site_sk": [1], "site_id": ["site1"], "country": ["US"], "region": ["north"]}
        ),
        "dim_patient": pl.DataFrame(
            {
                "patient_sk": [1],
                "subject_id": ["SUBJ1"],
                "site_sk": [1],
                "sex": ["F"],
                "birth_year": [1990],
                "enrolled_on": [date(2025, 1, 1)],
            }
        ),
        "fact_visits": pl.DataFrame(
            {
                "visit_id": [1],
                "patient_sk": [1],
                "visit_code": ["SCR"],
                "window_start": [date(2025, 1, 1)],
                "window_end": [date(2025, 1, 2)],
                "visit_date": [date(2025, 1, 1)],
                "status": ["completed"],
            }
        ),
        "fact_adverse_events": pl.DataFrame(
            {
                "ae_id": [1],
                "patient_sk": [1],
                "term_code": ["AE-HEADACHE"],
                "severity": ["mild"],
                "onset_date": [date(2025, 1, 1)],
                "related_flag": [True],
            }
        ),
    }


def _pk_column(table: str) -> str:
    return get_table_contract(table).primary_key[0]


def _failed_primary_keys(check_id: str, frames: dict[str, pl.DataFrame]) -> set[object]:
    spec = get_check_spec(check_id)
    pk = _pk_column(spec.table)
    from_rows = set(spec.failed_rows(frames)[pk].to_list())
    report = run_suite_on_frames(frames)
    check = report.get(check_id)
    assert check is not None
    from_report = {row[pk] for row in check.sample_failures}
    assert from_report == from_rows
    return from_rows


def _render(check_id: str, action_id: str):
    spec = get_check_spec(check_id)
    action = get_governed_action(action_id)
    return spec, action.render(
        table=spec.table, params=action.derive_params(spec), run_id="parity-run"
    )


def test_completeness_failed_pks_agree_with_shipped_target_predicate() -> None:
    null_order_id = 101
    frames = _contracted_frames()
    frames["fact_orders"] = pl.concat(
        [
            frames["fact_orders"],
            pl.DataFrame(
                {
                    "order_id": [null_order_id],
                    "customer_sk": [1],
                    "order_ts": [datetime(2025, 1, 2)],
                    "status": ["paid"],
                    "total_amount": pl.Series("total_amount", [None], dtype=pl.Float64),
                    "currency": ["USD"],
                }
            ),
        ]
    )
    check_id = "fact_orders.total_amount.completeness"
    assert _failed_primary_keys(check_id, frames) == {null_order_id}

    spec, rendered = _render(check_id, "quarantine_nulls")
    assert spec.quarantine_predicate is not None
    assert spec.column is not None
    assert f"{spec.column} IS NULL" in spec.sample_sql
    assert spec.quarantine_predicate in (rendered.target_sql or "")
    assert spec.quarantine_predicate in rendered.sql


def test_validity_failed_pks_agree_with_shipped_target_predicate() -> None:
    invalid_order_id = 201
    frames = _contracted_frames()
    frames["fact_orders"] = pl.concat(
        [
            frames["fact_orders"],
            pl.DataFrame(
                {
                    "order_id": [invalid_order_id],
                    "customer_sk": [1],
                    "order_ts": [datetime(2025, 1, 2)],
                    "status": ["SHIPPPED"],
                    "total_amount": [1.0],
                    "currency": ["USD"],
                }
            ),
        ]
    )
    check_id = "fact_orders.status.validity"
    assert _failed_primary_keys(check_id, frames) == {invalid_order_id}

    spec, rendered = _render(check_id, "quarantine_invalids")
    assert spec.quarantine_predicate is not None
    assert spec.column is not None
    assert f"{spec.column} NOT IN" in spec.sample_sql
    assert spec.quarantine_predicate in (rendered.target_sql or "")
    assert spec.quarantine_predicate in rendered.sql


def test_email_validity_boundary_failed_primary_keys() -> None:
    invalid_email_pk = 10
    valid_email_pk = 11
    frames = _contracted_frames()
    frames["dim_customer"] = pl.DataFrame(
        {
            "customer_sk": [invalid_email_pk, valid_email_pk],
            "customer_nk": ["C10", "C11"],
            "email": ["not-an-email", "user@example.test"],
            "country": ["US", "US"],
            "signup_date": [date(2025, 1, 1), date(2025, 1, 1)],
            "is_active": [True, True],
        }
    )
    check_id = "dim_customer.email.validity"
    failed = _failed_primary_keys(check_id, frames)
    assert failed == {invalid_email_pk}
    assert valid_email_pk not in failed

    spec, rendered = _render(check_id, "quarantine_invalids")
    assert spec.contains == "@"
    assert spec.quarantine_predicate is not None
    assert "NOT LIKE '%@%'" in spec.sample_sql
    assert spec.quarantine_predicate in (rendered.target_sql or "")


def test_referential_integrity_failed_pks_agree_with_orphan_target_sql() -> None:
    orphan_item_id = 301
    frames = _contracted_frames()
    frames["fact_order_items"] = pl.concat(
        [
            frames["fact_order_items"],
            pl.DataFrame(
                {
                    "order_item_id": [orphan_item_id],
                    "order_id": [1],
                    "product_sk": [999001],
                    "qty": [1],
                    "unit_price": [1.0],
                }
            ),
        ]
    )
    check_id = "fact_order_items.product_sk.referential_integrity"
    assert _failed_primary_keys(check_id, frames) == {orphan_item_id}

    spec, rendered = _render(check_id, "quarantine_orphans")
    target_sql = rendered.target_sql or ""
    assert "LEFT JOIN" in spec.sample_sql
    assert "IS NULL" in spec.sample_sql
    assert "LEFT JOIN" in target_sql
    assert "IS NULL" in target_sql
    assert spec.column is not None
    assert spec.column in spec.sample_sql
    assert spec.column in target_sql


def test_schema_drift_compares_column_names_and_ticket_is_a_noop() -> None:
    extra_column = "shadow_segment"
    frames = _contracted_frames()
    frames["dim_customer"] = frames["dim_customer"].with_columns(pl.lit("x").alias(extra_column))
    check_id = "dim_customer.schema_drift"
    spec = get_check_spec(check_id)
    failed = spec.failed_rows(frames)
    drifted = set(failed["column"].to_list())
    contract_columns = set(TABLE_CONTRACTS["dim_customer"].column_names)
    observed_columns = set(frames["dim_customer"].columns)
    assert drifted == {extra_column}
    assert drifted == observed_columns - contract_columns
    assert "customer_sk" not in failed.columns

    report = run_suite_on_frames(frames)
    check = report.get(check_id)
    assert check is not None
    assert {row["column"] for row in check.sample_failures} == {extra_column}

    rendered = get_governed_action("schema_drift_ticket").render(
        table=spec.table,
        params=get_governed_action("schema_drift_ticket").derive_params(spec),
        run_id="parity-run",
    )
    assert get_governed_action("schema_drift_ticket").mutates is False
    assert rendered.target_sql is None


def test_uniqueness_suite_failed_pks_are_not_the_remediation_target_set() -> None:
    """Suite fails every duplicate-group row; dedupe keeps MIN(pk) extras only."""
    duplicate_pks = {20, 21}
    unique_pk = 1
    shared_ts = datetime(2025, 6, 3, 12, 0, 0)
    frames = _contracted_frames()
    frames["fact_orders"] = pl.concat(
        [
            frames["fact_orders"],
            pl.DataFrame(
                {
                    "order_id": [20, 21],
                    "customer_sk": [1, 1],
                    "order_ts": [shared_ts, shared_ts],
                    "status": ["paid", "paid"],
                    "total_amount": [1.0, 1.0],
                    "currency": ["USD", "USD"],
                }
            ),
        ]
    )
    check_id = "fact_orders.order_nk.uniqueness"
    suite_failed_pks = _failed_primary_keys(check_id, frames)
    assert suite_failed_pks == duplicate_pks
    assert unique_pk not in suite_failed_pks

    spec, rendered = _render(check_id, "dedupe_keep_min_pk")
    target_sql = rendered.target_sql or ""
    assert "MIN(" in target_sql
    assert "NOT IN" in target_sql
    assert "GROUP BY" in target_sql
    assert "HAVING COUNT(*) > 1" in spec.sample_sql

    report = run_suite_on_frames(frames)
    failed = report.get(check_id)
    assert failed is not None
    scoped = report.model_copy(update={"checks": [failed]})

    class ExtraDuplicateTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=1, fingerprint="targets:dedupe-extra-1")

    plan = compile_remediation_plan(
        scoped,
        Proposal(
            summary="Quarantine extra duplicate grain rows.",
            root_cause_hypothesis="The source loaded the same business key twice.",
            candidate_actions=[
                CandidateAction(
                    action_id="dedupe_keep_min_pk",
                    evidence=[
                        QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
                    ],
                    rationale="Keep MIN(pk) and quarantine the extra duplicate.",
                )
            ],
            confidence=0.9,
        ),
        target_sets=ExtraDuplicateTargets(),
    )
    assert plan.blocked is False
    item = plan.items[0]
    assert isinstance(item, ExecutablePlanItem)
    assert item.action_id == "dedupe_keep_min_pk"
    extra_duplicate_count = 1
    assert item.target_set.count == extra_duplicate_count
    assert len(suite_failed_pks) == 2
    assert item.target_set.count != len(suite_failed_pks)


def test_unit_parity_covers_every_dimension() -> None:
    covered_checks = (
        "fact_orders.total_amount.completeness",
        "fact_orders.status.validity",
        "dim_customer.email.validity",
        "fact_visits.visit_date.validity",
        "fact_orders.order_nk.uniqueness",
        "fact_order_items.product_sk.referential_integrity",
        "dim_customer.schema_drift",
    )
    covered_dimensions = {get_check_spec(check_id).dimension for check_id in covered_checks}
    assert covered_dimensions == set(Dimension)


def test_date_window_validity_failed_pks_agree_with_shipped_target_predicate() -> None:
    frames = _contracted_frames()
    frames["fact_visits"] = pl.DataFrame(
        {
            "visit_id": [1, 2, 3, 4, 5],
            "patient_sk": [1, 1, 1, 1, 1],
            "visit_code": ["SCR", "W1", "W4", "W8", "EOT"],
            "window_start": [date(2025, 1, 10)] * 5,
            "window_end": [date(2025, 1, 20)] * 5,
            "visit_date": [
                date(2025, 1, 10),  # inclusive lower bound: valid
                date(2025, 1, 20),  # inclusive upper bound: valid
                None,  # null visit_date: valid for window check
                date(2025, 1, 9),  # before window_start: invalid
                date(2025, 1, 21),  # after window_end: invalid
            ],
            "status": ["completed"] * 5,
        }
    )
    check_id = "fact_visits.visit_date.validity"
    assert _failed_primary_keys(check_id, frames) == {4, 5}

    spec, rendered = _render(check_id, "quarantine_invalids")
    assert spec.quarantine_predicate is not None
    assert "visit_date IS NOT NULL" in spec.sample_sql
    assert "visit_date < window_start OR visit_date > window_end" in spec.sample_sql
    assert spec.quarantine_predicate in (rendered.target_sql or "")
    assert spec.quarantine_predicate in rendered.sql


def test_uniqueness_three_row_group_and_nullable_business_key_parity() -> None:
    shared_ts = datetime(2025, 6, 3, 12, 0, 0)
    frames = _contracted_frames()
    frames["fact_orders"] = pl.concat(
        [
            frames["fact_orders"],
            pl.DataFrame(
                {
                    "order_id": [30, 31, 32],
                    "customer_sk": [1, 1, 1],
                    "order_ts": [shared_ts, shared_ts, shared_ts],
                    "status": ["paid", "paid", "paid"],
                    "total_amount": [1.0, 1.0, 1.0],
                    "currency": ["USD", "USD", "USD"],
                }
            ),
        ]
    )
    assert _failed_primary_keys("fact_orders.order_nk.uniqueness", frames) == {30, 31, 32}

    frames["dim_patient"] = pl.DataFrame(
        {
            "patient_sk": [1, 2, 3],
            "subject_id": pl.Series("subject_id", ["SUBJ-1", None, None], dtype=pl.String),
            "site_sk": [1, 1, 1],
            "sex": ["F", "M", "U"],
            "birth_year": [1990, 1991, 1992],
            "enrolled_on": [date(2025, 1, 1)] * 3,
        }
    )
    assert _failed_primary_keys("dim_patient.subject_id.uniqueness", frames) == {2, 3}


def test_uniqueness_composite_partially_null_business_key_parity() -> None:
    frames = _contracted_frames()
    frames["fact_orders"] = pl.concat(
        [
            frames["fact_orders"],
            pl.DataFrame(
                {
                    "order_id": [40, 41, 42, 43, 44],
                    "customer_sk": pl.Series("customer_sk", [1, 1, 2, None, None], dtype=pl.Int64),
                    "order_ts": pl.Series(
                        "order_ts", [None, None, None, None, None], dtype=pl.Datetime
                    ),
                    "status": ["paid"] * 5,
                    "total_amount": [1.0] * 5,
                    "currency": ["USD"] * 5,
                }
            ),
        ]
    )
    failed = _failed_primary_keys("fact_orders.order_nk.uniqueness", frames)
    assert failed == {40, 41, 43, 44}
    assert 1 not in failed
    assert 42 not in failed


def test_governed_action_rejects_mutates_source_without_mutates() -> None:
    alert = get_governed_action("no_op_alert")
    assert alert.mutates is False
    with pytest.raises(ValueError, match=r"mutates_source requires metadata\.mutates=True"):
        replace(alert, mutates_source=True)


def test_uniqueness_review_and_shadow_distinguish_target_membership(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shared_ts = datetime(2025, 6, 3, 12, 0, 0)
    frames = _contracted_frames()
    frames["fact_orders"] = pl.concat(
        [
            frames["fact_orders"],
            pl.DataFrame(
                {
                    "order_id": [20, 21, 22],
                    "customer_sk": [1, 1, 1],
                    "order_ts": [shared_ts, shared_ts, shared_ts],
                    "status": ["paid", "paid", "paid"],
                    "total_amount": [1.0, 1.0, 1.0],
                    "currency": ["USD", "USD", "USD"],
                }
            ),
        ]
    )
    frames["dim_patient"] = pl.concat(
        [
            frames["dim_patient"],
            pl.DataFrame(
                {
                    "patient_sk": [2],
                    "subject_id": ["SUBJ2"],
                    "site_sk": [1],
                    "sex": pl.Series("sex", [None], dtype=pl.String),
                    "birth_year": [1991],
                    "enrolled_on": [date(2025, 1, 2)],
                }
            ),
        ]
    )
    frames["dim_customer"] = frames["dim_customer"].with_columns(
        pl.lit("beta").alias("shadow_segment")
    )

    report = run_suite_on_frames(frames)
    check_ids = (
        "fact_orders.order_nk.uniqueness",
        "dim_patient.sex.completeness",
        "dim_customer.schema_drift",
    )
    failed = [report.get(cid) for cid in check_ids]
    assert all(c is not None and c.failed for c in failed)
    scoped = report.model_copy(update={"checks": failed})

    class _CountsByAction:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, *, action_id: str, **_: object) -> TargetSet:
            counts = {
                "dedupe_keep_min_pk": 2,
                "quarantine_nulls": 1,
                "schema_drift_ticket": 0,
            }
            return TargetSet(count=counts[action_id], fingerprint=f"targets:{action_id}")

    plan = compile_remediation_plan(
        scoped,
        Proposal(
            summary="Remediate uniqueness, completeness, and schema drift.",
            root_cause_hypothesis="Three independent seeded failures occurred.",
            candidate_actions=[
                CandidateAction(
                    action_id="dedupe_keep_min_pk",
                    evidence=[
                        QualityEvidence(
                            check_id="fact_orders.order_nk.uniqueness",
                            contract_id="warehouse.fact_orders",
                        )
                    ],
                    rationale="Keep MIN(pk) and quarantine duplicate extras.",
                ),
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(
                            check_id="dim_patient.sex.completeness",
                            contract_id="warehouse.dim_patient",
                        )
                    ],
                    rationale="Quarantine rows with null sex.",
                ),
                CandidateAction(
                    action_id="schema_drift_ticket",
                    evidence=[
                        QualityEvidence(
                            check_id="dim_customer.schema_drift",
                            contract_id="warehouse.dim_customer",
                        )
                    ],
                    rationale="Open a contract review ticket.",
                ),
            ],
            confidence=0.9,
        ),
        target_sets=_CountsByAction(),
    )
    assert plan.blocked is False
    evaluation = evaluate_plan(plan)
    assert evaluation.passed is True

    review = build_approval_review(plan, evaluation)
    by_action = {item.action_id: item for item in review.items}
    assert by_action["dedupe_keep_min_pk"].target_membership == "duplicate_extras_keep_min_pk"
    assert by_action["dedupe_keep_min_pk"].target_count == 2
    assert by_action["quarantine_nulls"].target_membership == "all_failed_rows"
    assert by_action["schema_drift_ticket"].target_membership == "no_row_targets"

    body = render_approval_review_body(review)
    assert (
        "Target membership: duplicate extras only (keeps MIN(pk); "
        "suite violation membership includes every row in each duplicate group)" in body
    )
    assert "Target membership: all failing rows (matches suite violation membership)" in body
    assert "Target membership: no row targets (non-mutating action)" in body
    assert "sample_failures" not in body

    shadow_text = render_shadow_review(
        {
            "plan": plan.model_dump(mode="json"),
            "approval_review": review.model_dump(mode="json"),
        }
    )
    assert (
        "Target membership: duplicate extras only (keeps MIN(pk); "
        "suite violation membership includes every row in each duplicate group)" in shadow_text
    )

    dedupe_action = get_governed_action("dedupe_keep_min_pk")
    flipped = replace(dedupe_action, target_membership="all_failed_rows")
    monkeypatch.setattr(
        "airflow_dq_agent.planning.review.get_governed_action",
        lambda action_id: (
            flipped if action_id == "dedupe_keep_min_pk" else get_governed_action(action_id)
        ),
    )
    changed_review = build_approval_review(plan, evaluation)
    assert changed_review.fingerprint != review.fingerprint
