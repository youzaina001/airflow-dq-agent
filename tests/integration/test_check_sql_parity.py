"""Issue #4: suite evaluation, sample SQL, and target resolution on PostgreSQL.

Uniqueness keeps the 2026-09-13 split. The suite fails every row in a duplicate
group. The Remediation Target Set keeps MIN(pk) out and contains only the extras.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from datetime import UTC, date, datetime

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.agent.runner import sample_failing_rows
from airflow_dq_agent.contracts.fingerprints import (
    canonical_fingerprint,
    report_payload_fingerprint,
)
from airflow_dq_agent.contracts.models import (
    CandidateAction,
    CheckStatus,
    Dimension,
    HumanDecision,
    NonExecutablePlanItem,
    Proposal,
    QualityEvidence,
)
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS, get_table_contract
from airflow_dq_agent.demo import seed_warehouse
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.admission import create_apply_admission
from airflow_dq_agent.planning.review import build_approval_review, render_approval_review_body
from airflow_dq_agent.planning.targets import PostgresTargetSetResolver
from airflow_dq_agent.quality import run_quality_suite
from airflow_dq_agent.quality.registry import CHECK_SPECS, get_check_spec
from airflow_dq_agent.quality.suite import load_frames
from airflow_dq_agent.shadow import render_shadow_review
from airflow_dq_agent.traces.lineage import plan_event
from airflow_dq_agent.warehouse.db import make_engine

_HEX_IDENTIFIER = re.compile(r"\b[0-9a-fA-F]{32,}\b")

# Known seeded primary keys. These literals are the warehouse defects, not a
# recomputation of the Polars or SQL predicates.
_ROW_PARITY: tuple[tuple[str, str, set[int], set[int]], ...] = (
    (
        "fact_orders.total_amount.completeness",
        "order_id",
        {9001, 9002, 9003, 9004, 9005},
        {9001, 9002, 9003, 9004, 9005},
    ),
    (
        "fact_orders.status.validity",
        "order_id",
        {9101, 9102, 9103},
        {9101, 9102, 9103},
    ),
    (
        "fact_orders.order_nk.uniqueness",
        "order_id",
        {9201, 9202},
        {9202},
    ),
    (
        "fact_order_items.product_sk.referential_integrity",
        "order_item_id",
        {9301, 9302, 9303},
        {9301, 9302, 9303},
    ),
    (
        "dim_customer.email.validity",
        "customer_sk",
        {101, 102},
        {101, 102},
    ),
    (
        "dim_patient.sex.completeness",
        "patient_sk",
        {501},
        {501},
    ),
    (
        "dim_patient.subject_id.uniqueness",
        "patient_sk",
        {502, 503},
        {503},
    ),
    (
        "fact_visits.visit_date.validity",
        "visit_id",
        {9401, 9402, 9403, 9404},
        {9401, 9402, 9403, 9404},
    ),
    (
        "fact_visits.patient_sk.referential_integrity",
        "visit_id",
        {9501, 9502},
        {9501, 9502},
    ),
    (
        "fact_adverse_events.term_code.completeness",
        "ae_id",
        {9601, 9602, 9603},
        {9601, 9602, 9603},
    ),
    (
        "fact_adverse_events.severity.validity",
        "ae_id",
        {9701, 9702},
        {9701, 9702},
    ),
)

# Seeded uniqueness business keys. These literals are the warehouse defects,
# not a Polars group or a copy of the sample SQL GROUP BY.
_SEEDED_UNIQUENESS_KEYS: dict[str, dict[str, object]] = {
    "fact_orders.order_nk.uniqueness": {
        "customer_sk": 7,
        "order_ts": datetime(2025, 6, 3, 12, tzinfo=UTC),
    },
    "dim_patient.subject_id.uniqueness": {
        "subject_id": "SUBJ-DUPE",
    },
}

_PASSING_ROW_CHECKS: tuple[str, ...] = (
    "fact_orders.customer_sk.referential_integrity",
    "dim_product.sku.uniqueness",
    "dim_patient.site_sk.referential_integrity",
    "fact_adverse_events.patient_sk.referential_integrity",
)

_PASSING_DRIFT_CHECKS: tuple[str, ...] = (
    "dim_product.schema_drift",
    "fact_orders.schema_drift",
    "fact_order_items.schema_drift",
    "dim_site.schema_drift",
    "dim_patient.schema_drift",
    "fact_visits.schema_drift",
    "fact_adverse_events.schema_drift",
)


@pytest.fixture(autouse=True)
def _ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setenv("APPLY_MODE", "off")


@pytest.fixture(scope="module")
def parity_warehouse_dsn() -> Iterator[str]:
    """PostgreSQL for issue #4. A skip would leave the parity claim unverified."""
    configured = os.getenv("TEST_WAREHOUSE_DSN")
    if configured:
        yield configured
        return
    try:
        from testcontainers.postgres import PostgresContainer

        container = PostgresContainer("postgres:16")
        container.start()
    except Exception as exc:
        pytest.fail(
            f"PostgreSQL is required for check/SQL parity (issue #4); a skip is incomplete: {exc}"
        )
    try:
        yield container.get_connection_url().replace("postgresql+psycopg2", "postgresql+psycopg")
    finally:
        container.stop()


@pytest.fixture
def parity_engine(parity_warehouse_dsn: str) -> Iterator[Engine]:
    engine = make_engine(parity_warehouse_dsn)
    try:
        yield engine
    finally:
        engine.dispose()


def _primary_keys(rows: list[dict[str, object]], column: str) -> set[int]:
    return {int(row[column]) for row in rows}


def _matches_seeded_literal(actual: object, expected: object) -> bool:
    """Compare a returned value to a seeded literal without dropping timezone."""
    if not isinstance(expected, datetime):
        return actual == expected
    observed = actual
    if isinstance(actual, str):
        try:
            observed = datetime.fromisoformat(actual)
        except ValueError:
            return False
    if not isinstance(observed, datetime):
        return False
    # Naive values are not UTC. Aware values compare as the same instant.
    if observed.tzinfo is None or observed.utcoffset() is None:
        return False
    return observed == expected


def _execute_quarantine_sql_rolled_back(
    engine: Engine,
    *,
    table: str,
    pk_column: str,
    sql: str,
    params: dict[str, object],
) -> tuple[int, set[int]]:
    """Run controlled quarantine SQL inside a rolled-back transaction and return (rowcount, pks)."""
    contract = get_table_contract(table)
    with engine.connect() as connection:
        transaction = connection.begin()
        try:
            source_before = connection.execute(
                text(f"SELECT COUNT(*) FROM {contract.quoted_qualified}")
            ).scalar_one()
            result = connection.execute(text(sql), params)
            rowcount = int(result.rowcount)
            quarantined = {
                int(row[0])
                for row in connection.execute(
                    text(
                        "SELECT pk_json ->> :pk_key FROM dq.quarantine_rows "
                        "WHERE run_id = :run_id AND table_name = :table_name"
                    ),
                    {
                        "pk_key": pk_column,
                        "run_id": params["run_id"],
                        "table_name": contract.qualified,
                    },
                )
            }
            source_after = connection.execute(
                text(f"SELECT COUNT(*) FROM {contract.quoted_qualified}")
            ).scalar_one()
            assert source_after == source_before
            return rowcount, quarantined
        finally:
            transaction.rollback()


@pytest.mark.integration
def test_suite_sample_sql_and_target_resolution_agree_on_postgres(
    parity_warehouse_dsn: str,
    parity_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_warehouse(parity_warehouse_dsn)
    report = run_quality_suite(parity_warehouse_dsn)
    engine = parity_engine
    frames = load_frames(engine)
    resolver = PostgresTargetSetResolver(engine=engine)

    covered_dimensions = {get_check_spec(check_id).dimension for check_id, *_ in _ROW_PARITY} | {
        get_check_spec("dim_customer.schema_drift").dimension
    }
    assert covered_dimensions == set(Dimension)

    for check_id, pk_column, suite_pks, target_pks in _ROW_PARITY:
        spec = get_check_spec(check_id)
        check = report.get(check_id)
        assert check is not None
        assert check.status is CheckStatus.FAIL
        assert check.n_failed == len(suite_pks)
        assert len(check.sample_failures) == check.n_failed
        assert _primary_keys(check.sample_failures, pk_column) == suite_pks
        assert _primary_keys(spec.failed_rows(frames).to_dicts(), pk_column) == suite_pks

        samples = sample_failing_rows(check_id, limit=100, dsn=parity_warehouse_dsn)
        if spec.dimension is Dimension.UNIQUENESS:
            assert len(samples) == 1
            assert int(samples[0]["n"]) == len(suite_pks)
            expected_key = _SEEDED_UNIQUENESS_KEYS[check_id]
            sample = samples[0]
            assert set(sample) == {*expected_key, "n"}
            for column, expected in expected_key.items():
                assert _matches_seeded_literal(sample[column], expected), (
                    check_id,
                    column,
                    type(sample[column]).__name__,
                    sample[column],
                    sample,
                )
            for row in check.sample_failures:
                for column, expected in expected_key.items():
                    assert _matches_seeded_literal(row[column], expected), (
                        check_id,
                        column,
                        type(row[column]).__name__,
                        row[column],
                        row,
                    )
            assert target_pks == suite_pks - {min(suite_pks)}
            assert min(suite_pks) not in target_pks
        else:
            assert _primary_keys(samples, pk_column) == suite_pks
            assert target_pks == suite_pks

        action = get_governed_action(spec.policies[0].action_id)
        params = action.derive_params(spec)
        rendered = action.render(table=spec.table, params=params, run_id=f"parity:{check_id}")
        assert rendered.target_sql is not None
        with engine.connect() as connection:
            selected = {
                int(row[0])
                for row in connection.execute(text(rendered.target_sql), rendered.target_params)
            }
        assert selected == target_pks
        resolved, resolved_keys = resolver.resolve_with_keys(
            report_run_id=report.run_id,
            check_id=check_id,
            action_id=action.action_id,
            table=spec.table,
            params=params,
        )
        ordered = [(pk,) for pk in sorted(target_pks)]
        assert resolved.count == len(target_pks)
        assert resolved.fingerprint == canonical_fingerprint(
            {"table": spec.table, "primary_keys": ordered}
        )
        assert resolved_keys == frozenset(ordered)

        rowcount, quarantined_pks = _execute_quarantine_sql_rolled_back(
            engine,
            table=spec.table,
            pk_column=pk_column,
            sql=rendered.sql,
            params=rendered.params,
        )
        assert rowcount == len(target_pks)
        assert quarantined_pks == target_pks

    # Explicit 4-surface email boundary proof: customer_sk=101 ("c101.invalid") fails and
    # customer_sk=1 ("c001@example.test") passes across suite, sample SQL, target SQL, and apply.
    with engine.connect() as connection:
        valid_email = connection.execute(
            text("SELECT email FROM warehouse.dim_customer WHERE customer_sk = 1")
        ).scalar_one()
        invalid_email = connection.execute(
            text("SELECT email FROM warehouse.dim_customer WHERE customer_sk = 101")
        ).scalar_one()
    assert valid_email == "c001@example.test"
    assert invalid_email == "c101.invalid"

    email_spec = get_check_spec("dim_customer.email.validity")
    email = report.get("dim_customer.email.validity")
    assert email is not None
    suite_email_pks = _primary_keys(email.sample_failures, "customer_sk")
    frame_email_pks = _primary_keys(email_spec.failed_rows(frames).to_dicts(), "customer_sk")
    sample_email_pks = _primary_keys(
        sample_failing_rows("dim_customer.email.validity", limit=100, dsn=parity_warehouse_dsn),
        "customer_sk",
    )
    email_action = get_governed_action("quarantine_invalids")
    email_params = email_action.derive_params(email_spec)
    email_rendered = email_action.render(
        table="dim_customer", params=email_params, run_id="parity:email-boundary"
    )
    _, email_target_keys = resolver.resolve_with_keys(
        report_run_id=report.run_id,
        check_id=email_spec.check_id,
        action_id=email_action.action_id,
        table="dim_customer",
        params=email_params,
    )
    email_target_pks = {int(row[0]) for row in email_target_keys}
    _, email_apply_pks = _execute_quarantine_sql_rolled_back(
        engine,
        table="dim_customer",
        pk_column="customer_sk",
        sql=email_rendered.sql,
        params=email_rendered.params,
    )
    for surface in (
        suite_email_pks,
        frame_email_pks,
        sample_email_pks,
        email_target_pks,
        email_apply_pks,
    ):
        assert 101 in surface
        assert 1 not in surface
        assert surface == {101, 102}

    # Controlled null_fill SQL parity on dim_patient.sex inside a rolled-back transaction.
    null_fill = get_governed_action("null_fill")
    with monkeypatch.context() as mp:
        mp.setitem(
            TABLE_CONTRACTS,
            "dim_patient",
            TABLE_CONTRACTS["dim_patient"].model_copy(update={"allow_null_fill": True}),
        )
        null_fill_rendered = null_fill.render(
            table="dim_patient",
            params={"column": "sex", "fill_value": "U"},
            run_id="parity:null-fill",
        )
    assert null_fill_rendered.target_sql is not None
    with engine.connect() as connection:
        transaction = connection.begin()
        try:
            target_pks = {
                int(row[0])
                for row in connection.execute(
                    text(null_fill_rendered.target_sql), null_fill_rendered.target_params
                )
            }
            assert target_pks == {501}
            non_null_before = {
                int(row[0]): row[1]
                for row in connection.execute(
                    text(
                        "SELECT patient_sk, sex FROM warehouse.dim_patient WHERE patient_sk <> 501"
                    )
                )
            }
            result = connection.execute(text(null_fill_rendered.sql), null_fill_rendered.params)
            assert int(result.rowcount) == 1
            filled_value = connection.execute(
                text("SELECT sex FROM warehouse.dim_patient WHERE patient_sk = 501")
            ).scalar_one()
            assert filled_value == "U"
            remaining_nulls = connection.execute(
                text("SELECT COUNT(*) FROM warehouse.dim_patient WHERE sex IS NULL")
            ).scalar_one()
            assert remaining_nulls == 0
            non_null_after = {
                int(row[0]): row[1]
                for row in connection.execute(
                    text(
                        "SELECT patient_sk, sex FROM warehouse.dim_patient WHERE patient_sk <> 501"
                    )
                )
            }
            assert non_null_after == non_null_before
        finally:
            transaction.rollback()

    # Passing checks (4 row checks + 7 schema_drift checks) agree on zero defects everywhere.
    assert {row[0] for row in _ROW_PARITY} | {"dim_customer.schema_drift"} | set(
        _PASSING_ROW_CHECKS
    ) | set(_PASSING_DRIFT_CHECKS) == set(CHECK_SPECS)

    for check_id in _PASSING_ROW_CHECKS:
        spec = get_check_spec(check_id)
        check = report.get(check_id)
        assert check is not None
        assert check.status is CheckStatus.PASS
        assert check.n_failed == 0
        assert spec.failed_rows(frames).height == 0
        assert sample_failing_rows(check_id, limit=100, dsn=parity_warehouse_dsn) == []

        action = get_governed_action(spec.policies[0].action_id)
        params = action.derive_params(spec)
        resolved, keys = resolver.resolve_with_keys(
            report_run_id=report.run_id,
            check_id=check_id,
            action_id=action.action_id,
            table=spec.table,
            params=params,
        )
        assert resolved.count == 0
        assert keys == frozenset()
        if action.mutates:
            rendered = action.render(table=spec.table, params=params, run_id=f"parity:{check_id}")
            pk_column = get_table_contract(spec.table).primary_key[0]
            rowcount, quarantined_pks = _execute_quarantine_sql_rolled_back(
                engine,
                table=spec.table,
                pk_column=pk_column,
                sql=rendered.sql,
                params=rendered.params,
            )
            assert rowcount == 0
            assert quarantined_pks == set()

    for check_id in _PASSING_DRIFT_CHECKS:
        spec = get_check_spec(check_id)
        check = report.get(check_id)
        assert check is not None
        assert check.status is CheckStatus.PASS
        assert check.n_failed == 0
        observed_cols = {
            str(row["column_name"])
            for row in sample_failing_rows(check_id, limit=100, dsn=parity_warehouse_dsn)
        }
        assert observed_cols == set(get_table_contract(spec.table).column_names)
        action = get_governed_action("schema_drift_ticket")
        params = action.derive_params(spec)
        resolved, keys = resolver.resolve_with_keys(
            report_run_id=report.run_id,
            check_id=check_id,
            action_id=action.action_id,
            table=spec.table,
            params=params,
        )
        assert resolved.count == 0
        assert keys == frozenset()

    drift = report.get("dim_customer.schema_drift")
    assert drift is not None
    assert drift.status is CheckStatus.FAIL
    assert {row["column"] for row in drift.sample_failures} == {"shadow_segment"}
    assert {row["kind"] for row in drift.sample_failures} == {"extra"}
    observed = {
        str(row["column_name"])
        for row in sample_failing_rows(
            "dim_customer.schema_drift", limit=100, dsn=parity_warehouse_dsn
        )
    }
    contract_columns = set(get_table_contract("dim_customer").column_names)
    assert observed - contract_columns == {"shadow_segment"}
    assert "customer_sk" in observed
    drift_spec = get_check_spec("dim_customer.schema_drift")
    drift_action = get_governed_action("schema_drift_ticket")
    assert drift_action.mutates is False
    drift_params = drift_action.derive_params(drift_spec)
    drift_rendered = drift_action.render(
        table=drift_spec.table, params=drift_params, run_id="parity"
    )
    assert drift_rendered.target_sql is None
    drift_resolved, drift_keys = resolver.resolve_with_keys(
        report_run_id=report.run_id,
        check_id=drift_spec.check_id,
        action_id=drift_action.action_id,
        table=drift_spec.table,
        params=drift_params,
    )
    assert drift_resolved.count == 0
    assert drift_keys == frozenset()
    assert drift_resolved.fingerprint == canonical_fingerprint(
        {"table": "dim_customer", "primary_keys": []}
    )


@pytest.mark.integration
def test_uniqueness_three_row_group_nullable_key_and_review_membership_on_postgres(
    parity_warehouse_dsn: str,
    parity_engine: Engine,
) -> None:
    seed_warehouse(parity_warehouse_dsn)
    engine = parity_engine
    resolver = PostgresTargetSetResolver(engine=engine)
    dup_ts = datetime(2025, 6, 3, 12, tzinfo=UTC)

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO warehouse.fact_orders "
                "(order_id, customer_sk, order_ts, status, total_amount, currency) "
                "VALUES (9203, 7, :order_ts, 'paid', 55.0, 'USD')"
            ),
            {"order_ts": dup_ts},
        )
        conn.execute(
            text("ALTER TABLE warehouse.dim_patient ALTER COLUMN subject_id DROP NOT NULL")
        )
        conn.execute(
            text(
                "INSERT INTO warehouse.dim_patient "
                "(patient_sk, subject_id, site_sk, sex, birth_year, enrolled_on) "
                "VALUES (601, NULL, 1, 'F', 1981, DATE '2024-10-04'), "
                "(602, NULL, 1, 'M', 1982, DATE '2024-10-05')"
            )
        )

    try:
        report = run_quality_suite(parity_warehouse_dsn)
        frames = load_frames(engine)

        # 3-row duplicate group on fact_orders.
        order_spec = get_check_spec("fact_orders.order_nk.uniqueness")
        order_check = report.get("fact_orders.order_nk.uniqueness")
        assert order_check is not None
        assert _primary_keys(order_check.sample_failures, "order_id") == {9201, 9202, 9203}
        assert _primary_keys(order_spec.failed_rows(frames).to_dicts(), "order_id") == {
            9201,
            9202,
            9203,
        }
        order_samples = sample_failing_rows(
            "fact_orders.order_nk.uniqueness", limit=100, dsn=parity_warehouse_dsn
        )
        assert len(order_samples) == 1
        assert int(order_samples[0]["n"]) == 3

        dedupe = get_governed_action("dedupe_keep_min_pk")
        order_params = dedupe.derive_params(order_spec)
        order_rendered = dedupe.render(
            table="fact_orders", params=order_params, run_id="parity:dedupe-3"
        )
        order_resolved, order_keys = resolver.resolve_with_keys(
            report_run_id=report.run_id,
            check_id=order_spec.check_id,
            action_id=dedupe.action_id,
            table="fact_orders",
            params=order_params,
        )
        assert order_resolved.count == 2
        assert order_keys == frozenset({(9202,), (9203,)})
        rowcount, quarantined_orders = _execute_quarantine_sql_rolled_back(
            engine,
            table="fact_orders",
            pk_column="order_id",
            sql=order_rendered.sql,
            params=order_rendered.params,
        )
        assert rowcount == 2
        assert quarantined_orders == {9202, 9203}

        # ApprovalReview and Shadow Review explicitly surface uniqueness target membership.
        scoped = report.model_copy(update={"checks": [order_check]})
        scoped = scoped.model_copy(update={"fingerprint": report_payload_fingerprint(scoped)})
        plan = compile_remediation_plan(
            scoped,
            Proposal(
                summary="Quarantine extra duplicate rows on fact_orders.",
                root_cause_hypothesis="Three rows share one business key.",
                candidate_actions=[
                    CandidateAction(
                        action_id="dedupe_keep_min_pk",
                        evidence=[
                            QualityEvidence(
                                check_id=order_check.check_id, contract_id=order_check.contract_id
                            )
                        ],
                        rationale="Keep MIN(pk) and quarantine duplicate extras.",
                    )
                ],
                confidence=0.9,
            ),
            target_sets=resolver,
        )
        assert plan.blocked is False
        evaluation = evaluate_plan(plan)
        assert evaluation.passed is True
        review = build_approval_review(plan, evaluation)
        assert review.items[0].target_membership == "duplicate_extras_keep_min_pk"
        assert review.items[0].target_count == 2
        body = render_approval_review_body(review)
        assert "duplicate extras only (keeps MIN(pk)" in body
        shadow = render_shadow_review(
            {
                "plan": plan.model_dump(mode="json"),
                "approval_review": review.model_dump(mode="json"),
            }
        )
        assert "duplicate extras only (keeps MIN(pk)" in shadow

        # Nullable business-key duplicate group on dim_patient agrees between Polars and Postgres.
        patient_spec = get_check_spec("dim_patient.subject_id.uniqueness")
        patient_check = report.get("dim_patient.subject_id.uniqueness")
        assert patient_check is not None
        assert _primary_keys(patient_check.sample_failures, "patient_sk") == {502, 503, 601, 602}
        assert _primary_keys(patient_spec.failed_rows(frames).to_dicts(), "patient_sk") == {
            502,
            503,
            601,
            602,
        }
        patient_samples = sample_failing_rows(
            "dim_patient.subject_id.uniqueness", limit=100, dsn=parity_warehouse_dsn
        )
        assert {(row["subject_id"], int(row["n"])) for row in patient_samples} == {
            ("SUBJ-DUPE", 2),
            (None, 2),
        }
        patient_params = dedupe.derive_params(patient_spec)
        patient_rendered = dedupe.render(
            table="dim_patient", params=patient_params, run_id="parity:dedupe-null-key"
        )
        patient_resolved, patient_keys = resolver.resolve_with_keys(
            report_run_id=report.run_id,
            check_id=patient_spec.check_id,
            action_id=dedupe.action_id,
            table="dim_patient",
            params=patient_params,
        )
        assert patient_resolved.count == 2
        assert patient_keys == frozenset({(503,), (602,)})
        rowcount, quarantined_patients = _execute_quarantine_sql_rolled_back(
            engine,
            table="dim_patient",
            pk_column="patient_sk",
            sql=patient_rendered.sql,
            params=patient_rendered.params,
        )
        assert rowcount == 2
        assert quarantined_patients == {503, 602}
    finally:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM warehouse.fact_orders WHERE order_id = 9203"))
            conn.execute(text("DELETE FROM warehouse.dim_patient WHERE patient_sk IN (601, 602)"))
            conn.execute(
                text("ALTER TABLE warehouse.dim_patient ALTER COLUMN subject_id SET NOT NULL")
            )


@pytest.mark.integration
def test_date_window_boundary_and_null_parity_on_postgres(
    parity_warehouse_dsn: str,
    parity_engine: Engine,
) -> None:
    seed_warehouse(parity_warehouse_dsn)
    engine = parity_engine
    resolver = PostgresTargetSetResolver(engine=engine)

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO warehouse.fact_visits "
                "(visit_id, patient_sk, visit_code, window_start, window_end, visit_date, status) "
                "VALUES "
                "(9491, 1, 'W1', :w0, :w1, NULL, 'scheduled'), "
                "(9492, 1, 'W1', :w0, :w1, :w0, 'completed'), "
                "(9493, 1, 'W1', :w0, :w1, :w1, 'completed')"
            ),
            {"w0": date(2025, 1, 1), "w1": date(2025, 1, 7)},
        )

    try:
        report = run_quality_suite(parity_warehouse_dsn)
        frames = load_frames(engine)
        spec = get_check_spec("fact_visits.visit_date.validity")
        check = report.get("fact_visits.visit_date.validity")
        assert check is not None
        expected = {9401, 9402, 9403, 9404}
        assert _primary_keys(check.sample_failures, "visit_id") == expected
        assert _primary_keys(spec.failed_rows(frames).to_dicts(), "visit_id") == expected
        assert (
            _primary_keys(
                sample_failing_rows(
                    "fact_visits.visit_date.validity", limit=100, dsn=parity_warehouse_dsn
                ),
                "visit_id",
            )
            == expected
        )
        action = get_governed_action("quarantine_invalids")
        params = action.derive_params(spec)
        rendered = action.render(table="fact_visits", params=params, run_id="parity:window-bounds")
        resolved, keys = resolver.resolve_with_keys(
            report_run_id=report.run_id,
            check_id=spec.check_id,
            action_id=action.action_id,
            table="fact_visits",
            params=params,
        )
        assert resolved.count == 4
        assert {int(row[0]) for row in keys} == expected
        rowcount, quarantined = _execute_quarantine_sql_rolled_back(
            engine,
            table="fact_visits",
            pk_column="visit_id",
            sql=rendered.sql,
            params=rendered.params,
        )
        assert rowcount == 4
        assert quarantined == expected
    finally:
        with engine.begin() as conn:
            conn.execute(
                text("DELETE FROM warehouse.fact_visits WHERE visit_id IN (9491, 9492, 9493)")
            )


@pytest.mark.integration
def test_schema_drift_missing_column_parity_on_postgres(
    parity_warehouse_dsn: str,
    parity_engine: Engine,
) -> None:
    seed_warehouse(parity_warehouse_dsn)
    engine = parity_engine
    resolver = PostgresTargetSetResolver(engine=engine)

    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE warehouse.dim_site DROP COLUMN region"))

    try:
        report = run_quality_suite(parity_warehouse_dsn)
        drift = report.get("dim_site.schema_drift")
        assert drift is not None
        assert drift.status is CheckStatus.FAIL
        assert drift.sample_failures == [{"kind": "missing", "column": "region"}]
        observed = {
            str(row["column_name"])
            for row in sample_failing_rows(
                "dim_site.schema_drift", limit=100, dsn=parity_warehouse_dsn
            )
        }
        assert set(get_table_contract("dim_site").column_names) - observed == {"region"}

        spec = get_check_spec("dim_site.schema_drift")
        action = get_governed_action("schema_drift_ticket")
        params = action.derive_params(spec)
        rendered = action.render(table="dim_site", params=params, run_id="parity:missing-col")
        assert rendered.target_sql is None
        resolved, keys = resolver.resolve_with_keys(
            report_run_id=report.run_id,
            check_id=spec.check_id,
            action_id=action.action_id,
            table="dim_site",
            params=params,
        )
        assert resolved.count == 0
        assert keys == frozenset()
    finally:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "ALTER TABLE warehouse.dim_site ADD COLUMN region TEXT NOT NULL DEFAULT 'north'"
                )
            )


@pytest.mark.integration
def test_compile_time_transient_pk_overlap_blocks_without_leaking_keys_on_postgres(
    parity_warehouse_dsn: str,
    parity_engine: Engine,
) -> None:
    seed_warehouse(parity_warehouse_dsn)
    engine = parity_engine
    resolver = PostgresTargetSetResolver(engine=engine)

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO warehouse.fact_orders "
                "(order_id, customer_sk, order_ts, status, total_amount, currency) "
                "VALUES (9999, 1, :order_ts, 'SHIPPPED', NULL, 'USD')"
            ),
            {"order_ts": datetime(2025, 6, 4, 12, tzinfo=UTC)},
        )

    try:
        report = run_quality_suite(parity_warehouse_dsn)
        nulls = report.get("fact_orders.total_amount.completeness")
        invalids = report.get("fact_orders.status.validity")
        assert nulls is not None and invalids is not None
        scoped = report.model_copy(update={"checks": [nulls, invalids]})
        scoped = scoped.model_copy(update={"fingerprint": report_payload_fingerprint(scoped)})

        plan = compile_remediation_plan(
            scoped,
            Proposal(
                summary="Remediate overlapping defects on fact_orders.",
                root_cause_hypothesis="A single order row has both null total_amount and invalid status.",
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
            target_sets=resolver,
        )
        assert plan.blocked is True
        assert all(isinstance(item, NonExecutablePlanItem) for item in plan.items)
        assert plan.blocked_reasons == [
            "overlapping remediation target sets share primary keys",
            "overlapping remediation target sets share primary keys",
        ]
        evaluation = evaluate_plan(plan)
        assert evaluation.passed is False
        review = build_approval_review(plan, evaluation)
        assert review.items == []
        review_body = render_approval_review_body(review)
        audit = plan_event(plan, "quality-report-predecessor")
        assert audit.kind == "plan_blocked"

        for serialized in (
            plan.model_dump_json(),
            review.model_dump_json(),
            review_body,
            audit.model_dump_json(),
        ):
            assert "9999" not in _HEX_IDENTIFIER.sub("", serialized)

        with pytest.raises(PermissionError, match="blocked"):
            create_apply_admission(
                plan,
                evaluation,
                HumanDecision(decision="Approve", actor="approver-1"),
                report=scoped,
            )
    finally:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM warehouse.fact_orders WHERE order_id = 9999"))
