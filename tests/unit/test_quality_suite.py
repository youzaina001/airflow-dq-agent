from datetime import date, datetime

import polars as pl
import pytest
from psycopg.errors import UndefinedTable, UniqueViolation
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import ProgrammingError

from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.contracts import (
    CandidateAction,
    CheckResult,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
    TargetSet,
)
from airflow_dq_agent.contracts.models import CheckStatus
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS, TableContract
from airflow_dq_agent.demo import green_report, seeded_failure_report
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.quality import read_quality_suite, run_suite_on_frames
from airflow_dq_agent.quality.registry import CHECK_SPECS, CheckSpec, get_check_spec
from airflow_dq_agent.quality.suite import load_frames
from airflow_dq_agent.warehouse.db import READ_CONNECTION_FAILED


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


def test_suite_emits_only_catalogued_checks() -> None:
    report = run_suite_on_frames(_contracted_frames())
    assert report.failed_count == 0
    assert report.check_ids == set(CHECK_SPECS)
    assert {f"{table}.schema_drift" for table in TABLE_CONTRACTS} <= set(CHECK_SPECS)


def test_catalogued_completeness_check_fails_null_rows() -> None:
    frames = _contracted_frames()
    frames["fact_orders"] = frames["fact_orders"].with_columns(
        pl.lit(None).cast(pl.Float64).alias("total_amount")
    )
    report = run_suite_on_frames(frames)
    check = report.get("fact_orders.total_amount.completeness")
    assert check is not None
    assert check.n_failed == 1
    assert check.failed


def test_email_validity_is_the_contains_at_rule() -> None:
    frames = _contracted_frames()
    frames["dim_customer"] = pl.DataFrame(
        {
            "customer_sk": [1, 2, 3],
            "customer_nk": ["C1", "C2", "C3"],
            "email": ["c1@example.test", "user@localhost", "c3.invalid"],
            "country": ["US", "US", "US"],
            "signup_date": [date(2025, 1, 1), date(2025, 1, 1), date(2025, 1, 1)],
            "is_active": [True, True, True],
        }
    )
    report = run_suite_on_frames(frames)
    check = report.get("dim_customer.email.validity")
    assert check is not None
    assert check.n_failed == 1
    assert check.sample_failures[0]["email"] == "c3.invalid"

    spec = get_check_spec("dim_customer.email.validity")
    assert spec.sample_sql == (
        "SELECT customer_sk, email FROM warehouse.dim_customer "
        "WHERE email IS NULL OR email NOT LIKE '%@%' "
        "ORDER BY customer_sk LIMIT :limit"
    )
    assert spec.quarantine_predicate == 't."email" IS NULL OR t."email" NOT LIKE \'%@%\''

    rendered = get_governed_action("quarantine_invalids").render(
        table="dim_customer",
        params={
            "check_id": spec.check_id,
            "column": "email",
            "pk_column": "customer_sk",
        },
        run_id="test-run",
    )
    assert spec.quarantine_predicate in rendered.sql
    assert spec.quarantine_predicate in (rendered.target_sql or "")


def test_dropped_column_returns_report_with_error_and_schema_drift() -> None:
    frames = _contracted_frames()
    frames["fact_orders"] = frames["fact_orders"].drop("total_amount")

    report = run_suite_on_frames(frames)

    completeness = report.get("fact_orders.total_amount.completeness")
    assert completeness is not None
    assert completeness.status == CheckStatus.ERROR
    assert not completeness.failed
    assert completeness.sample_failures == []
    assert "missing column total_amount on fact_orders" in completeness.message
    assert len(completeness.message) <= 200

    drift = report.get("fact_orders.schema_drift")
    assert drift is not None
    assert drift.status == CheckStatus.FAIL
    assert "total_amount" in drift.message
    assert any(
        row.get("kind") == "missing" and row.get("column") == "total_amount"
        for row in drift.sample_failures
    )
    for check_id in (
        "fact_orders.status.validity",
        "fact_orders.order_nk.uniqueness",
        "fact_orders.customer_sk.referential_integrity",
    ):
        sibling = report.get(check_id)
        assert sibling is not None
        assert sibling.status == CheckStatus.PASS
    assert report.check_ids == set(CHECK_SPECS)

    class _NoTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            raise AssertionError("ERROR checks must not resolve a target set")

    plan = compile_remediation_plan(
        report.model_copy(update={"checks": [completeness]}),
        Proposal(
            summary="Quarantine rows for a check that could not be evaluated.",
            root_cause_hypothesis="ERROR is not failed-check Quality Evidence.",
            candidate_actions=[
                CandidateAction(
                    action_id="quarantine_nulls",
                    evidence=[
                        QualityEvidence(
                            check_id=completeness.check_id,
                            contract_id=completeness.contract_id,
                        )
                    ],
                    rationale="This check never produced failed-row evidence.",
                )
            ],
            confidence=0.1,
        ),
        target_sets=_NoTargets(),
    )
    assert plan.blocked is True
    assert plan.items[0].kind == "non_executable"
    assert not any(item.kind == "executable" for item in plan.items)


def test_missing_table_returns_a_report() -> None:
    frames = _contracted_frames()
    del frames["fact_orders"]

    report = run_suite_on_frames(frames)

    drift = report.get("fact_orders.schema_drift")
    assert drift is not None
    assert drift.status == CheckStatus.FAIL
    assert drift.failed
    assert "missing table fact_orders" in drift.message
    assert any(row.get("kind") == "missing_table" for row in drift.sample_failures)

    completeness = report.get("fact_orders.total_amount.completeness")
    assert completeness is not None
    assert completeness.status == CheckStatus.ERROR
    assert completeness.sample_failures == []
    assert "missing table fact_orders" in completeness.message
    assert report.check_ids == set(CHECK_SPECS)
    assert "fact_orders.schema_drift" in report.failing_check_ids


def test_extra_column_returns_a_report_with_schema_drift() -> None:
    frames = _contracted_frames()
    frames["fact_orders"] = frames["fact_orders"].with_columns(pl.lit(1).alias("unexpected_col"))

    report = run_suite_on_frames(frames)

    drift = report.get("fact_orders.schema_drift")
    assert drift is not None
    assert drift.status == CheckStatus.FAIL
    assert "unexpected_col" in drift.message
    assert any(
        row.get("kind") == "extra" and row.get("column") == "unexpected_col"
        for row in drift.sample_failures
    )
    completeness = report.get("fact_orders.total_amount.completeness")
    assert completeness is not None
    assert completeness.status == CheckStatus.PASS
    assert report.check_ids == set(CHECK_SPECS)


def test_missing_parent_table_names_parent_in_ri_error() -> None:
    frames = _contracted_frames()
    del frames["dim_customer"]

    report = run_suite_on_frames(frames)

    ri = report.get("fact_orders.customer_sk.referential_integrity")
    assert ri is not None
    assert ri.status == CheckStatus.ERROR
    assert ri.sample_failures == []
    assert "missing table dim_customer" in ri.message
    status = report.get("fact_orders.status.validity")
    assert status is not None
    assert status.status == CheckStatus.PASS


def test_dropped_pk_names_column_in_ri_error() -> None:
    frames = _contracted_frames()
    frames["fact_orders"] = frames["fact_orders"].drop("order_id")

    report = run_suite_on_frames(frames)

    ri = report.get("fact_orders.customer_sk.referential_integrity")
    assert ri is not None
    assert ri.status == CheckStatus.ERROR
    assert "missing column order_id on fact_orders" in ri.message
    drift = report.get("fact_orders.schema_drift")
    assert drift is not None
    assert drift.status == CheckStatus.FAIL


def test_type_error_in_check_logic_still_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(self: CheckSpec, frames: object) -> pl.DataFrame:
        raise TypeError("check logic bug")

    monkeypatch.setattr(CheckSpec, "failed_rows", boom)
    with pytest.raises(TypeError, match="check logic bug"):
        run_suite_on_frames(_contracted_frames())


class _StubConnection:
    def __enter__(self) -> "_StubConnection":
        return self

    def __exit__(self, *args: object) -> None:
        return None


class _StubEngine:
    def connect(self) -> _StubConnection:
        return _StubConnection()


def test_load_frames_omits_undefined_warehouse_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    available = _contracted_frames()

    def fake_read(query: str, connection: object) -> pl.DataFrame:
        table = query.rsplit(".", 1)[-1].strip('"')
        if table == "fact_orders":
            raise ProgrammingError(
                query,
                {},
                UndefinedTable('relation "warehouse.fact_orders" does not exist'),
            )
        return available[table]

    monkeypatch.setattr(pl, "read_database", fake_read)

    loaded = load_frames(_StubEngine())  # type: ignore[arg-type]
    assert "fact_orders" not in loaded
    assert set(loaded) == set(TABLE_CONTRACTS) - {"fact_orders"}

    report = run_suite_on_frames(loaded)
    drift = report.get("fact_orders.schema_drift")
    assert drift is not None
    assert drift.status == CheckStatus.FAIL
    assert "missing table fact_orders" in drift.message
    completeness = report.get("fact_orders.total_amount.completeness")
    assert completeness is not None
    assert completeness.status == CheckStatus.ERROR


def test_load_frames_still_raises_other_database_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_read(query: str, connection: object) -> pl.DataFrame:
        raise ProgrammingError(query, {}, UniqueViolation("duplicate key"))

    monkeypatch.setattr(pl, "read_database", fake_read)
    with pytest.raises(ProgrammingError, match="duplicate key"):
        load_frames(_StubEngine())  # type: ignore[arg-type]


def test_empty_and_all_error_suites_are_not_all_pass() -> None:
    empty = QualitySuiteReport(checks=[], observed_columns={})
    assert empty.passed_count == 0
    assert empty.failed_count == 0
    assert empty.error_count == 0
    assert empty.incomplete is True
    assert "all checks passed" not in empty.outcome_summary().lower()

    spec = get_check_spec("fact_orders.total_amount.completeness")
    errored = CheckResult(
        check_id=spec.check_id,
        table=spec.table,
        column=spec.column,
        dimension=spec.dimension,
        status=CheckStatus.ERROR,
        n_failed=0,
        n_total=0,
        message=f"cannot evaluate {spec.check_id}: missing column total_amount",
        contract_id=spec.contract_id,
        predicate=spec.description,
    )
    all_error = QualitySuiteReport(checks=[errored], observed_columns={})
    assert all_error.passed_count == 0
    assert all_error.failed_count == 0
    assert all_error.error_count == 1
    assert all_error.incomplete is True
    assert "all checks passed" not in all_error.outcome_summary().lower()

    mixed_frames = _contracted_frames()
    mixed_frames["fact_orders"] = mixed_frames["fact_orders"].drop("total_amount")
    mixed = run_suite_on_frames(mixed_frames)
    assert mixed.error_count >= 1
    assert mixed.failed_count >= 1
    assert mixed.passed_count >= 1
    assert mixed.incomplete is True
    assert mixed.outcome_summary() != empty.outcome_summary()
    assert mixed.outcome_summary() != all_error.outcome_summary()

    failed = seeded_failure_report()
    passed = green_report()
    assert failed.failed_count >= 1
    assert failed.error_count == 0
    assert failed.incomplete is False
    assert passed.failed_count == 0
    assert passed.error_count == 0
    assert passed.incomplete is False
    assert "all checks passed" in passed.outcome_summary().lower()
    summaries = {
        empty.outcome_summary(),
        all_error.outcome_summary(),
        mixed.outcome_summary(),
        failed.outcome_summary(),
        passed.outcome_summary(),
    }
    assert len(summaries) == 5


def test_table_contract_quoting_seam_and_identifier_rejection() -> None:
    from airflow_dq_agent.contracts.tables import quote_ident, require_ident

    assert require_ident("order_id") == "order_id"
    assert quote_ident("order_id") == '"order_id"'
    assert TABLE_CONTRACTS["fact_orders"].quoted_qualified == '"warehouse"."fact_orders"'

    with pytest.raises(ValueError, match="invalid identifier"):
        require_ident("bad;drop")
    with pytest.raises(ValueError, match="invalid identifier"):
        quote_ident("bad;drop")

    bad_contract = TableContract.model_construct(
        table="bad;drop",
        schema_name="warehouse",
        grain="none",
        description="bad",
        columns=[],
        primary_key=[],
        foreign_keys=[],
    )
    with pytest.raises(ValueError, match="invalid identifier"):
        _ = bad_contract.quoted_qualified


def test_schema_drift_rows_evaluates_observed_columns_directly() -> None:
    from airflow_dq_agent.quality.predicates import schema_drift_rows

    spec = get_check_spec("dim_customer.schema_drift")
    matched = schema_drift_rows(
        spec, {"dim_customer": TABLE_CONTRACTS["dim_customer"].column_names}
    )
    assert matched.height == 0
    assert matched.columns == ["kind", "column"]

    missing_table = schema_drift_rows(spec, {})
    assert missing_table.to_dicts() == [{"kind": "missing_table", "column": "dim_customer"}]

    expected = TABLE_CONTRACTS["dim_customer"].column_names
    drifted = schema_drift_rows(
        spec,
        {
            "dim_customer": [
                *(c for c in expected if c not in {"email", "country"}),
                "z_extra",
                "a_extra",
            ]
        },
    )
    assert drifted.to_dicts() == [
        {"kind": "extra", "column": "a_extra"},
        {"kind": "extra", "column": "z_extra"},
        {"kind": "missing", "column": "country"},
        {"kind": "missing", "column": "email"},
    ]


def test_load_frames_projects_quoted_contract_columns_without_select_star(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    available = _contracted_frames()
    queries: list[str] = []

    def fake_read(query: str, connection: object) -> pl.DataFrame:
        queries.append(query)
        table = query.rsplit(".", 1)[-1].strip('"')
        return available[table]

    monkeypatch.setattr(pl, "read_database", fake_read)

    loaded = load_frames(_StubEngine())  # type: ignore[arg-type]

    assert set(loaded) == set(TABLE_CONTRACTS)
    assert queries
    for query in queries:
        assert "SELECT *" not in query
        assert 'FROM "warehouse".' in query
    orders_query = next(query for query in queries if '"fact_orders"' in query)
    assert orders_query == (
        'SELECT "order_id", "customer_sk", "order_ts", "status", "total_amount", "currency" '
        'FROM "warehouse"."fact_orders"'
    )


def test_read_quality_suite_sqlite_inspects_columns_and_projects_without_select_star(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    statements: list[str] = []
    read_queries: dict[str, str] = {}

    def capture_sql(_conn: Connection, _cursor: object, statement: str, *_: object) -> None:
        statements.append(statement)

    real_read_database = pl.read_database

    def spy_read_database(query: str, *args: object, **kwargs: object) -> pl.DataFrame:
        table = query.rsplit(".", 1)[-1].strip('"')
        read_queries[table] = query
        return real_read_database(query, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(pl, "read_database", spy_read_database)
    event.listen(engine, "before_cursor_execute", capture_sql)

    try:
        with engine.begin() as conn:
            conn.execute(text("ATTACH DATABASE ':memory:' AS warehouse"))
            conn.execute(
                text(
                    "CREATE TABLE warehouse.dim_customer ("
                    "customer_sk INTEGER, customer_nk TEXT, email TEXT, country TEXT, "
                    "signup_date TEXT, is_active INTEGER, "
                    "shadow_segment TEXT, huge_uncontracted_blob TEXT)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO warehouse.dim_customer VALUES "
                    "(1, 'C1', 'c1@example.test', 'US', '2025-01-01', 1, 'vip', 'blob')"
                )
            )
            conn.execute(
                text(
                    "CREATE TABLE warehouse.dim_product ("
                    "product_sk INTEGER, sku TEXT, category TEXT, unit_price REAL, active_flag INTEGER)"
                )
            )
            conn.execute(
                text("INSERT INTO warehouse.dim_product VALUES (1, 'S1', 'devices', 1.0, 1)")
            )
            conn.execute(
                text(
                    "CREATE TABLE warehouse.fact_orders ("
                    "order_id INTEGER, customer_sk INTEGER, order_ts TEXT, status TEXT, currency TEXT)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_orders VALUES "
                    "(1, 1, '2025-01-01T00:00:00', 'paid', 'USD')"
                )
            )
            conn.execute(
                text(
                    "CREATE TABLE warehouse.fact_order_items ("
                    "order_item_id INTEGER, order_id INTEGER, product_sk INTEGER, "
                    "qty INTEGER, unit_price REAL)"
                )
            )
            conn.execute(text("INSERT INTO warehouse.fact_order_items VALUES (1, 1, 1, 1, 1.0)"))
            conn.execute(text("CREATE TABLE warehouse.dim_site (only_unexpected_col TEXT)"))
            conn.execute(text("INSERT INTO warehouse.dim_site VALUES ('unexpected')"))
            conn.execute(
                text(
                    "CREATE TABLE warehouse.dim_patient ("
                    "patient_sk INTEGER, subject_id TEXT, site_sk INTEGER, "
                    "sex TEXT, birth_year INTEGER, enrolled_on TEXT)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO warehouse.dim_patient VALUES "
                    "(1, 'SUBJ1', 1, 'F', 1990, '2025-01-01')"
                )
            )
            conn.execute(
                text(
                    "CREATE TABLE warehouse.fact_visits ("
                    "visit_id INTEGER, patient_sk INTEGER, visit_code TEXT, "
                    "window_start TEXT, window_end TEXT, visit_date TEXT, status TEXT)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_visits VALUES "
                    "(1, 1, 'SCR', '2025-01-01', '2025-01-02', '2025-01-01', 'completed')"
                )
            )
            # Deliberately omit warehouse.fact_adverse_events to trigger NoSuchTableError.

        statements.clear()
        report = read_quality_suite(engine)
    finally:
        engine.dispose()

    assert read_queries
    assert all("SELECT *" not in sql for sql in statements)
    assert all("SELECT *" not in sql for sql in read_queries.values())

    assert "shadow_segment" not in read_queries["dim_customer"]
    assert "huge_uncontracted_blob" not in read_queries["dim_customer"]
    assert "shadow_segment" in report.observed_columns["dim_customer"]
    assert "huge_uncontracted_blob" in report.observed_columns["dim_customer"]
    cust_drift = report.get("dim_customer.schema_drift")
    assert cust_drift is not None and cust_drift.failed
    assert {row["column"] for row in cust_drift.sample_failures} == {
        "shadow_segment",
        "huge_uncontracted_blob",
    }
    cust_email = report.get("dim_customer.email.validity")
    assert cust_email is not None and cust_email.status == CheckStatus.PASS

    assert "total_amount" not in read_queries["fact_orders"]
    assert "total_amount" not in report.observed_columns["fact_orders"]
    orders_completeness = report.get("fact_orders.total_amount.completeness")
    assert orders_completeness is not None
    assert orders_completeness.status == CheckStatus.ERROR
    orders_drift = report.get("fact_orders.schema_drift")
    assert orders_drift is not None and orders_drift.failed
    assert any(
        row["kind"] == "missing" and row["column"] == "total_amount"
        for row in orders_drift.sample_failures
    )

    assert "dim_site" not in read_queries
    assert report.observed_columns["dim_site"] == ["only_unexpected_col"]
    site_drift = report.get("dim_site.schema_drift")
    assert site_drift is not None and site_drift.failed
    assert any(
        row["kind"] == "extra" and row["column"] == "only_unexpected_col"
        for row in site_drift.sample_failures
    )
    patient_site_ri = report.get("dim_patient.site_sk.referential_integrity")
    assert patient_site_ri is not None
    assert patient_site_ri.status == CheckStatus.ERROR
    assert "missing column site_sk on dim_site" in patient_site_ri.message

    assert "fact_adverse_events" not in read_queries
    assert "fact_adverse_events" not in report.observed_columns
    ae_drift = report.get("fact_adverse_events.schema_drift")
    assert ae_drift is not None and ae_drift.failed
    assert ae_drift.sample_failures == [{"kind": "missing_table", "column": "fact_adverse_events"}]
    ae_severity = report.get("fact_adverse_events.severity.validity")
    assert ae_severity is not None and ae_severity.status == CheckStatus.ERROR


def test_run_suite_on_frames_evaluates_schema_drift_from_observed_columns_directly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    frames = _contracted_frames()
    frames["dim_site"] = pl.DataFrame()
    observed = {table: list(df.columns) for table, df in frames.items()}
    observed["dim_customer"] = [*observed["dim_customer"], "shadow_segment"]
    observed["dim_site"] = ["only_unexpected_col"]

    original_failed_rows = CheckSpec.failed_rows

    def guard_schema_drift(self: CheckSpec, input_frames: object) -> pl.DataFrame:
        if self.dimension.value == "schema_drift":
            raise AssertionError("schema_drift must evaluate directly on observed_columns")
        return original_failed_rows(self, input_frames)  # type: ignore[arg-type]

    monkeypatch.setattr(CheckSpec, "failed_rows", guard_schema_drift)

    report = run_suite_on_frames(frames, observed_columns=observed)

    cust_drift = report.get("dim_customer.schema_drift")
    assert cust_drift is not None and cust_drift.failed
    assert cust_drift.sample_failures == [{"kind": "extra", "column": "shadow_segment"}]
    site_drift = report.get("dim_site.schema_drift")
    assert site_drift is not None and site_drift.failed
    assert report.observed_columns["dim_customer"] == observed["dim_customer"]


def test_projected_columns_and_read_quality_suite_propagate_contract_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from airflow_dq_agent.quality.suite import build_projection_query, projected_columns

    empty_contract = TableContract.model_construct(
        table="empty_tbl",
        schema_name="warehouse",
        grain="none",
        description="empty",
        columns=[],
        primary_key=[],
        foreign_keys=[],
    )
    with pytest.raises(ValueError, match="declares no columns to project"):
        projected_columns(empty_contract)
    with pytest.raises(ValueError, match="has no columns to project"):
        build_projection_query(empty_contract, ())

    bad_contract = TableContract.model_construct(
        table="bad;drop",
        schema_name="warehouse",
        grain="none",
        description="bad",
        columns=[],
        primary_key=["id"],
        foreign_keys=[],
    )
    with pytest.raises(ValueError, match="invalid identifier"):
        build_projection_query(bad_contract, ("id",))

    monkeypatch.setitem(TABLE_CONTRACTS, "empty_tbl", empty_contract)
    with pytest.raises(ValueError, match="declares no columns to project"):
        read_quality_suite(_StubEngine())  # type: ignore[arg-type]

    monkeypatch.delitem(TABLE_CONTRACTS, "empty_tbl")
    monkeypatch.setitem(TABLE_CONTRACTS, "bad_tbl", bad_contract)
    with pytest.raises(ValueError, match="invalid identifier"):
        read_quality_suite(_StubEngine())  # type: ignore[arg-type]


def test_read_quality_suite_still_wraps_connection_value_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_read(query: str, connection: object) -> pl.DataFrame:
        raise ValueError("driver connection failure")

    monkeypatch.setattr(pl, "read_database", fail_read)
    with pytest.raises(RuntimeError, match=f"^{READ_CONNECTION_FAILED}$"):
        read_quality_suite(_StubEngine())  # type: ignore[arg-type]
