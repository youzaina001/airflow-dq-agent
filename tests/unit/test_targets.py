"""Unit tests for bounded target-set rendering and PostgresTargetSetResolver."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Connection, Engine
from tests.settings_isolation import isolated_settings, use_settings_without_dotenv

from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.config import DEFAULT_MAX_TARGET_ROWS, Settings
from airflow_dq_agent.contracts.fingerprints import canonical_fingerprint
from airflow_dq_agent.contracts.models import ExecutablePlanItem, QualityEvidence, TargetSet
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS
from airflow_dq_agent.planning.targets import (
    DEFAULT_MAX_TARGET_ROWS as TARGETS_DEFAULT_MAX_TARGET_ROWS,
)
from airflow_dq_agent.planning.targets import (
    PostgresTargetSetResolver,
    TargetSetLimitExceededError,
)


def _orders_item(*, count: int, rows: list[tuple[int]]) -> ExecutablePlanItem:
    return ExecutablePlanItem(
        item_id="candidate-0",
        action_id="quarantine_nulls",
        table="fact_orders",
        params={"column": "total_amount", "pk_column": "order_id"},
        evidence=(
            QualityEvidence(
                check_id="fact_orders.total_amount.completeness",
                contract_id="warehouse.fact_orders",
            ),
        ),
        target_set=TargetSet(
            count=count,
            fingerprint=canonical_fingerprint({"table": "fact_orders", "primary_keys": rows}),
        ),
        policy_fingerprint="policy:orders-null-v1",
    )


def _sqlite_orders_engine() -> tuple[Engine, list[tuple[str, Any]]]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    captured: list[tuple[str, Any]] = []

    def capture_sql(
        _conn: Connection, _cursor: object, statement: str, parameters: Any, *_rest: object
    ) -> None:
        captured.append((statement, parameters))

    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS warehouse"))
        conn.execute(
            text(
                "CREATE TABLE warehouse.fact_orders ("
                "order_id INTEGER PRIMARY KEY, "
                "customer_sk INTEGER, "
                "order_ts TEXT, "
                "status TEXT, "
                "total_amount REAL, "
                "currency TEXT)"
            )
        )
    event.listen(engine, "before_cursor_execute", capture_sql)
    return engine, captured


def _param_values(parameters: Any) -> list[Any]:
    if isinstance(parameters, dict):
        return list(parameters.values())
    if isinstance(parameters, (list, tuple)):
        return list(parameters)
    return [parameters]


def test_settings_max_target_rows_defaults_reads_env_and_rejects_non_positive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert DEFAULT_MAX_TARGET_ROWS == 100_000
    assert TARGETS_DEFAULT_MAX_TARGET_ROWS == DEFAULT_MAX_TARGET_ROWS
    assert isolated_settings().max_target_rows == DEFAULT_MAX_TARGET_ROWS

    use_settings_without_dotenv(monkeypatch)
    monkeypatch.setenv("MAX_TARGET_ROWS", "2")
    assert Settings().max_target_rows == 2

    for bad in ("0", "-5"):
        monkeypatch.setenv("MAX_TARGET_ROWS", bad)
        with pytest.raises(ValidationError):
            Settings()


@pytest.mark.parametrize(
    ("action_id", "table", "params"),
    [
        ("quarantine_nulls", "fact_orders", {"column": "total_amount", "pk_column": "order_id"}),
        (
            "quarantine_invalids",
            "fact_orders",
            {
                "check_id": "fact_orders.status.validity",
                "column": "status",
                "pk_column": "order_id",
            },
        ),
        (
            "quarantine_orphans",
            "fact_orders",
            {
                "fk_column": "customer_sk",
                "ref_table": "dim_customer",
                "ref_column": "customer_sk",
                "pk_column": "order_id",
            },
        ),
        (
            "dedupe_keep_min_pk",
            "fact_orders",
            {"business_key": ["customer_sk", "order_ts"], "pk_column": "order_id"},
        ),
        ("null_fill", "fact_orders", {"column": "total_amount", "fill_value": 0.0}),
    ],
)
def test_governed_action_render_attaches_limit_and_row_limit_param(
    action_id: str, table: str, params: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    if action_id == "null_fill":
        monkeypatch.setitem(
            TABLE_CONTRACTS,
            table,
            TABLE_CONTRACTS[table].model_copy(update={"allow_null_fill": True}),
        )
    action = get_governed_action(action_id)

    default_step = action.render(table=table, params=params, run_id="render-default")
    assert default_step.target_sql is not None
    assert default_step.target_sql.endswith("LIMIT :row_limit")
    assert default_step.target_params == {"row_limit": DEFAULT_MAX_TARGET_ROWS + 1}

    bounded_step = action.render(
        table=table, params=params, run_id="render-bounded", target_row_limit=17
    )
    assert bounded_step.target_sql is not None
    assert bounded_step.target_sql.endswith("LIMIT :row_limit")
    assert bounded_step.target_params == {"row_limit": 17}


@pytest.mark.parametrize(
    ("action_id", "params"),
    [
        ("no_op_alert", {"check_id": "fact_orders.total_amount.completeness"}),
        ("schema_drift_ticket", {"check_id": "fact_orders.schema_drift"}),
    ],
)
def test_governed_action_render_leaves_noop_without_target_sql_or_params(
    action_id: str, params: dict[str, Any]
) -> None:
    action = get_governed_action(action_id)

    default_step = action.render(table="fact_orders", params=params, run_id="render-noop")
    bounded_step = action.render(
        table="fact_orders", params=params, run_id="render-noop", target_row_limit=5
    )

    assert default_step.target_sql is None
    assert default_step.target_params == {}
    assert bounded_step.target_sql is None
    assert bounded_step.target_params == {}


@pytest.mark.parametrize("bad_limit", [0, -1, True, False])
def test_governed_action_render_rejects_invalid_target_row_limit(bad_limit: object) -> None:
    action = get_governed_action("quarantine_nulls")

    with pytest.raises(ValueError, match="target_row_limit must be a positive integer"):
        action.render(
            table="fact_orders",
            params={"column": "total_amount", "pk_column": "order_id"},
            run_id="bad-limit",
            target_row_limit=bad_limit,  # type: ignore[arg-type]
        )


def test_postgres_target_resolver_ignores_settings_and_validates_max_target_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.setenv("MAX_TARGET_ROWS", "2")
    engine = create_engine("sqlite+pysqlite:///:memory:")
    try:
        assert Settings().max_target_rows == 2
        resolver = PostgresTargetSetResolver(engine=engine)
        assert resolver.max_target_rows == DEFAULT_MAX_TARGET_ROWS

        explicit = PostgresTargetSetResolver(engine=engine, max_target_rows=7)
        assert explicit.max_target_rows == 7

        for bad_cap in (0, -1, True, False):
            with pytest.raises(ValueError, match="max_target_rows must be a positive integer"):
                PostgresTargetSetResolver(
                    engine=engine,
                    max_target_rows=bad_cap,  # type: ignore[arg-type]
                )
    finally:
        engine.dispose()


def test_postgres_target_resolver_resolve_executes_limit_and_fails_closed_on_sqlite() -> None:
    engine, captured = _sqlite_orders_engine()
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_orders VALUES "
                    "(1, 1, '2025-01-01', 'paid', NULL, 'USD'), "
                    "(2, 1, '2025-01-01', 'paid', NULL, 'USD'), "
                    "(3, 1, '2025-01-01', 'paid', NULL, 'USD'), "
                    "(4, 1, '2025-01-01', 'paid', 12.5, 'USD')"
                )
            )
        resolver = PostgresTargetSetResolver(engine=engine, max_target_rows=3)

        captured.clear()
        resolved = resolver.resolve(
            report_run_id="run-1",
            check_id="fact_orders.total_amount.completeness",
            action_id="quarantine_nulls",
            table="fact_orders",
            params={"column": "total_amount", "pk_column": "order_id"},
        )

        assert resolved == TargetSet(
            count=3,
            fingerprint=canonical_fingerprint(
                {"table": "fact_orders", "primary_keys": [(1,), (2,), (3,)]}
            ),
        )
        assert len(captured) == 1
        sql, params = captured[0]
        assert "LIMIT" in sql
        assert _param_values(params) == [4]

        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_orders VALUES "
                    "(5, 1, '2025-01-01', 'paid', NULL, 'USD'), "
                    "(6, 1, '2025-01-01', 'paid', NULL, 'USD')"
                )
            )

        captured.clear()
        with pytest.raises(TargetSetLimitExceededError, match="exceeded safety cap of 3 rows"):
            resolver.resolve(
                report_run_id="run-2",
                check_id="fact_orders.total_amount.completeness",
                action_id="quarantine_nulls",
                table="fact_orders",
                params={"column": "total_amount", "pk_column": "order_id"},
            )

        assert len(captured) == 1
        sql, params = captured[0]
        assert "LIMIT" in sql
        assert _param_values(params) == [4]
    finally:
        engine.dispose()


def test_recheck_uses_item_count_plus_one_cap() -> None:
    engine, captured = _sqlite_orders_engine()
    try:
        resolver = PostgresTargetSetResolver(engine=engine, max_target_rows=100_000)
        zero_item = _orders_item(count=0, rows=[])

        with engine.connect() as conn:
            captured.clear()
            assert resolver.recheck(conn, zero_item) == zero_item.target_set
        assert len(captured) == 1
        sql, params = captured[0]
        assert "LIMIT" in sql
        assert _param_values(params) == [1]

        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_orders VALUES "
                    "(1, 1, '2025-01-01', 'paid', NULL, 'USD')"
                )
            )

        with engine.connect() as conn:
            captured.clear()
            with pytest.raises(TargetSetLimitExceededError, match="exceeded safety cap of 0 rows"):
                resolver.recheck(conn, zero_item)
        assert len(captured) == 1
        sql, params = captured[0]
        assert "LIMIT" in sql
        assert _param_values(params) == [1]

        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_orders VALUES "
                    "(2, 1, '2025-01-01', 'paid', NULL, 'USD')"
                )
            )
        two_item = _orders_item(count=2, rows=[(1,), (2,)])

        with engine.connect() as conn:
            captured.clear()
            assert resolver.recheck(conn, two_item) == two_item.target_set
        assert len(captured) == 1
        sql, params = captured[0]
        assert "LIMIT" in sql
        assert _param_values(params) == [3]

        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_orders VALUES "
                    "(3, 1, '2025-01-01', 'paid', NULL, 'USD')"
                )
            )

        with engine.connect() as conn:
            captured.clear()
            with pytest.raises(TargetSetLimitExceededError, match="exceeded safety cap of 2 rows"):
                resolver.recheck(conn, two_item)
        assert len(captured) == 1
        sql, params = captured[0]
        assert "LIMIT" in sql
        assert _param_values(params) == [3]
    finally:
        engine.dispose()


def test_postgres_target_resolver_noop_actions_return_zero_without_sql() -> None:
    engine, captured = _sqlite_orders_engine()
    try:
        resolver = PostgresTargetSetResolver(engine=engine, max_target_rows=1)
        captured.clear()
        drift_target = resolver.resolve(
            report_run_id="run-1",
            check_id="fact_orders.schema_drift",
            action_id="schema_drift_ticket",
            table="fact_orders",
            params={"check_id": "fact_orders.schema_drift"},
        )
        alert_target = resolver.resolve(
            report_run_id="run-1",
            check_id="fact_orders.total_amount.completeness",
            action_id="no_op_alert",
            table="fact_orders",
            params={"check_id": "fact_orders.total_amount.completeness"},
        )

        expected = TargetSet(
            count=0,
            fingerprint=canonical_fingerprint({"table": "fact_orders", "primary_keys": []}),
        )
        assert drift_target == expected
        assert alert_target == expected
        assert captured == []
    finally:
        engine.dispose()


def test_postgres_target_resolver_resolve_with_keys_matches_resolve_and_enforces_cap() -> None:
    engine, captured = _sqlite_orders_engine()
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_orders VALUES "
                    "(1, 1, '2025-01-01', 'paid', NULL, 'USD'), "
                    "(2, 1, '2025-01-01', 'paid', NULL, 'USD'), "
                    "(3, 1, '2025-01-01', 'paid', 12.5, 'USD')"
                )
            )
        resolver = PostgresTargetSetResolver(engine=engine, max_target_rows=2)

        captured.clear()
        target_set, keys = resolver.resolve_with_keys(
            report_run_id="run-1",
            check_id="fact_orders.total_amount.completeness",
            action_id="quarantine_nulls",
            table="fact_orders",
            params={"column": "total_amount", "pk_column": "order_id"},
        )
        assert len(captured) == 1
        assert keys == frozenset({(1,), (2,)})
        assert target_set == resolver.resolve(
            report_run_id="run-1",
            check_id="fact_orders.total_amount.completeness",
            action_id="quarantine_nulls",
            table="fact_orders",
            params={"column": "total_amount", "pk_column": "order_id"},
        )

        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.fact_orders VALUES "
                    "(4, 1, '2025-01-01', 'paid', NULL, 'USD')"
                )
            )
        with pytest.raises(TargetSetLimitExceededError, match="exceeded safety cap of 2 rows"):
            resolver.resolve_with_keys(
                report_run_id="run-2",
                check_id="fact_orders.total_amount.completeness",
                action_id="quarantine_nulls",
                table="fact_orders",
                params={"column": "total_amount", "pk_column": "order_id"},
            )
    finally:
        engine.dispose()


def test_postgres_target_resolver_resolve_with_keys_noop_returns_empty_keys() -> None:
    engine, captured = _sqlite_orders_engine()
    try:
        resolver = PostgresTargetSetResolver(engine=engine, max_target_rows=1)
        captured.clear()
        target_set, keys = resolver.resolve_with_keys(
            report_run_id="run-1",
            check_id="fact_orders.schema_drift",
            action_id="schema_drift_ticket",
            table="fact_orders",
            params={"check_id": "fact_orders.schema_drift"},
        )
        assert target_set == TargetSet(
            count=0,
            fingerprint=canonical_fingerprint({"table": "fact_orders", "primary_keys": []}),
        )
        assert keys == frozenset()
        assert captured == []
    finally:
        engine.dispose()
