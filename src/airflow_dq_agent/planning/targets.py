"""Exact target-set selection for controlled remediation plan items."""

from __future__ import annotations

from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from airflow_dq_agent.action_definitions import _require_positive_int, get_governed_action
from airflow_dq_agent.config import DEFAULT_MAX_TARGET_ROWS
from airflow_dq_agent.contracts.fingerprints import canonical_fingerprint
from airflow_dq_agent.contracts.models import ExecutablePlanItem, TargetSet
from airflow_dq_agent.warehouse.db import WarehouseBinding, make_engine


class TargetSetLimitExceededError(ValueError):
    """Raised when a remediation target set exceeds the configured row safety cap."""


def _fingerprint_target_rows(table: str, rows: list[tuple[Any, ...]]) -> str:
    """Fingerprint ordered primary-key tuples without retaining them in a plan or audit event."""
    return canonical_fingerprint({"table": table, "primary_keys": rows})


class PostgresTargetSetResolver:
    """Read controlled targets at compile time and lock/recheck them at apply time."""

    def __init__(
        self,
        binding: WarehouseBinding | None = None,
        *,
        engine: Engine | None = None,
        dsn: str | None = None,
        max_target_rows: int | None = None,
    ) -> None:
        if sum(value is not None for value in (binding, engine, dsn)) > 1:
            raise ValueError("PostgresTargetSetResolver accepts one of binding, engine, or dsn")
        self._max_target_rows = (
            DEFAULT_MAX_TARGET_ROWS
            if max_target_rows is None
            else _require_positive_int("max_target_rows", max_target_rows)
        )
        self._binding = (
            binding
            if binding is not None
            else WarehouseBinding(engine if engine is not None else make_engine(dsn))
        )

    @property
    def binding(self) -> WarehouseBinding:
        return self._binding

    @property
    def warehouse_environment_id(self) -> str:
        return self._binding.environment_id

    @property
    def max_target_rows(self) -> int:
        return self._max_target_rows

    def resolve(
        self,
        *,
        report_run_id: str,
        check_id: str,
        action_id: str,
        table: str,
        params: dict[str, object],
    ) -> TargetSet:
        """Return the exact current controlled target summary for plan compilation."""
        del report_run_id, check_id
        cap = self._max_target_rows
        rendered = get_governed_action(action_id).render(
            table=table, params=params, run_id="target-set", target_row_limit=cap + 1
        )
        with self._binding.engine.connect() as connection:
            return self._select(
                connection, rendered.target_sql, rendered.target_params, table, max_rows=cap
            )

    def _resolve_existing_item(
        self, connection: Connection, item: ExecutablePlanItem, *, run_id: str
    ) -> TargetSet:
        cap = item.target_set.count
        rendered = get_governed_action(item.action_id).render(
            table=item.table, params=item.params, run_id=run_id, target_row_limit=cap + 1
        )
        return self._select(
            connection, rendered.target_sql, rendered.target_params, item.table, max_rows=cap
        )

    def lock_and_resolve(self, connection: Connection, item: ExecutablePlanItem) -> TargetSet:
        """Recheck the admitted target set inside the apply transaction.

        PostgreSQL row locks (FOR UPDATE / FOR SHARE) require UPDATE on the
        source table. dq_apply is SELECT-only there, so the apply transaction's
        SERIALIZABLE isolation is what freezes the snapshot.
        """
        return self._resolve_existing_item(connection, item, run_id="apply")

    def resolve_item(self, connection: Connection, item: ExecutablePlanItem) -> TargetSet:
        """Recompute a target summary in a read-only dry-run transaction."""
        return self._resolve_existing_item(connection, item, run_id="dry-run")

    @staticmethod
    def _select(
        connection: Connection,
        target_sql: str | None,
        params: dict[str, Any],
        table: str,
        *,
        max_rows: int,
    ) -> TargetSet:
        if target_sql is None:
            return TargetSet(count=0, fingerprint=_fingerprint_target_rows(table, []))
        rows = [tuple(row) for row in connection.execute(text(target_sql), params)]
        if len(rows) > max_rows:
            raise TargetSetLimitExceededError(
                f"target set for {table} exceeded safety cap of {max_rows} rows"
            )
        return TargetSet(count=len(rows), fingerprint=_fingerprint_target_rows(table, rows))
