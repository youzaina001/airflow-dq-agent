"""Deterministic quality suite. Polars + SQL. The agent does not run this."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import polars as pl
from psycopg.errors import UndefinedTable
from sqlalchemy import inspect
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import NoInspectionAvailable, NoSuchTableError, SQLAlchemyError

from airflow_dq_agent.contracts.fingerprints import report_payload_fingerprint
from airflow_dq_agent.contracts.models import (
    CheckResult,
    CheckStatus,
    Dimension,
    QualitySuiteReport,
)
from airflow_dq_agent.contracts.tables import (
    TABLE_CONTRACTS,
    TableContract,
    get_table_contract,
    quote_ident,
)
from airflow_dq_agent.quality.predicates import schema_drift_rows
from airflow_dq_agent.quality.registry import CHECK_SPECS, CheckSpec
from airflow_dq_agent.warehouse.db import (
    make_engine,
    raise_read_connection_failed,
    resolve_read_dsn,
)

if TYPE_CHECKING:
    from airflow_dq_agent.traces.writer import AuditSink

SAMPLE = 20


def _result(
    spec: CheckSpec,
    *,
    failed: pl.DataFrame | list[dict[str, Any]],
    n_total: int,
    message: str,
    status: CheckStatus | None = None,
) -> CheckResult:
    if isinstance(failed, pl.DataFrame):
        rows = failed.head(SAMPLE).to_dicts()
        n_failed = failed.height
    else:
        rows = failed[:SAMPLE]
        n_failed = len(failed)
    resolved = status or (CheckStatus.FAIL if n_failed else CheckStatus.PASS)
    return CheckResult(
        check_id=spec.check_id,
        table=spec.table,
        column=spec.column,
        dimension=spec.dimension,
        status=resolved,
        n_failed=n_failed,
        n_total=n_total,
        sample_failures=rows,
        message=message,
        contract_id=spec.contract_id,
        predicate=spec.description,
    )


def _jsonable(df: pl.DataFrame) -> pl.DataFrame:
    """Dates/datetimes become strings so CheckResult can serialize."""
    casts: list[pl.Expr] = []
    for name, dtype in zip(df.columns, df.dtypes, strict=True):
        if dtype in (pl.Date, pl.Datetime, pl.Time, pl.Duration):
            casts.append(pl.col(name).cast(pl.String).alias(name))
    return df.with_columns(casts) if casts else df


def _is_undefined_table(exc: BaseException) -> bool:
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, UndefinedTable):
            return True
        orig = getattr(current, "orig", None)
        if isinstance(orig, BaseException) and orig is not current:
            current = orig
            continue
        current = current.__cause__
    return False


def projected_columns(contract: TableContract) -> tuple[str, ...]:
    """Return the deduplicated column projection required by a table contract and its checks."""
    columns: list[str] = [*contract.primary_key, *contract.column_names]
    for spec in CHECK_SPECS.values():
        if spec.table == contract.table and spec.dimension is not Dimension.SCHEMA_DRIFT:
            columns.extend(_needed_columns(spec))
    unique = tuple(dict.fromkeys(columns))
    if not unique:
        raise ValueError(f"table contract {contract.table!r} declares no columns to project")
    return unique


def build_projection_query(contract: TableContract, columns: Sequence[str]) -> str:
    """Build a quoted, explicitly projected SELECT query for one table contract."""
    if not columns:
        raise ValueError(f"table contract {contract.table!r} has no columns to project")
    quoted_cols = ", ".join(quote_ident(col) for col in columns)
    return f"SELECT {quoted_cols} FROM {contract.quoted_qualified}"


def _build_table_projections() -> dict[str, tuple[tuple[str, ...], str]]:
    projections: dict[str, tuple[tuple[str, ...], str]] = {}
    for table, contract in TABLE_CONTRACTS.items():
        required = projected_columns(contract)
        projections[table] = (required, build_projection_query(contract, required))
    return projections


def _fetch_observed_columns(conn: Connection, contract: TableContract) -> list[str] | None:
    try:
        inspector = inspect(conn)
    except NoInspectionAvailable:
        return None
    columns = inspector.get_columns(contract.table, schema=contract.schema_name)
    return [str(col["name"]) for col in columns]


def load_frames_and_observed_columns(
    engine: Engine,
    *,
    projections: Mapping[str, tuple[tuple[str, ...], str]] | None = None,
) -> tuple[dict[str, pl.DataFrame], dict[str, list[str]]]:
    """Load contracted columns per table while capturing observed DB columns for drift."""
    resolved_projections = _build_table_projections() if projections is None else projections
    frames: dict[str, pl.DataFrame] = {}
    observed_by_table: dict[str, list[str]] = {}
    for table, contract in TABLE_CONTRACTS.items():
        required, default_query = resolved_projections[table]
        with engine.connect() as conn:
            try:
                observed = _fetch_observed_columns(conn, contract)
            except NoSuchTableError:
                continue
            if observed is not None:
                selected = tuple(col for col in required if col in set(observed))
                if not selected:
                    frames[table] = pl.DataFrame()
                    observed_by_table[table] = observed
                    continue
                query = build_projection_query(contract, selected)
            else:
                query = default_query
            try:
                frame = pl.read_database(query, connection=conn)
            except Exception as exc:
                if _is_undefined_table(exc):
                    continue
                raise
            frames[table] = frame
            observed_by_table[table] = observed if observed is not None else list(frame.columns)
    return frames, observed_by_table


def load_frames(engine: Engine) -> dict[str, pl.DataFrame]:
    frames, _ = load_frames_and_observed_columns(engine)
    return frames


def _frame_observed_columns(frames: Mapping[str, pl.DataFrame]) -> dict[str, list[str]]:
    return {name: list(df.columns) for name, df in frames.items()}


def observed_columns(frames: Mapping[str, pl.DataFrame]) -> dict[str, list[str]]:
    return _frame_observed_columns(frames)


def _n_total(
    spec: CheckSpec,
    frames: Mapping[str, pl.DataFrame],
    observed_by_table: Mapping[str, Sequence[str]],
) -> int:
    if spec.dimension is Dimension.SCHEMA_DRIFT:
        expected = set(get_table_contract(spec.table).column_names)
        observed = set(observed_by_table.get(spec.table, ()))
        return len(expected | observed)
    return frames[spec.table].height


def _message(spec: CheckSpec, failed: pl.DataFrame, n_total: int) -> str:
    n_failed = failed.height
    if spec.dimension is Dimension.COMPLETENESS:
        return f"{n_failed}/{n_total} null {spec.column} on {spec.table}"
    if spec.dimension is Dimension.VALIDITY:
        if spec.contains == "@":
            return f"{n_failed} emails missing @"
        if spec.window_start_column:
            return f"{n_failed} visits outside window"
        return f"{n_failed} illegal {spec.column} values"
    if spec.dimension is Dimension.UNIQUENESS:
        keys = ", ".join(spec.business_key or [])
        return f"{n_failed} rows share ({keys})"
    if spec.dimension is Dimension.REFERENTIAL_INTEGRITY:
        return f"{n_failed} orphan {spec.column} on {spec.table}"
    if spec.dimension is Dimension.SCHEMA_DRIFT:
        if n_failed:
            rows = failed.to_dicts()
            if any(row["kind"] == "missing_table" for row in rows):
                return f"drift on {spec.table}: missing table {spec.table}"
            extra = [row["column"] for row in rows if row["kind"] == "extra"]
            missing = [row["column"] for row in rows if row["kind"] == "missing"]
            return f"drift on {spec.table}: extra={extra} missing={missing}"
        contract = get_table_contract(spec.table)
        return f"{spec.table} matches contract ({len(contract.column_names)} columns)"
    return spec.description


def _needed_columns(spec: CheckSpec) -> list[str]:
    names: list[str] = []
    if spec.column:
        names.append(spec.column)
    if spec.business_key:
        names.extend(spec.business_key)
    if spec.window_start_column:
        names.append(spec.window_start_column)
    if spec.window_end_column:
        names.append(spec.window_end_column)
    if spec.dimension is Dimension.REFERENTIAL_INTEGRITY:
        names.extend(get_table_contract(spec.table).primary_key)
    return list(dict.fromkeys(names))


def _structural_error_message(spec: CheckSpec, frames: Mapping[str, pl.DataFrame]) -> str | None:
    if spec.table not in frames:
        return f"cannot evaluate {spec.check_id}: missing table {spec.table}"[:200]
    observed = set(frames[spec.table].columns)
    missing = next((name for name in _needed_columns(spec) if name not in observed), None)
    if missing:
        return f"cannot evaluate {spec.check_id}: missing column {missing} on {spec.table}"[:200]
    if spec.dimension is Dimension.REFERENTIAL_INTEGRITY and spec.column:
        for fk_col, ref_table, ref_column in get_table_contract(spec.table).foreign_keys:
            if fk_col != spec.column:
                continue
            if ref_table not in frames:
                return f"cannot evaluate {spec.check_id}: missing table {ref_table}"[:200]
            if ref_column not in frames[ref_table].columns:
                return (
                    f"cannot evaluate {spec.check_id}: missing column {ref_column} on {ref_table}"
                )[:200]
    return None


def run_suite_on_frames(
    frames: Mapping[str, pl.DataFrame],
    *,
    observed_columns: Mapping[str, Sequence[str]] | None = None,
) -> QualitySuiteReport:
    resolved_observed: dict[str, list[str]] = (
        {name: list(cols) for name, cols in observed_columns.items()}
        if observed_columns is not None
        else _frame_observed_columns(frames)
    )
    checks: list[CheckResult] = []
    for spec in CHECK_SPECS.values():
        if spec.dimension is not Dimension.SCHEMA_DRIFT:
            reason = _structural_error_message(spec, frames)
            if reason:
                checks.append(
                    _result(
                        spec,
                        failed=[],
                        n_total=0,
                        message=reason,
                        status=CheckStatus.ERROR,
                    )
                )
                continue
        try:
            if spec.dimension is Dimension.SCHEMA_DRIFT and observed_columns is not None:
                evaluated = schema_drift_rows(spec, resolved_observed)
            else:
                evaluated = spec.failed_rows(frames)
        except (KeyError, pl.exceptions.ColumnNotFoundError) as exc:
            checks.append(
                _result(
                    spec,
                    failed=[],
                    n_total=0,
                    message=f"cannot evaluate {spec.check_id}: {type(exc).__name__}"[:200],
                    status=CheckStatus.ERROR,
                )
            )
            continue
        failed = _jsonable(evaluated)
        n_total = _n_total(spec, frames, resolved_observed)
        checks.append(
            _result(spec, failed=failed, n_total=n_total, message=_message(spec, failed, n_total))
        )
    report = QualitySuiteReport(
        run_id=uuid4().hex,
        checks=checks,
        observed_columns=resolved_observed,
    )
    return report.model_copy(update={"fingerprint": report_payload_fingerprint(report)})


def read_quality_suite(engine: Engine) -> QualitySuiteReport:
    """Read contracted warehouse tables from an engine and evaluate the quality suite."""
    projections = _build_table_projections()
    try:
        frames, observed = load_frames_and_observed_columns(engine, projections=projections)
    except (SQLAlchemyError, ValueError):
        raise_read_connection_failed()
    return run_suite_on_frames(frames, observed_columns=observed)


def run_quality_suite(
    dsn: str | None = None,
    *,
    read_engine: Engine | None = None,
    audit_sink: AuditSink | None = None,
) -> QualitySuiteReport:
    """Run the suite and record its audit event.

    Thin LedgerLens compatibility adapter over read_quality_suite(engine) and AuditTrail.
    A caller may supply a ready read engine and an audit sink together; the caller owns
    their lifetime. Supplying one without the other, or a DSN beside a read engine, is
    refused so nothing supplied is silently ignored. Supplying neither uses the DSN default.
    """
    supplied = _check_supplied(dsn, read_engine, audit_sink)
    if supplied:
        assert read_engine is not None
        engine = read_engine
    else:
        try:
            engine = make_engine(resolve_read_dsn(dsn))
        except (SQLAlchemyError, ValueError):
            raise_read_connection_failed()
    try:
        report = read_quality_suite(engine)
    finally:
        if not supplied:
            engine.dispose()
    # In HITL mode this is a required Postgres audit write; shadow mode retains the
    # supplementary JSONL event only.  Either way per-check samples never leave the
    # quality process for durable audit.  A supplied sink is always written, and its
    # failure propagates before the JSONL mirror.
    from airflow_dq_agent.config import get_settings
    from airflow_dq_agent.traces.writer import AuditTrail, audit_trail_for_settings

    settings = get_settings()
    if supplied:
        trail = AuditTrail(
            postgres=audit_sink, jsonl_dir=settings.traces_dir, require_postgres=True
        )
    else:
        trail = audit_trail_for_settings(settings, audit_dsn=settings.audit_dsn)
    return trail.record_report(report).report


def _check_supplied(
    dsn: str | None, read_engine: Engine | None, audit_sink: AuditSink | None
) -> bool:
    if (read_engine is None) != (audit_sink is None):
        raise ValueError("run_quality_suite needs both read_engine and audit_sink, or neither")
    if read_engine is not None and dsn is not None:
        raise ValueError("run_quality_suite accepts dsn or read_engine, not both")
    return read_engine is not None
