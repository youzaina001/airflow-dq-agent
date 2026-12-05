"""Append-only audit adapters with minimized lineage payloads."""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, runtime_checkable

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from airflow_dq_agent.config import Settings, get_settings
from airflow_dq_agent.contracts.fingerprints import report_payload_fingerprint
from airflow_dq_agent.contracts.models import AuditEvent, QualitySuiteReport
from airflow_dq_agent.traces.lineage import quality_report_event
from airflow_dq_agent.warehouse.db import make_engine

TRACE_FILENAME = "agent-traces.jsonl"

logger = logging.getLogger(__name__)


class AuditConflictError(ValueError):
    """Raised when an existing trace_id is reused for a different event payload or fingerprint."""


@runtime_checkable
class AuditSink(Protocol):
    """An append-only audit adapter at the durable lineage seam."""

    def append(self, event: AuditEvent) -> None: ...

    def record_check_runs(self, report: QualitySuiteReport) -> None: ...


@runtime_checkable
class AtomicAuditSink(AuditSink, Protocol):
    """An AuditSink that persists the report event and check runs in one transaction."""

    def record_report(self, report: QualitySuiteReport, event: AuditEvent) -> None: ...


class LineageAppender(Protocol):
    """Appends one event to the authoritative Audit Lineage. `AuditTrail` satisfies it."""

    def append(self, event: AuditEvent) -> object: ...


@dataclass(frozen=True)
class MirrorOutcome:
    """The non-throwing result of the supplementary JSONL mirror write."""

    ok: bool
    path: Path | None = None
    error: str | None = None


@dataclass(frozen=True)
class RecordedReport:
    """One quality report recorded as a single audit root event plus its mirror outcome."""

    report: QualitySuiteReport
    event: AuditEvent
    mirror: MirrorOutcome


def _trace_path(directory: Path | None = None) -> Path:
    settings = get_settings()
    resolved = directory or settings.traces_dir
    resolved.mkdir(parents=True, exist_ok=True)
    return resolved / TRACE_FILENAME


def _append_jsonl(event: AuditEvent, path: Path) -> None:
    payload = (
        json.dumps(event.model_dump(mode="json"), sort_keys=True, separators=(",", ":")) + "\n"
    )
    flags = os.O_APPEND | os.O_CREAT | os.O_WRONLY
    descriptor = os.open(path, flags, 0o644)
    try:
        os.write(descriptor, payload.encode("utf-8"))
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _check_run_body(report: QualitySuiteReport, check_index: int) -> dict[str, object]:
    check = report.checks[check_index]
    return {
        "quality_run_id": report.run_id,
        "report_id": report.report_id,
        "check_id": check.check_id,
        "contract_id": check.contract_id,
        "status": check.status.value,
        "n_failed": check.n_failed,
        "n_total": check.n_total,
    }


def _serialize_event(event: AuditEvent) -> str:
    return json.dumps(event.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))


def _parse_stored_event(body: object) -> AuditEvent:
    if isinstance(body, (bytes, str)):
        return AuditEvent.model_validate_json(body)
    return AuditEvent.model_validate(body)


def _insert_trace(connection: Connection, event: AuditEvent) -> bool:
    """Insert one trace row; return True on fresh insert, False on idempotent replay."""
    body = _serialize_event(event)
    result = connection.execute(
        text(
            "INSERT INTO dq.traces (trace_id, kind, body) "
            "VALUES (:trace_id, :kind, CAST(:body AS jsonb)) "
            "ON CONFLICT (trace_id) DO NOTHING RETURNING trace_id"
        ),
        {"trace_id": event.event_id, "kind": event.kind, "body": body},
    )
    if result.first() is not None:
        return True
    row = connection.execute(
        text("SELECT kind, body FROM dq.traces WHERE trace_id = :trace_id"),
        {"trace_id": event.event_id},
    ).first()
    if row is None:
        raise AuditConflictError(f"Audit event conflict for event_id={event.event_id}")
    try:
        stored = _parse_stored_event(row[1])
    except (ValueError, TypeError) as exc:
        raise AuditConflictError(f"Audit event conflict for event_id={event.event_id}") from exc
    if (
        row[0] != event.kind
        or stored.fingerprint != event.fingerprint
        or _serialize_event(stored) != body
    ):
        raise AuditConflictError(
            f"Audit event conflict for event_id={event.event_id}: existing payload differs"
        )
    return False


def _insert_check_runs(connection: Connection, report: QualitySuiteReport) -> None:
    for index, check in enumerate(report.checks):
        body = _check_run_body(report, index)
        connection.execute(
            text(
                "INSERT INTO dq.check_runs "
                "(run_id, check_id, status, n_failed, n_total, body) "
                "VALUES (:run_id, :check_id, :status, :n_failed, :n_total, "
                "CAST(:body AS jsonb))"
            ),
            {
                "run_id": report.run_id,
                "check_id": check.check_id,
                "status": check.status.value,
                "n_failed": check.n_failed,
                "n_total": check.n_total,
                "body": json.dumps(body, sort_keys=True, separators=(",", ":")),
            },
        )


class JsonlAuditSink:
    """Supplementary append-only local audit for shadow mode and diagnostics."""

    def __init__(self, directory: Path | None = None) -> None:
        self._directory = directory

    def append(self, event: AuditEvent) -> None:
        _append_jsonl(event, _trace_path(self._directory))

    def record_check_runs(self, report: QualitySuiteReport) -> None:
        del report


class PostgresAuditSink:
    """The source-of-truth append-only audit adapter for HITL mode.

    Built on a DSN (an engine is made per write) or on a caller-owned engine.
    """

    def __init__(self, dsn: str | None = None, *, engine: Engine | None = None) -> None:
        if dsn is not None and engine is not None:
            raise ValueError("PostgresAuditSink accepts dsn or engine, not both")
        self._dsn = dsn
        self._engine = engine

    def _resolve_engine(self) -> Engine:
        return self._engine if self._engine is not None else make_engine(self._dsn)

    def append(self, event: AuditEvent) -> None:
        engine = self._resolve_engine()
        with engine.begin() as connection:
            _insert_trace(connection, event)

    def record_check_runs(self, report: QualitySuiteReport) -> None:
        engine = self._resolve_engine()
        with engine.begin() as connection:
            _insert_check_runs(connection, report)

    def record_report(self, report: QualitySuiteReport, event: AuditEvent) -> None:
        """Persist the report event and its check runs in one atomic transaction.

        Inserting dq.traces first guarantees that a replay or an AuditConflictError
        never writes duplicate dq.check_runs rows, and any check-run failure rolls
        back the trace row atomically.
        """
        expected_fingerprint = report.fingerprint or report_payload_fingerprint(report)
        if (
            event.kind != "quality_report"
            or event.quality_run_id != report.run_id
            or event.report_id != report.report_id
            or event.report_fingerprint != expected_fingerprint
        ):
            raise ValueError(
                "PostgresAuditSink.record_report requires a matching quality_report event"
            )
        engine = self._resolve_engine()
        with engine.begin() as connection:
            if _insert_trace(connection, event):
                _insert_check_runs(connection, report)


class AuditTrail:
    """Explicitly configured audit trail: authoritative sink first, then a JSONL mirror.

    Configuration is fully explicit: no settings are read inside this class. When a
    Postgres sink is present its failure aborts before the mirror, and a mirror
    failure after a successful Postgres commit is reported, not raised.
    """

    def __init__(self, postgres: AuditSink | None, jsonl_dir: Path, require_postgres: bool) -> None:
        if require_postgres and postgres is None:
            raise ValueError("AuditTrail requires a Postgres audit sink when require_postgres=True")
        self._postgres = postgres
        self._jsonl_dir = jsonl_dir

    def _write_jsonl(self, event: AuditEvent) -> MirrorOutcome:
        path = self._jsonl_dir / TRACE_FILENAME
        if self._postgres is not None:
            try:
                self._jsonl_dir.mkdir(parents=True, exist_ok=True)
                _append_jsonl(event, path)
            except Exception as exc:
                logger.warning(
                    "audit jsonl mirror failed event_id=%s kind=%s error=%s",
                    event.event_id,
                    event.kind,
                    type(exc).__name__,
                )
                return MirrorOutcome(ok=False, error=type(exc).__name__)
        else:
            self._jsonl_dir.mkdir(parents=True, exist_ok=True)
            _append_jsonl(event, path)
        return MirrorOutcome(ok=True, path=path)

    def append(self, event: AuditEvent) -> MirrorOutcome:
        if self._postgres is not None:
            self._postgres.append(event)
        return self._write_jsonl(event)

    def record_report(self, report: QualitySuiteReport) -> RecordedReport:
        if report.audit_event_id is not None:
            raise ValueError("quality report already has a persisted audit_event_id")
        event = quality_report_event(report)
        if self._postgres is not None:
            if isinstance(self._postgres, AtomicAuditSink):
                self._postgres.record_report(report, event)
            else:
                self._postgres.append(event)
                self._postgres.record_check_runs(report)
        recorded = report.model_copy(update={"audit_event_id": event.event_id})
        mirror = self._write_jsonl(event)
        return RecordedReport(report=recorded, event=event, mirror=mirror)


def audit_trail_for_settings(
    settings: Settings,
    *,
    audit_engine: Engine | None = None,
    audit_dsn: str | None = None,
    require_postgres: bool | None = None,
    directory: Path | None = None,
) -> AuditTrail:
    """Build an AuditTrail from explicit settings at an entry edge (no get_settings inside)."""
    needs_postgres = settings.apply_mode == "hitl" or (
        settings.trace_postgres if require_postgres is None else require_postgres
    )
    if audit_engine is not None:
        postgres: AuditSink | None = PostgresAuditSink(engine=audit_engine)
        needs_postgres = True
    elif needs_postgres:
        postgres = PostgresAuditSink(audit_dsn or settings.audit_dsn or settings.warehouse_dsn)
    else:
        postgres = None
    return AuditTrail(
        postgres=postgres,
        jsonl_dir=directory or settings.traces_dir,
        require_postgres=needs_postgres,
    )


def append_event(
    event: AuditEvent,
    *,
    directory: Path | None = None,
    dsn: str | None = None,
    mirror_postgres: bool | None = None,
) -> Path:
    """Persist an event; HITL fails closed if its Postgres audit write fails."""
    settings = get_settings()
    trail = audit_trail_for_settings(
        settings,
        audit_dsn=dsn,
        require_postgres=mirror_postgres,
        directory=directory,
    )
    outcome = trail.append(event)
    return outcome.path or ((directory or settings.traces_dir) / TRACE_FILENAME)


def record_quality_report(
    report: QualitySuiteReport,
    *,
    directory: Path | None = None,
    dsn: str | None = None,
    mirror_postgres: bool | None = None,
    audit_sink: AuditSink | None = None,
) -> AuditEvent:
    """Append the report event and its indexed, sample-free per-check records.

    A supplied audit sink is always written, whatever TRACE_POSTGRES says, and its failure
    propagates before the JSONL mirror. It cannot be combined with dsn or mirror_postgres,
    which it would otherwise silently override.
    """
    settings = get_settings()
    if audit_sink is not None:
        if dsn is not None or mirror_postgres is not None:
            raise ValueError(
                "record_quality_report accepts audit_sink or dsn/mirror_postgres, not both"
            )
        trail = AuditTrail(
            postgres=audit_sink,
            jsonl_dir=directory or settings.traces_dir,
            require_postgres=True,
        )
        return trail.record_report(report).event
    trail = audit_trail_for_settings(
        settings,
        audit_dsn=dsn,
        require_postgres=mirror_postgres,
        directory=directory,
    )
    return trail.record_report(report).event


__all__ = [
    "AtomicAuditSink",
    "AuditConflictError",
    "AuditSink",
    "AuditTrail",
    "JsonlAuditSink",
    "MirrorOutcome",
    "PostgresAuditSink",
    "RecordedReport",
    "append_event",
    "audit_trail_for_settings",
    "record_quality_report",
]
