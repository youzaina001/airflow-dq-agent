"""Caller-supplied read engine and audit sink on the quality and audit path (ADR-0002)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy.engine import Engine
from sqlalchemy.sql.elements import TextClause
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.contracts.models import AuditEvent, QualitySuiteReport
from airflow_dq_agent.demo import green_report
from airflow_dq_agent.quality.suite import run_quality_suite
from airflow_dq_agent.traces.writer import PostgresAuditSink, record_quality_report

SUITE = "airflow_dq_agent.quality.suite"
WRITER = "airflow_dq_agent.traces.writer"


@pytest.fixture(autouse=True)
def _isolated(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.setenv("TRACE_POSTGRES", "false")
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("TRACES_DIR", str(tmp_path / "traces"))

    def no_default_engine(dsn: str | None = None) -> Engine:
        raise AssertionError(f"make_engine called with {dsn!r}")

    monkeypatch.setattr(f"{SUITE}.make_engine", no_default_engine)
    monkeypatch.setattr(f"{WRITER}.make_engine", no_default_engine)


@pytest.fixture(
    params=[("off", "false"), ("off", "true"), ("hitl", "false")],
    ids=["postgres-off", "trace-postgres", "hitl"],
)
def configured_audit(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    apply_mode, trace_postgres = request.param
    monkeypatch.setenv("APPLY_MODE", apply_mode)
    monkeypatch.setenv("TRACE_POSTGRES", trace_postgres)
    monkeypatch.setenv("AUDIT_DSN", "postgresql+psycopg://unused:unused@127.0.0.1:1/unused")


class RecordingSink:
    def __init__(self, *, fail: bool = False) -> None:
        self.events: list[AuditEvent] = []
        self.check_runs: list[QualitySuiteReport] = []
        self._fail = fail

    def append(self, event: AuditEvent) -> None:
        if self._fail:
            raise RuntimeError("scoped audit write refused")
        self.events.append(event)

    def record_check_runs(self, report: QualitySuiteReport) -> None:
        if self._fail:
            raise RuntimeError("scoped audit write refused")
        self.check_runs.append(report)


class _InsertResult:
    def __init__(self, row: tuple[object, ...] | None) -> None:
        self._row = row

    def first(self) -> tuple[object, ...] | None:
        return self._row


class RecordingConnection:
    def __init__(self, statements: list[tuple[str, dict[str, object]]]) -> None:
        self._statements = statements

    def __enter__(self) -> RecordingConnection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, statement: TextClause, params: dict[str, object]) -> _InsertResult:
        self._statements.append((str(statement), params))
        if "trace_id" in params:
            return _InsertResult((params["trace_id"],))
        return _InsertResult(None)


class RecordingEngine:
    """Implement the transaction interface used by the audit sink."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, dict[str, object]]] = []
        self.begin_count = 0
        self.disposed = False

    def begin(self) -> RecordingConnection:
        self.begin_count += 1
        return RecordingConnection(self.statements)

    def dispose(self) -> None:
        self.disposed = True


def _capture_load_frames(monkeypatch: pytest.MonkeyPatch) -> list[Engine]:
    seen: list[Engine] = []

    def fake_load_frames(
        engine: Engine, **_: object
    ) -> tuple[dict[str, Any], dict[str, list[str]]]:
        seen.append(engine)
        return {}, {}

    monkeypatch.setattr(f"{SUITE}.load_frames_and_observed_columns", fake_load_frames)
    return seen


def _jsonl_lines(tmp_path: Path) -> list[str]:
    path = tmp_path / "traces" / "agent-traces.jsonl"
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else []


@pytest.mark.usefixtures("configured_audit")
def test_suite_reads_through_the_supplied_engine_and_writes_the_supplied_sink(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen = _capture_load_frames(monkeypatch)
    read_engine = cast(Engine, object())  # The patched frame loader only records identity.
    sink = RecordingSink()

    report = run_quality_suite(read_engine=read_engine, audit_sink=sink)

    assert seen == [read_engine]
    assert [r.run_id for r in sink.check_runs] == [report.run_id]
    assert [e.event_id for e in sink.events] == [report.audit_event_id]
    assert len(_jsonl_lines(tmp_path)) == 1


def test_suite_supplied_sink_failure_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    _capture_load_frames(monkeypatch)
    read_engine = cast(Engine, object())  # The patched frame loader only records identity.

    with pytest.raises(RuntimeError, match="scoped audit write refused"):
        run_quality_suite(read_engine=read_engine, audit_sink=RecordingSink(fail=True))


@pytest.mark.parametrize(
    "kwargs",
    [
        {"read_engine": object()},
        {"audit_sink": RecordingSink()},
        {"read_engine": object(), "audit_sink": RecordingSink(), "dsn": "postgresql://x/y"},
    ],
    ids=["engine-without-sink", "sink-without-engine", "engine-with-dsn"],
)
def test_suite_refuses_partial_or_conflicting_supply(
    monkeypatch: pytest.MonkeyPatch, kwargs: dict[str, Any]
) -> None:
    seen = _capture_load_frames(monkeypatch)

    with pytest.raises(ValueError, match="run_quality_suite"):
        run_quality_suite(**kwargs)

    assert seen == []


@pytest.mark.usefixtures("configured_audit")
def test_record_quality_report_writes_supplied_sink_regardless_of_audit_settings(
    tmp_path: Path,
) -> None:
    sink = RecordingSink()
    report = green_report()

    event = record_quality_report(report, audit_sink=sink)

    assert [e.event_id for e in sink.events] == [event.event_id]
    assert [r.run_id for r in sink.check_runs] == [report.run_id]
    assert len(_jsonl_lines(tmp_path)) == 1


def test_record_quality_report_supplied_sink_failure_skips_jsonl(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="scoped audit write refused"):
        record_quality_report(green_report(), audit_sink=RecordingSink(fail=True))

    assert _jsonl_lines(tmp_path) == []


@pytest.mark.parametrize(
    "kwargs",
    [{"dsn": "postgresql://x/y"}, {"mirror_postgres": False}, {"mirror_postgres": True}],
    ids=["dsn", "mirror-off", "mirror-on"],
)
def test_record_quality_report_refuses_sink_with_ignored_options(kwargs: dict[str, Any]) -> None:
    sink = RecordingSink()

    with pytest.raises(ValueError, match="record_quality_report"):
        record_quality_report(green_report(), audit_sink=sink, **kwargs)

    assert sink.events == []


def test_postgres_sink_writes_through_the_supplied_engine() -> None:
    engine = RecordingEngine()
    sink = PostgresAuditSink(engine=cast(Engine, engine))

    event = record_quality_report(green_report(), audit_sink=sink)

    assert engine.begin_count == 1
    tables = [statement.split()[2] for statement, _ in engine.statements]
    assert set(tables) == {"dq.check_runs", "dq.traces"}
    trace_statements = [
        params for statement, params in engine.statements if "dq.traces" in statement
    ]
    assert len(trace_statements) == 1
    assert trace_statements[0]["trace_id"] == event.event_id


def test_postgres_sink_refuses_both_dsn_and_engine() -> None:
    with pytest.raises(ValueError, match="PostgresAuditSink"):
        PostgresAuditSink("postgresql://x/y", engine=cast(Engine, RecordingEngine()))


def test_run_quality_suite_preserves_three_module_make_engine_rebinding_contract(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """LedgerLens rebinds make_engine in warehouse.db, quality.suite, and traces.writer."""
    monkeypatch.setenv("TRACE_POSTGRES", "true")
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("AUDIT_DSN", "postgresql+psycopg://auditor:x@127.0.0.1:1/auditdb")
    seen = _capture_load_frames(monkeypatch)
    read_dsn = "postgresql+psycopg://reader:x@127.0.0.1:1/readdb"
    calls: list[tuple[str, str | None]] = []
    created: list[tuple[str, RecordingEngine]] = []

    def _wrapper(module: str) -> Any:
        def _make_engine(dsn: str | None = None) -> Engine:
            calls.append((module, dsn))
            engine = RecordingEngine()
            created.append((module, engine))
            return cast(Engine, engine)

        return _make_engine

    monkeypatch.setattr("airflow_dq_agent.warehouse.db.make_engine", _wrapper("warehouse.db"))
    monkeypatch.setattr(f"{SUITE}.make_engine", _wrapper("quality.suite"))
    monkeypatch.setattr(f"{WRITER}.make_engine", _wrapper("traces.writer"))

    report = run_quality_suite(read_dsn)

    assert ("quality.suite", read_dsn) in calls
    assert ("traces.writer", "postgresql+psycopg://auditor:x@127.0.0.1:1/auditdb") in calls
    assert seen, "the read engine must come from the rebound quality.suite.make_engine"
    read_engine = next(engine for module, engine in created if module == "quality.suite")
    assert read_engine.disposed is True
    audit_engine = next(engine for module, engine in created if module == "traces.writer")
    assert audit_engine.begin_count == 1
    tables = [statement.split()[2] for statement, _ in audit_engine.statements]
    assert "dq.traces" in tables
    assert "dq.check_runs" in tables
    trace_params = next(
        params for statement, params in audit_engine.statements if "dq.traces" in statement
    )
    assert trace_params["trace_id"] == report.audit_event_id
    assert len(_jsonl_lines(tmp_path)) == 1
