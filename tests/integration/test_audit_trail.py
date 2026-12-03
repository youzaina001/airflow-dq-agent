"""Real PostgreSQL proof for atomic AuditTrail commit, replay/conflict, and LedgerLens rebinding."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event, text
from sqlalchemy.engine import Connection, Engine
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.adoption import apply_governance_schema, provision_restricted_logins
from airflow_dq_agent.demo import green_report, seed_warehouse
from airflow_dq_agent.quality import run_quality_suite
from airflow_dq_agent.traces import (
    AuditConflictError,
    AuditTrail,
    PostgresAuditRepository,
    PostgresAuditSink,
)
from airflow_dq_agent.warehouse.db import make_engine


@pytest.mark.integration
def test_audit_trail_report_commit_rolls_back_atomically_on_check_run_failure(
    warehouse_dsn: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    apply_governance_schema(warehouse_dsn)
    report = green_report()
    audit_engine = make_engine(warehouse_dsn)

    def _fail_check_runs(connection: Connection, target: object) -> None:
        del connection, target
        raise RuntimeError("boom after trace insert")

    monkeypatch.setattr("airflow_dq_agent.traces.writer._insert_check_runs", _fail_check_runs)
    trail = AuditTrail(
        postgres=PostgresAuditSink(engine=audit_engine),
        jsonl_dir=tmp_path,
        require_postgres=True,
    )
    try:
        with pytest.raises(RuntimeError, match="boom after trace insert"):
            trail.record_report(report)

        with audit_engine.connect() as connection:
            traces = connection.execute(
                text("SELECT count(*) FROM dq.traces WHERE body ->> 'quality_run_id' = :run_id"),
                {"run_id": report.run_id},
            ).scalar_one()
            check_runs = connection.execute(
                text("SELECT count(*) FROM dq.check_runs WHERE run_id = :run_id"),
                {"run_id": report.run_id},
            ).scalar_one()

        assert traces == 0
        assert check_runs == 0
        assert not (tmp_path / "agent-traces.jsonl").exists()
    finally:
        audit_engine.dispose()


@pytest.mark.integration
def test_audit_trail_idempotent_replay_conflict_refusal_and_mirror_fault_under_restricted_audit_login(
    warehouse_dsn: str,
    tmp_path: Path,
) -> None:
    apply_governance_schema(warehouse_dsn)
    credentials = provision_restricted_logins(warehouse_dsn)
    audit_engine = make_engine(credentials.audit_dsn)
    owner_engine = make_engine(warehouse_dsn)
    sink = PostgresAuditSink(engine=audit_engine)
    trail = AuditTrail(postgres=sink, jsonl_dir=tmp_path / "jsonl", require_postgres=True)
    report = green_report()
    try:
        first = trail.record_report(report)
        assert first.report.audit_event_id == first.event.event_id
        assert first.mirror.ok is True

        # Identical replay is idempotent and must not duplicate check_runs rows.
        replay_mirror = trail.append(first.event)
        assert replay_mirror.ok is True
        sink.record_report(report, first.event)

        tampered = first.event.model_copy(update={"reasons": ["conflicting-payload"]})
        with pytest.raises(AuditConflictError):
            trail.append(tampered)
        with pytest.raises(AuditConflictError):
            sink.record_report(report, tampered)

        with owner_engine.connect() as connection:
            trace_count = connection.execute(
                text("SELECT count(*) FROM dq.traces WHERE trace_id = :trace_id"),
                {"trace_id": first.event.event_id},
            ).scalar_one()
            stored_body = connection.execute(
                text("SELECT body FROM dq.traces WHERE trace_id = :trace_id"),
                {"trace_id": first.event.event_id},
            ).scalar_one()
            check_count = connection.execute(
                text("SELECT count(*) FROM dq.check_runs WHERE run_id = :run_id"),
                {"run_id": report.run_id},
            ).scalar_one()

        assert trace_count == 1
        assert stored_body["reasons"] == []
        assert check_count == len(report.checks)

        blocker = tmp_path / "occupied-file"
        blocker.write_text("not a directory", encoding="utf-8")
        mirror_fault_trail = AuditTrail(postgres=sink, jsonl_dir=blocker, require_postgres=True)
        second_report = green_report()
        second = mirror_fault_trail.record_report(second_report)

        assert second.report.audit_event_id == second.event.event_id
        assert second.mirror.ok is False
        assert second.mirror.error is not None
        with owner_engine.connect() as connection:
            second_traces = connection.execute(
                text("SELECT count(*) FROM dq.traces WHERE trace_id = :trace_id"),
                {"trace_id": second.event.event_id},
            ).scalar_one()
            second_checks = connection.execute(
                text("SELECT count(*) FROM dq.check_runs WHERE run_id = :run_id"),
                {"run_id": second_report.run_id},
            ).scalar_one()
        assert second_traces == 1
        assert second_checks == len(second_report.checks)
    finally:
        audit_engine.dispose()
        owner_engine.dispose()


@pytest.mark.integration
def test_ledgerlens_three_module_make_engine_rebinding_against_postgres(
    warehouse_dsn: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import airflow_dq_agent.quality.suite as suite
    import airflow_dq_agent.traces.writer as writer
    import airflow_dq_agent.warehouse.db as warehouse_db

    apply_governance_schema(warehouse_dsn)
    seed_warehouse(warehouse_dsn)
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.setenv("TRACE_POSTGRES", "true")
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("AUDIT_DSN", warehouse_dsn)
    monkeypatch.setenv("WAREHOUSE_DSN", "postgresql+psycopg://unused:unused@127.0.0.1:1/unused")
    monkeypatch.delenv("READ_DSN", raising=False)
    monkeypatch.setenv("TRACES_DIR", str(tmp_path / "traces"))

    original = warehouse_db.make_engine
    created_engines: list[Engine] = []
    statements: list[str] = []

    def _capture(_connection: Connection, _cursor: object, statement: str, *_: Any) -> None:
        statements.append(statement)

    def _scoped_make_engine(dsn: str | None = None) -> Engine:
        engine = original(dsn)
        event.listen(engine, "before_cursor_execute", _capture)
        created_engines.append(engine)
        return engine

    monkeypatch.setattr(warehouse_db, "make_engine", _scoped_make_engine)
    monkeypatch.setattr(suite, "make_engine", _scoped_make_engine)
    monkeypatch.setattr(writer, "make_engine", _scoped_make_engine)

    verify_engine = original(warehouse_dsn)
    try:
        report = run_quality_suite(warehouse_dsn)

        assert report.audit_event_id is not None
        assert any("warehouse.fact_orders" in sql for sql in statements)
        assert any("dq.traces" in sql for sql in statements)
        assert any("dq.check_runs" in sql for sql in statements)

        loaded = PostgresAuditRepository(engine=verify_engine).get(report.audit_event_id)
        assert loaded is not None
        assert loaded.quality_run_id == report.run_id
    finally:
        for eng in created_engines:
            eng.dispose()
        verify_engine.dispose()
