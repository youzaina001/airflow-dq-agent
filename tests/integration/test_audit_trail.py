"""Real PostgreSQL proof for atomic AuditTrail commit, replay/conflict, and LedgerLens rebinding."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.adoption import apply_governance_schema, provision_restricted_logins
from airflow_dq_agent.contracts.fingerprints import report_payload_fingerprint
from airflow_dq_agent.contracts.models import CandidateAction, Proposal, QualityEvidence, TargetSet
from airflow_dq_agent.demo import green_report, seed_warehouse, seeded_failure_report
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.review import build_approval_review
from airflow_dq_agent.quality import run_quality_suite
from airflow_dq_agent.traces import (
    AuditConflictError,
    AuditTrail,
    PostgresAuditRepository,
    PostgresAuditSink,
    review_event,
)
from airflow_dq_agent.warehouse.db import make_engine


@pytest.mark.integration
def test_audit_trail_report_commit_rolls_back_atomically_on_check_run_failure(
    warehouse_dsn: str,
    tmp_path: Path,
) -> None:
    apply_governance_schema(warehouse_dsn)
    report = green_report()
    audit_engine = make_engine(warehouse_dsn)
    trail = AuditTrail(
        postgres=PostgresAuditSink(engine=audit_engine),
        jsonl_dir=tmp_path,
        require_postgres=True,
    )
    try:
        with audit_engine.begin() as connection:
            connection.execute(
                text(
                    """
                    CREATE OR REPLACE FUNCTION dq.fail_check_runs_insert()
                    RETURNS trigger AS $$
                    BEGIN
                        RAISE EXCEPTION 'simulated check_runs write failure';
                    END;
                    $$ LANGUAGE plpgsql
                    """
                )
            )
            connection.execute(
                text("DROP TRIGGER IF EXISTS fail_check_runs_insert_trigger ON dq.check_runs")
            )
            connection.execute(
                text(
                    """
                    CREATE TRIGGER fail_check_runs_insert_trigger
                    BEFORE INSERT ON dq.check_runs
                    FOR EACH ROW
                    EXECUTE FUNCTION dq.fail_check_runs_insert()
                    """
                )
            )

        with pytest.raises(SQLAlchemyError, match="simulated check_runs write failure"):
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
        with audit_engine.begin() as connection:
            connection.execute(
                text("DROP TRIGGER IF EXISTS fail_check_runs_insert_trigger ON dq.check_runs")
            )
            connection.execute(text("DROP FUNCTION IF EXISTS dq.fail_check_runs_insert()"))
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
        assert any('"warehouse"."fact_orders"' in sql for sql in statements)
        assert not any("SELECT *" in sql for sql in statements)
        assert any("dq.traces" in sql for sql in statements)
        assert any("dq.check_runs" in sql for sql in statements)

        loaded = PostgresAuditRepository(engine=verify_engine).get(report.audit_event_id)
        assert loaded is not None
        assert loaded.quality_run_id == report.run_id
    finally:
        for eng in created_engines:
            eng.dispose()
        verify_engine.dispose()


@pytest.mark.integration
def test_audit_trail_replays_approval_review_without_jsonb_round_trip_drift(
    warehouse_dsn: str,
    tmp_path: Path,
) -> None:
    class _StaticTargets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=3, fingerprint="targets:q20-replay")

    apply_governance_schema(warehouse_dsn)
    credentials = provision_restricted_logins(warehouse_dsn)
    audit_engine = make_engine(credentials.audit_dsn)
    owner_engine = make_engine(warehouse_dsn)
    raw = seeded_failure_report()
    failed = raw.get("fact_orders.total_amount.completeness")
    assert failed is not None
    report = raw.model_copy(update={"checks": [failed]})
    report = report.model_copy(update={"fingerprint": report_payload_fingerprint(report)})
    proposal = Proposal(
        summary="Quarantine rows with missing totals.",
        root_cause_hypothesis="The source omitted a required value.",
        candidate_actions=[
            CandidateAction(
                action_id="quarantine_nulls",
                evidence=[
                    QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
                ],
                rationale="Preserve source rows for review.",
            )
        ],
        confidence=0.875,
    )
    plan = compile_remediation_plan(report, proposal, target_sets=_StaticTargets())
    evaluation = evaluate_plan(plan)
    review = build_approval_review(plan, evaluation)
    trail = AuditTrail(
        postgres=PostgresAuditSink(engine=audit_engine),
        jsonl_dir=tmp_path / "jsonl",
        require_postgres=True,
    )
    try:
        recorded = trail.record_report(report)
        review_audit = review_event(review, evaluation, recorded.event)
        first_mirror = trail.append(review_audit)
        replay_mirror = trail.append(review_audit)
        assert first_mirror.ok is True
        assert replay_mirror.ok is True

        tampered = review_audit.model_copy(update={"reasons": ["conflicting-review"]})
        with pytest.raises(AuditConflictError):
            trail.append(tampered)

        with owner_engine.connect() as connection:
            review_count = connection.execute(
                text("SELECT count(*) FROM dq.traces WHERE trace_id = :trace_id"),
                {"trace_id": review_audit.event_id},
            ).scalar_one()
        assert review_count == 1
    finally:
        audit_engine.dispose()
        owner_engine.dispose()
