import json
from pathlib import Path

import pytest
from tests.settings_isolation import (
    isolated_settings,
    use_isolated_settings,
    use_settings_without_dotenv,
)

from airflow_dq_agent.agent import run_proposal_agent
from airflow_dq_agent.cli import command_demo
from airflow_dq_agent.contracts.models import AuditEvent, QualitySuiteReport
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.traces import (
    AtomicAuditSink,
    AuditTrail,
    MirrorOutcome,
    PostgresAuditSink,
    append_event,
    candidate_proposal_event,
    quality_report_event,
)
from airflow_dq_agent.traces import __all__ as traces_exports
from airflow_dq_agent.traces import writer as traces_writer


@pytest.fixture(autouse=True)
def _settings_ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)


# Seeded dim_customer.email.validity sample. A live proposer can echo it into
# Candidate Proposal identifiers; durable audit must not persist it.
SAMPLED_VALUE = "c101.invalid"


def test_audit_trail_appends_minimized_report_and_candidate_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    use_isolated_settings(monkeypatch)
    report = seeded_failure_report()
    trail = AuditTrail(postgres=None, jsonl_dir=tmp_path, require_postgres=False)
    recorded = trail.record_report(report)
    agent_run = run_proposal_agent(recorded.report)
    assert recorded.report.audit_event_id == recorded.event.event_id
    candidate = candidate_proposal_event(recorded.report, agent_run.proposal, recorded.event)
    mirror = trail.append(candidate)

    assert mirror == MirrorOutcome(ok=True, path=tmp_path / "agent-traces.jsonl")
    lines = (tmp_path / "agent-traces.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    events = [json.loads(line) for line in lines]
    assert [event["kind"] for event in events] == ["quality_report", "candidate_proposal"]
    assert events[-1]["event_id"] == candidate.event_id
    assert events[-1]["predecessor_ids"] == [recorded.event.event_id]


def test_audit_trail_requires_postgres_sink_when_required(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="require_postgres=True"):
        AuditTrail(postgres=None, jsonl_dir=tmp_path, require_postgres=True)


def test_audit_trail_postgres_failure_aborts_before_jsonl_mirror(tmp_path: Path) -> None:
    class _FailingPostgres:
        def append(self, event: AuditEvent) -> None:
            del event
            raise RuntimeError("postgres unavailable")

        def record_check_runs(self, report: QualitySuiteReport) -> None:
            del report
            raise RuntimeError("postgres unavailable")

    trail = AuditTrail(postgres=_FailingPostgres(), jsonl_dir=tmp_path, require_postgres=True)
    report = seeded_failure_report()

    with pytest.raises(RuntimeError, match="postgres unavailable"):
        trail.record_report(report)
    with pytest.raises(RuntimeError, match="postgres unavailable"):
        trail.append(quality_report_event(report))

    assert not (tmp_path / "agent-traces.jsonl").exists()


def test_audit_trail_reports_mirror_fault_without_raising_after_postgres_commit(
    tmp_path: Path,
) -> None:
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("occupied", encoding="utf-8")

    class _MemoryPostgres:
        def __init__(self) -> None:
            self.reports: list[tuple[QualitySuiteReport, AuditEvent]] = []

        def append(self, event: AuditEvent) -> None:
            del event

        def record_check_runs(self, report: QualitySuiteReport) -> None:
            del report

        def record_report(self, report: QualitySuiteReport, event: AuditEvent) -> None:
            self.reports.append((report, event))

    postgres = _MemoryPostgres()
    trail = AuditTrail(postgres=postgres, jsonl_dir=blocker, require_postgres=True)
    recorded = trail.record_report(seeded_failure_report())

    assert len(postgres.reports) == 1
    assert recorded.report.audit_event_id == recorded.event.event_id
    assert recorded.mirror.ok is False
    assert recorded.mirror.error is not None


def test_append_event_with_directory_returns_file_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    use_isolated_settings(monkeypatch)
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("TRACE_POSTGRES", "false")
    target = append_event(quality_report_event(seeded_failure_report()), directory=tmp_path)

    assert target == tmp_path / "agent-traces.jsonl"
    assert target.is_file()


def test_cli_demo_db_path_records_one_report_root_and_candidate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("airflow_dq_agent.agent.runner.get_settings", isolated_settings)
    monkeypatch.setenv("TRACES_DIR", str(tmp_path))
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("TRACE_POSTGRES", "false")
    raw_report = seeded_failure_report()

    class _FakeEngine:
        def __init__(self) -> None:
            self.disposed = False

        def dispose(self) -> None:
            self.disposed = True

    fake_engine = _FakeEngine()
    monkeypatch.setattr("airflow_dq_agent.cli.make_engine", lambda _dsn: fake_engine)
    monkeypatch.setattr(
        "airflow_dq_agent.cli.read_quality_suite",
        lambda engine: raw_report if engine is fake_engine else None,
    )

    assert command_demo(no_db=False) == 0
    assert fake_engine.disposed is True

    lines = (tmp_path / "agent-traces.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    events = [json.loads(line) for line in lines]
    assert [event["kind"] for event in events] == ["quality_report", "candidate_proposal"]
    assert events[1]["predecessor_ids"] == [events[0]["event_id"]]


def test_public_traces_package_does_not_record_a_human_decision() -> None:
    assert "append_human_decision" not in traces_exports
    assert not hasattr(traces_writer, "append_human_decision")
    assert "trace_agent_run" not in traces_exports
    assert not hasattr(traces_writer, "trace_agent_run")
    with pytest.raises(ImportError):
        from airflow_dq_agent.traces import append_human_decision  # noqa: F401


def test_audit_trail_refuses_already_rooted_report(tmp_path: Path) -> None:
    report = seeded_failure_report()
    rooted = report.model_copy(update={"audit_event_id": "existing-root"})
    calls: list[str] = []

    class _Postgres:
        def append(self, event: AuditEvent) -> None:
            del event
            calls.append("append")

        def record_check_runs(self, item: QualitySuiteReport) -> None:
            del item
            calls.append("record_check_runs")

    trail = AuditTrail(postgres=_Postgres(), jsonl_dir=tmp_path, require_postgres=True)

    with pytest.raises(ValueError, match="already has a persisted audit_event_id"):
        trail.record_report(rooted)

    assert calls == []
    assert not (tmp_path / "agent-traces.jsonl").exists()


def test_legacy_audit_sink_appends_trace_before_check_runs(tmp_path: Path) -> None:
    report = seeded_failure_report()
    call_order: list[str] = []

    class _LegacySink:
        def __init__(self, *, fail_append: bool = False) -> None:
            self._fail_append = fail_append

        def append(self, event: AuditEvent) -> None:
            del event
            call_order.append("append")
            if self._fail_append:
                raise RuntimeError("append failed")

        def record_check_runs(self, item: QualitySuiteReport) -> None:
            del item
            call_order.append("record_check_runs")

    legacy = _LegacySink()
    assert not isinstance(legacy, AtomicAuditSink)
    trail = AuditTrail(postgres=legacy, jsonl_dir=tmp_path, require_postgres=True)
    trail.record_report(report)
    assert call_order == ["append", "record_check_runs"]

    call_order.clear()
    failing = _LegacySink(fail_append=True)
    failing_trail = AuditTrail(postgres=failing, jsonl_dir=tmp_path, require_postgres=True)
    with pytest.raises(RuntimeError, match="append failed"):
        failing_trail.record_report(report)
    assert call_order == ["append"]


def test_postgres_audit_sink_record_report_refuses_mismatched_event() -> None:
    report = seeded_failure_report()
    event = quality_report_event(report)

    class _BeginTrackingEngine:
        def __init__(self) -> None:
            self.begin_calls = 0

        def begin(self) -> None:
            self.begin_calls += 1
            raise AssertionError("engine.begin() must not be called")

    engine = _BeginTrackingEngine()
    sink = PostgresAuditSink(engine=engine)  # type: ignore[arg-type]
    assert isinstance(sink, AtomicAuditSink)

    mismatched_events = [
        event.model_copy(update={"kind": "candidate_proposal"}),
        event.model_copy(update={"quality_run_id": "other-run"}),
        event.model_copy(update={"report_id": "other-report"}),
        event.model_copy(update={"report_fingerprint": "sha256:other"}),
    ]
    for bad_event in mismatched_events:
        with pytest.raises(ValueError, match="matching quality_report event"):
            sink.record_report(report, bad_event)

    assert engine.begin_calls == 0


def test_cli_demo_trace_does_not_persist_sampled_proposal_identifiers(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("airflow_dq_agent.agent.runner.get_settings", isolated_settings)
    report = seeded_failure_report()
    agent_run = run_proposal_agent(report)
    poisoned = agent_run.proposal.model_copy(
        update={"proposal_id": SAMPLED_VALUE, "fingerprint": SAMPLED_VALUE}
    )
    poisoned_run = agent_run.model_copy(update={"proposal": poisoned})

    monkeypatch.setenv("TRACES_DIR", str(tmp_path))
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("TRACE_POSTGRES", "false")
    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: report)
    monkeypatch.setattr("airflow_dq_agent.cli.run_proposal_agent", lambda _report: poisoned_run)

    command_demo(no_db=True)

    lines = (tmp_path / "agent-traces.jsonl").read_text(encoding="utf-8").splitlines()
    body = "\n".join(lines)
    assert SAMPLED_VALUE not in body
    events = [json.loads(line) for line in lines]
    candidate = next(event for event in events if event["kind"] == "candidate_proposal")
    assert candidate["proposal_id"] != SAMPLED_VALUE
    assert candidate["candidate_fingerprint"] != SAMPLED_VALUE
    assert candidate["candidate_fingerprint"].startswith("sha256:")


def test_candidate_proposal_event_ignores_proposer_supplied_fingerprint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    use_isolated_settings(monkeypatch)
    report = seeded_failure_report()
    proposal = run_proposal_agent(report).proposal
    predecessor = quality_report_event(report)
    trusted = candidate_proposal_event(
        report, proposal.model_copy(update={"fingerprint": None}), predecessor
    )
    echoed = candidate_proposal_event(
        report, proposal.model_copy(update={"fingerprint": SAMPLED_VALUE}), predecessor
    )

    assert SAMPLED_VALUE not in json.dumps(echoed.model_dump(mode="json"))
    assert echoed.candidate_fingerprint == trusted.candidate_fingerprint
    assert echoed.candidate_fingerprint.startswith("sha256:")
