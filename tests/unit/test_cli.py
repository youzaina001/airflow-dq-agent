from pathlib import Path

import pytest
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.cli import build_parser, main
from airflow_dq_agent.contracts.models import CheckStatus, QualitySuiteReport
from airflow_dq_agent.demo import green_report, seeded_failure_report


@pytest.fixture(autouse=True)
def _settings_ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.delenv("APPLY_MODE", raising=False)
    monkeypatch.delenv("TRACE_POSTGRES", raising=False)


def _error_report() -> QualitySuiteReport:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    errored = failed.model_copy(
        update={"status": CheckStatus.ERROR, "n_failed": 0, "sample_failures": []}
    )
    return QualitySuiteReport(checks=[errored], observed_columns={})


def test_suite_propose_eval_exits_distinguish_completed_and_incomplete(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    help_text = build_parser().format_help().lower()
    assert "exit 0" in help_text
    assert "exit 1" in help_text
    assert "exit 2" in help_text
    assert "incomplete" in help_text

    monkeypatch.setenv("LLM_MODE", "stub")

    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: green_report())
    assert main(["suite", "--no-db"]) == 0
    passed_out = capsys.readouterr().out.lower()
    assert "all checks passed" in passed_out
    assert "next:" in passed_out

    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: seeded_failure_report())
    assert main(["suite", "--no-db"]) == 1
    failed_out = capsys.readouterr().out.lower()
    assert "failed" in failed_out
    assert "next:" in failed_out

    empty = QualitySuiteReport(checks=[], observed_columns={})
    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: empty)
    assert main(["suite", "--no-db"]) == 2
    empty_out = capsys.readouterr().out.lower()
    assert "all checks passed" not in empty_out
    assert "0 passed" in empty_out
    assert "0 failed" in empty_out
    assert "0 error" in empty_out
    assert "next:" in empty_out

    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: _error_report())
    assert main(["propose", "--no-db"]) == 2
    propose_out = capsys.readouterr().out.lower()
    assert "all checks passed" not in propose_out
    assert "next:" in propose_out

    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: green_report())
    assert main(["propose", "--no-db"]) == 0
    capsys.readouterr()
    assert main(["eval", "--no-db"]) == 0
    capsys.readouterr()

    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: seeded_failure_report())
    assert main(["eval", "--no-db"]) == 1
    capsys.readouterr()
    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: empty)
    assert main(["eval", "--no-db"]) == 2
    eval_out = capsys.readouterr().out.lower()
    assert "all checks passed" not in eval_out

    mixed = seeded_failure_report()
    failed = mixed.get("fact_orders.total_amount.completeness")
    assert failed is not None
    mixed = mixed.model_copy(
        update={
            "checks": [
                failed,
                failed.model_copy(
                    update={"status": CheckStatus.ERROR, "n_failed": 0, "sample_failures": []}
                ),
            ]
        }
    )
    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: mixed)
    assert main(["suite", "--no-db"]) == 2
    mixed_out = capsys.readouterr().out.lower()
    assert "incomplete" in mixed_out
    assert "sample_failures" not in mixed_out
    assert "all checks passed" not in mixed_out

    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: seeded_failure_report())
    assert main(["suite", "--no-db"]) == 1
    suite_json = capsys.readouterr().out.lower()
    assert "sample_failures" not in suite_json

    def _boom(_no_db: bool) -> QualitySuiteReport:
        raise RuntimeError("warehouse unavailable")

    monkeypatch.setattr("airflow_dq_agent.cli._report", _boom)
    assert main(["suite", "--no-db"]) == 2
    boom_out = capsys.readouterr().out.lower()
    assert "next:" in boom_out
    assert "warehouse unavailable" not in boom_out
    assert "all checks passed" not in boom_out

    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: seeded_failure_report())
    assert main(["demo", "--no-db"]) == 0
    demo_out = capsys.readouterr().out.lower()
    assert "error" in demo_out
    assert "next:" in demo_out


@pytest.mark.parametrize("command", ["propose", "eval", "demo"])
def test_proposal_setup_error_returns_controlled_exit(
    command: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("LLM_MODE", "replay")
    monkeypatch.setenv("REPLAY_TRACE_PATH", str(tmp_path / "secret-source-missing.json"))

    assert main([command, "--no-db"]) == 2

    output = capsys.readouterr().out
    assert "setup or execution error" in output
    assert "secret-source" not in output
    assert "do not review a remediation plan" in output


@pytest.mark.parametrize("report", [QualitySuiteReport(checks=[]), _error_report()])
def test_demo_refuses_incomplete_checking(
    report: QualitySuiteReport,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setattr("airflow_dq_agent.cli._report", lambda _no_db: report)

    assert main(["demo", "--no-db"]) == 2

    output = capsys.readouterr().out
    assert "incomplete" in output
    assert "do not review a remediation plan" in output


@pytest.mark.parametrize(
    "outcome", ["passing", "blocked", "report_audit_failed", "audit_failed", "incomplete"]
)
def test_shadow_records_report_root_and_persists_sample_free_review(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    outcome: str,
) -> None:
    import json

    from airflow_dq_agent import cli
    from airflow_dq_agent.contracts.fingerprints import report_payload_fingerprint
    from airflow_dq_agent.contracts.models import AuditEvent, TargetSet
    from airflow_dq_agent.traces import MirrorOutcome, RecordedReport, quality_report_event

    raw = _error_report() if outcome == "incomplete" else seeded_failure_report()
    report = raw.model_copy(update={"fingerprint": report_payload_fingerprint(raw)})
    assert report.audit_event_id is None
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setenv("READ_DSN", "postgresql+psycopg://reader:x@localhost/warehouse")
    monkeypatch.setenv("MAX_TARGET_ROWS", "77")

    class _FakeEngine:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn
            self.disposed = False

        def dispose(self) -> None:
            self.disposed = True

    read_engine = _FakeEngine("postgresql+psycopg://reader:x@localhost/warehouse")
    monkeypatch.setattr(cli, "make_engine", lambda dsn: read_engine)
    monkeypatch.setattr(cli, "read_quality_suite", lambda engine: report)
    events: list[AuditEvent] = []

    class _Trail:
        def record_report(self, item: QualitySuiteReport) -> RecordedReport:
            if outcome == "report_audit_failed":
                raise RuntimeError("secret audit failure")
            event = quality_report_event(item)
            events.append(event)
            return RecordedReport(
                report=item.model_copy(update={"audit_event_id": event.event_id}),
                event=event,
                mirror=MirrorOutcome(ok=True),
            )

        def append(self, event: AuditEvent) -> MirrorOutcome:
            if outcome == "audit_failed":
                raise RuntimeError("secret audit failure")
            events.append(event)
            return MirrorOutcome(ok=True)

    class Targets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def __init__(self, *, binding: object, max_target_rows: int | None = None) -> None:
            assert "reader" in binding.engine.dsn  # type: ignore[attr-defined]
            assert isinstance(max_target_rows, int) and not isinstance(max_target_rows, bool)
            assert max_target_rows == 77

        def resolve(self, **_: object) -> TargetSet:
            if outcome == "blocked":
                raise ValueError("secret target failure")
            return TargetSet(count=5, fingerprint="targets:cli")

    monkeypatch.setattr(cli, "audit_trail_for_settings", lambda _settings: _Trail())
    monkeypatch.setattr(cli, "PostgresTargetSetResolver", Targets, raising=False)
    expected_exit = 2 if outcome in {"report_audit_failed", "audit_failed", "incomplete"} else 1
    assert main(["shadow"]) == expected_exit
    assert read_engine.disposed is True
    output = capsys.readouterr().out
    assert "secret" not in output
    assert "sample_failures" not in output
    if outcome == "report_audit_failed":
        assert events == []
        assert "do not review a remediation plan" in output
        return
    if outcome in {"audit_failed", "incomplete"}:
        assert [event.kind for event in events] == ["quality_report"]
        assert "do not review a remediation plan" in output
        return
    assert [event.kind for event in events] == [
        "quality_report",
        "candidate_proposal",
        "plan_blocked" if outcome == "blocked" else "plan_compiled",
        "evaluation",
        "approval_review",
    ]
    assert events[1].predecessor_ids == [events[0].event_id]
    review = json.loads(output[output.index("{") :])
    assert review["approval_review"] == events[-1].review_payload
    assert review["review_event_id"] == events[-1].event_id
    assert review["plan"]["candidate_fingerprint"] == events[1].candidate_fingerprint


@pytest.mark.parametrize("command", ["suite", "demo"])
def test_db_backed_cli_commands_record_incomplete_report_audit_root(
    command: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import json

    from airflow_dq_agent import cli
    from airflow_dq_agent.contracts.fingerprints import report_payload_fingerprint

    raw = _error_report()
    report = raw.model_copy(update={"fingerprint": report_payload_fingerprint(raw)})
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setenv("TRACE_POSTGRES", "false")
    monkeypatch.setenv("TRACES_DIR", str(tmp_path))
    monkeypatch.setattr(cli, "_report", lambda no_db: report if not no_db else green_report())

    assert main([command]) == 2

    lines = (tmp_path / "agent-traces.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    recorded = json.loads(lines[0])
    assert recorded["kind"] == "quality_report"
    assert recorded["quality_run_id"] == report.run_id
