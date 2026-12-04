"""Read credential selection at quality and proposer read seams."""

from __future__ import annotations

import importlib.util
import sys
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.agent.runner import (
    _get_observed_schema_tool,
    _sample_failing_rows_tool,
    get_observed_schema,
    sample_failing_rows,
)
from airflow_dq_agent.cli import main
from airflow_dq_agent.config import get_settings
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.quality.suite import run_quality_suite
from airflow_dq_agent.warehouse.db import make_engine


@pytest.fixture(autouse=True)
def _settings_ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)


DAG_PATH = Path(__file__).resolve().parents[2] / "dags" / "dq_daily.py"

READ_DSN = "postgresql+psycopg://reader:read-secret@read-host:65432/warehouse"
WAREHOUSE_DSN = "postgresql+psycopg://warehouse:wh-secret@wh-host:5433/warehouse"
APPLY_DSN = "postgresql+psycopg://applier:ap-secret@ap-host:5433/warehouse"
AUDIT_DSN = "postgresql+psycopg://audit:au-secret@au-host:5433/warehouse"
OVERRIDE_DSN = "postgresql+psycopg://override:ov-secret@ov-host:65432/warehouse"
SAMPLE_CHECK_ID = "fact_orders.total_amount.completeness"
OBSERVED_TABLE = "dim_customer"
SUITE_ENGINE = "airflow_dq_agent.quality.suite.make_engine"
CLI_ENGINE = "airflow_dq_agent.cli.make_engine"
RUNNER_ENGINE = "airflow_dq_agent.agent.runner.make_engine"


def _configure_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("READ_DSN", READ_DSN)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    monkeypatch.setenv("APPLY_DSN", APPLY_DSN)


def test_runtime_settings_keep_read_warehouse_apply_and_audit_separate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    monkeypatch.setenv("AUDIT_DSN", AUDIT_DSN)

    settings = get_settings()

    assert settings.read_dsn == READ_DSN
    assert settings.warehouse_dsn == WAREHOUSE_DSN
    assert settings.apply_dsn == APPLY_DSN
    assert settings.audit_dsn == AUDIT_DSN


def _capture_engine(monkeypatch: pytest.MonkeyPatch, target: str) -> list[str | None]:
    seen: list[str | None] = []

    def fake_make_engine(dsn: str | None = None):
        seen.append(dsn)
        raise RuntimeError("engine-probe")

    monkeypatch.setattr(target, fake_make_engine)
    return seen


def test_quality_suite_uses_configured_read_dsn_when_no_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, SUITE_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        run_quality_suite()

    assert seen == [READ_DSN]


def test_quality_suite_explicit_override_wins_over_configured_read_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, SUITE_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        run_quality_suite(OVERRIDE_DSN)

    assert seen == [OVERRIDE_DSN]


def test_quality_suite_uses_warehouse_only_when_no_read_override_or_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("READ_DSN", raising=False)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    monkeypatch.setenv("APPLY_DSN", APPLY_DSN)
    seen = _capture_engine(monkeypatch, SUITE_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        run_quality_suite()

    assert seen == [WAREHOUSE_DSN]


def test_cli_suite_uses_configured_read_dsn(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, CLI_ENGINE)

    assert main(["suite"]) == 2

    assert seen == [READ_DSN]
    assert WAREHOUSE_DSN not in seen
    assert APPLY_DSN not in seen
    output = capsys.readouterr().out.lower()
    assert "setup or execution error" in output
    assert "read-secret" not in output


def test_cli_suite_uses_warehouse_only_when_no_read_setting(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("READ_DSN", raising=False)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    monkeypatch.setenv("APPLY_DSN", APPLY_DSN)
    seen = _capture_engine(monkeypatch, CLI_ENGINE)

    assert main(["suite"]) == 2

    assert seen == [WAREHOUSE_DSN]
    output = capsys.readouterr().out.lower()
    assert "setup or execution error" in output
    assert "wh-secret" not in output


def test_cli_suite_read_failure_stops_without_leaking_credentials(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    secret = "s3cret-password"
    user = "ci-reader"
    bad_dsn = f"postgresql+psycopg://{user}:{secret}@127.0.0.1:1/warehouse"
    monkeypatch.setenv("READ_DSN", bad_dsn)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    monkeypatch.setenv("APPLY_DSN", APPLY_DSN)

    assert main(["suite"]) == 2

    output = capsys.readouterr().out
    assert "setup or execution error" in output.lower()
    _assert_no_credential_leak(output, secret=secret, user=user, dsn=bad_dsn)


def test_sample_failing_rows_uses_configured_read_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, RUNNER_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        sample_failing_rows(SAMPLE_CHECK_ID)

    assert seen == [READ_DSN]


def test_sample_failing_rows_explicit_override_wins_over_configured_read_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, RUNNER_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        sample_failing_rows(SAMPLE_CHECK_ID, dsn=OVERRIDE_DSN)

    assert seen == [OVERRIDE_DSN]


def test_get_observed_schema_uses_configured_read_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, RUNNER_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        get_observed_schema(OBSERVED_TABLE)

    assert seen == [READ_DSN]


def test_get_observed_schema_explicit_override_wins_over_configured_read_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, RUNNER_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        get_observed_schema(OBSERVED_TABLE, dsn=OVERRIDE_DSN)

    assert seen == [OVERRIDE_DSN]


def test_live_proposer_read_tools_use_configured_read_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, RUNNER_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        _sample_failing_rows_tool(SAMPLE_CHECK_ID)
    with pytest.raises(RuntimeError, match="engine-probe"):
        _get_observed_schema_tool(OBSERVED_TABLE)

    assert seen == [READ_DSN, READ_DSN]


def test_quality_suite_read_failure_does_not_fall_back_to_warehouse_or_apply(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, SUITE_ENGINE)

    with pytest.raises(RuntimeError):
        run_quality_suite()

    assert seen == [READ_DSN]
    assert WAREHOUSE_DSN not in seen
    assert APPLY_DSN not in seen


def test_sample_and_schema_read_failure_does_not_fall_back_to_warehouse_or_apply(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    seen = _capture_engine(monkeypatch, RUNNER_ENGINE)

    with pytest.raises(RuntimeError):
        sample_failing_rows(SAMPLE_CHECK_ID)
    with pytest.raises(RuntimeError):
        get_observed_schema(OBSERVED_TABLE)
    with pytest.raises(RuntimeError):
        _sample_failing_rows_tool(SAMPLE_CHECK_ID)
    with pytest.raises(RuntimeError):
        _get_observed_schema_tool(OBSERVED_TABLE)

    assert seen == [READ_DSN, READ_DSN, READ_DSN, READ_DSN]
    assert WAREHOUSE_DSN not in seen
    assert APPLY_DSN not in seen


def _assert_no_credential_leak(
    payload: BaseException | str, *, secret: str, user: str, dsn: str
) -> None:
    if isinstance(payload, str):
        text = payload
    else:
        parts = [str(payload), repr(payload)]
        current: BaseException | None = payload
        seen_ids: set[int] = set()
        while current is not None and id(current) not in seen_ids:
            seen_ids.add(id(current))
            parts.append(str(current))
            parts.append(repr(current))
            current = current.__cause__ or current.__context__
        text = "\n".join(parts)
    assert secret not in text
    assert user not in text
    assert dsn not in text
    assert "postgresql+" not in text.lower()


def test_quality_suite_read_failure_does_not_expose_dsn_or_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "s3cret-password"
    user = "ci-reader"
    bad_dsn = f"postgresql+psycopg://{user}:{secret}@127.0.0.1:1/warehouse"
    monkeypatch.setenv("READ_DSN", bad_dsn)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    monkeypatch.setenv("APPLY_DSN", APPLY_DSN)

    with pytest.raises(RuntimeError, match="Read connection failed") as excinfo:
        run_quality_suite()

    _assert_no_credential_leak(excinfo.value, secret=secret, user=user, dsn=bad_dsn)


def test_sample_failing_rows_read_failure_does_not_expose_dsn_or_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "s3cret-password"
    user = "ci-reader"
    bad_dsn = f"postgresql+psycopg://{user}:{secret}@127.0.0.1:1/warehouse"
    monkeypatch.setenv("READ_DSN", bad_dsn)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)

    with pytest.raises(RuntimeError, match="Read connection failed") as excinfo:
        sample_failing_rows(SAMPLE_CHECK_ID)

    _assert_no_credential_leak(excinfo.value, secret=secret, user=user, dsn=bad_dsn)


def test_get_observed_schema_read_failure_does_not_expose_dsn_or_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "s3cret-password"
    user = "ci-reader"
    bad_dsn = f"postgresql+psycopg://{user}:{secret}@127.0.0.1:1/warehouse"
    monkeypatch.setenv("READ_DSN", bad_dsn)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)

    with pytest.raises(RuntimeError, match="Read connection failed") as excinfo:
        get_observed_schema(OBSERVED_TABLE)

    _assert_no_credential_leak(excinfo.value, secret=secret, user=user, dsn=bad_dsn)


def test_live_proposer_read_tools_read_failure_does_not_expose_dsn_or_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "s3cret-password"
    user = "ci-reader"
    bad_dsn = f"postgresql+psycopg://{user}:{secret}@127.0.0.1:1/warehouse"
    monkeypatch.setenv("READ_DSN", bad_dsn)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    monkeypatch.setenv("APPLY_DSN", APPLY_DSN)

    with pytest.raises(RuntimeError, match=r"^Read connection failed$") as sample_exc:
        _sample_failing_rows_tool(SAMPLE_CHECK_ID)
    with pytest.raises(RuntimeError, match=r"^Read connection failed$") as schema_exc:
        _get_observed_schema_tool(OBSERVED_TABLE)

    _assert_no_credential_leak(sample_exc.value, secret=secret, user=user, dsn=bad_dsn)
    _assert_no_credential_leak(schema_exc.value, secret=secret, user=user, dsn=bad_dsn)


def test_make_engine_without_override_keeps_warehouse_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_credentials(monkeypatch)
    rendered = make_engine().url.render_as_string(hide_password=False)
    assert rendered == WAREHOUSE_DSN
    assert READ_DSN not in rendered
    assert APPLY_DSN not in rendered


@pytest.mark.parametrize("operation", ["suite", "samples", "schema"])
def test_malformed_read_dsn_has_controlled_error(
    operation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(
        "READ_DSN", "postgresql+psycopg://reader:password@localhost:private-port/warehouse"
    )
    with pytest.raises(RuntimeError, match=r"^Read connection failed$"):
        if operation == "suite":
            run_quality_suite()
        elif operation == "samples":
            sample_failing_rows(SAMPLE_CHECK_ID)
        else:
            get_observed_schema(OBSERVED_TABLE)


def test_sample_failing_rows_uses_warehouse_only_when_no_read_override_or_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("READ_DSN", raising=False)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    monkeypatch.setenv("APPLY_DSN", APPLY_DSN)
    seen = _capture_engine(monkeypatch, RUNNER_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        sample_failing_rows(SAMPLE_CHECK_ID)

    assert seen == [WAREHOUSE_DSN]


def test_get_observed_schema_uses_warehouse_only_when_no_read_override_or_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("READ_DSN", raising=False)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    monkeypatch.setenv("APPLY_DSN", APPLY_DSN)
    seen = _capture_engine(monkeypatch, RUNNER_ENGINE)

    with pytest.raises(RuntimeError, match="engine-probe"):
        get_observed_schema(OBSERVED_TABLE)

    assert seen == [WAREHOUSE_DSN]


def _load_dag_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[types.ModuleType, dict[str, Callable[..., Any]]]:
    unused = "postgresql+psycopg://dq:dq@localhost:1/unused-warehouse"
    monkeypatch.setenv("WAREHOUSE_DSN", unused)
    monkeypatch.delenv("READ_DSN", raising=False)
    monkeypatch.delenv("AUDIT_DSN", raising=False)
    monkeypatch.delenv("APPLY_DSN", raising=False)
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setenv("APPLY_MODE", "off")

    exceptions_module = types.ModuleType("airflow.exceptions")

    class AirflowSkipException(Exception): ...

    exceptions_module.AirflowSkipException = AirflowSkipException
    sdk_module = types.ModuleType("airflow.sdk")
    tasks: dict[str, Callable[..., Any]] = {}

    def _stub_dag(
        *_args: Any, **_kwargs: Any
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def wrap(fn: Callable[..., Any]) -> Callable[..., Any]:
            return fn

        return wrap

    class _Wire:
        def __rshift__(self, other: object) -> object:
            return other

        def __rrshift__(self, other: object) -> object:
            return self

    def _stub_task(
        fn: Callable[..., Any] | None = None, **_kwargs: Any
    ) -> Callable[..., Any] | Callable[[Callable[..., Any]], Callable[..., Any]]:
        def register(candidate: Callable[..., Any]) -> Callable[..., Any]:
            tasks[candidate.__name__] = candidate

            def xcom_reference(*_call_args: Any, **_call_kwargs: Any) -> _Wire:
                return _Wire()

            xcom_reference.__name__ = candidate.__name__
            return xcom_reference

        return register if fn is None else register(fn)

    sdk_module.dag = _stub_dag
    sdk_module.task = _stub_task
    monkeypatch.setitem(sys.modules, "airflow", types.ModuleType("airflow"))
    monkeypatch.setitem(sys.modules, "airflow.exceptions", exceptions_module)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk_module)

    import airflow_dq_agent.airflow_hitl as airflow_hitl

    class _RecordingApprovalOperator:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.task_id = kwargs.get("task_id", args[0] if args else None)
            self.output = _Wire()

        def __rshift__(self, other: object) -> object:
            return other

        def __rrshift__(self, other: object) -> object:
            return self

    monkeypatch.setattr(airflow_hitl, "AuditedApprovalOperator", _RecordingApprovalOperator)

    spec = importlib.util.spec_from_file_location("dq_daily_read_credentials", DAG_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, tasks


def test_dag_suite_uses_bound_settings_not_stale_process_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module, tasks = _load_dag_tasks(monkeypatch)
    seen: list[str | None] = []

    class _FakeEngine:
        def dispose(self) -> None:
            return None

    class _Trail:
        def record_report(self, report: object) -> object:
            return type("Recorded", (), {"report": report})()

    def fake_make_engine(dsn: str | None = None) -> _FakeEngine:
        seen.append(dsn)
        return _FakeEngine()

    module.settings = module.settings.model_copy(
        update={"warehouse_dsn": OVERRIDE_DSN, "read_dsn": None}
    )
    monkeypatch.setattr(module, "make_engine", fake_make_engine)
    monkeypatch.setattr(module, "read_quality_suite", lambda _engine: seeded_failure_report())
    monkeypatch.setattr(module, "audit_trail_for_settings", lambda _settings: _Trail())
    tasks["run_suite_task"]()

    assert seen == [OVERRIDE_DSN]


def test_dag_suite_uses_bound_read_dsn_not_process_env_or_warehouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module, tasks = _load_dag_tasks(monkeypatch)
    process_read = "postgresql+psycopg://process-reader:process-secret@process-host:1/warehouse"
    monkeypatch.setenv("READ_DSN", process_read)
    monkeypatch.setenv("WAREHOUSE_DSN", WAREHOUSE_DSN)
    seen: list[str | None] = []

    class _FakeEngine:
        def dispose(self) -> None:
            return None

    class _Trail:
        def record_report(self, report: object) -> object:
            return type("Recorded", (), {"report": report})()

    def fake_make_engine(dsn: str | None = None) -> _FakeEngine:
        seen.append(dsn)
        return _FakeEngine()

    module.settings = module.settings.model_copy(
        update={"warehouse_dsn": WAREHOUSE_DSN, "read_dsn": OVERRIDE_DSN}
    )
    monkeypatch.setattr(module, "make_engine", fake_make_engine)
    monkeypatch.setattr(module, "read_quality_suite", lambda _engine: seeded_failure_report())
    monkeypatch.setattr(module, "audit_trail_for_settings", lambda _settings: _Trail())
    tasks["run_suite_task"]()

    assert seen == [OVERRIDE_DSN]
    assert process_read not in seen
    assert WAREHOUSE_DSN not in seen


def test_dag_and_live_runner_map_malformed_read_dsn_without_credential_leak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from airflow_dq_agent.agent import run_proposal_agent
    from airflow_dq_agent.agent.runner import _run_live
    from airflow_dq_agent.config import Settings
    from airflow_dq_agent.evals import evaluate_proposal
    from airflow_dq_agent.quality import sample_free_report

    secret = "s3cret-password"
    user = "ci-reader"
    bad_dsn = f"postgresql+psycopg://{user}:{secret}@localhost:private-port/warehouse"
    module, tasks = _load_dag_tasks(monkeypatch)
    module.settings = module.settings.model_copy(update={"read_dsn": bad_dsn})

    with pytest.raises(RuntimeError, match=r"^Read connection failed$") as suite_exc:
        tasks["run_suite_task"]()
    _assert_no_credential_leak(suite_exc.value, secret=secret, user=user, dsn=bad_dsn)

    report = seeded_failure_report()
    proposal = run_proposal_agent(report).proposal
    candidate = {
        "proposal": proposal.model_dump(mode="json"),
        "candidate_event_id": "cand-event-1",
        "candidate_evaluation": evaluate_proposal(report, proposal).model_dump(mode="json"),
    }
    with pytest.raises(RuntimeError, match=r"^Read connection failed$") as plan_exc:
        tasks["prepare_plan_task"](sample_free_report(report), candidate)
    _assert_no_credential_leak(plan_exc.value, secret=secret, user=user, dsn=bad_dsn)

    live_settings = Settings(
        _env_file=None,
        llm_mode="live",
        openai_api_key="test-key",
        read_dsn=bad_dsn,
        warehouse_dsn=WAREHOUSE_DSN,
    )
    with pytest.raises(RuntimeError, match=r"^Read connection failed$") as live_exc:
        _run_live(report, live_settings)
    _assert_no_credential_leak(live_exc.value, secret=secret, user=user, dsn=bad_dsn)
