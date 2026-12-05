"""The bundled shadow DAG stays idle until one adopter registry is selected."""

from __future__ import annotations

import importlib.util
import sys
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any

import polars as pl
import pytest
import yaml
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.contracts.models import AuditEvent, QualitySuiteReport, TargetSet
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS
from airflow_dq_agent.lineage.graph import LINEAGE
from airflow_dq_agent.quality import run_suite_on_frames
from airflow_dq_agent.quality.registry import CHECK_SPECS
from airflow_dq_agent.traces import MirrorOutcome, RecordedReport, quality_report_event


@pytest.fixture(autouse=True)
def _settings_ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)


REPO = Path(__file__).resolve().parents[2]
DAG_PATH = REPO / "dags" / "dq_shadow.py"
INVOICE_REGISTRY = """
tables:
  - table: invoice
    schema_name: billing
    grain: one row per invoice_id
    description: Adopter invoice.
    primary_key: [invoice_id]
    columns:
      - name: invoice_id
        dtype: int64
        unique: true
      - name: amount
        dtype: float64
        nullable: true
checks:
  - check_id: invoice.amount.completeness
    table: invoice
    column: amount
    dimension: completeness
    description: amount must be present
    policies:
      - action_id: quarantine_nulls
"""


@pytest.fixture(autouse=True)
def restore_catalogs() -> None:
    contracts = dict(TABLE_CONTRACTS)
    checks = dict(CHECK_SPECS)
    lineage_edges = list(LINEAGE.edges)
    yield
    TABLE_CONTRACTS.clear()
    TABLE_CONTRACTS.update(contracts)
    CHECK_SPECS.clear()
    CHECK_SPECS.update(checks)
    LINEAGE.edges[:] = lineage_edges


def _stub_airflow(monkeypatch: pytest.MonkeyPatch) -> dict[str, Callable[..., Any]]:
    exceptions_module = types.ModuleType("airflow.exceptions")

    class AirflowSkipException(Exception):
        pass

    exceptions_module.AirflowSkipException = AirflowSkipException
    sdk_module = types.ModuleType("airflow.sdk")
    tasks: dict[str, Callable[..., Any]] = {}

    class _XComRef:
        def __init__(self, name: str) -> None:
            self.__name__ = name

        def __call__(self, *_args: Any, **_kwargs: Any) -> _XComRef:
            return self

        def __rshift__(self, other: object) -> object:
            return other

    def _stub_dag(
        *_args: Any, **_kwargs: Any
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def wrap(fn: Callable[..., Any]) -> Callable[..., Any]:
            return fn

        return wrap

    def _stub_task(
        fn: Callable[..., Any] | None = None, **_kwargs: Any
    ) -> Callable[..., Any] | Callable[[Callable[..., Any]], Callable[..., Any]]:
        def register(candidate: Callable[..., Any]) -> Callable[..., Any]:
            tasks[candidate.__name__] = candidate
            return _XComRef(candidate.__name__)

        return register if fn is None else register(fn)

    sdk_module.dag = _stub_dag
    sdk_module.task = _stub_task
    monkeypatch.setitem(sys.modules, "airflow", types.ModuleType("airflow"))
    monkeypatch.setitem(sys.modules, "airflow.exceptions", exceptions_module)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk_module)
    return tasks


def _load(
    monkeypatch: pytest.MonkeyPatch, module_name: str
) -> tuple[Any, dict[str, Callable[..., Any]]]:
    tasks = _stub_airflow(monkeypatch)
    sys.modules.pop(module_name, None)
    spec = importlib.util.spec_from_file_location(module_name, DAG_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, tasks


def test_shadow_dag_is_idle_without_a_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("REGISTRY_PATH", raising=False)
    module, tasks = _load(monkeypatch, "dq_shadow_idle")
    assert module.dq_shadow is None
    assert tasks == {}


def test_compose_passes_the_selected_registry_to_airflow_services() -> None:
    compose = yaml.safe_load((REPO / "docker-compose.yaml").read_text(encoding="utf-8"))
    for service in (
        "airflow-apiserver",
        "airflow-dag-processor",
        "airflow-scheduler",
        "airflow-triggerer",
    ):
        environment = compose["services"][service]["environment"]
        assert "REGISTRY_PATH" in environment
        assert environment["REGISTRY_PATH"] is None


@pytest.mark.parametrize("shadow_first", [True, False])
def test_selected_registry_is_exclusive_when_bundled_dags_are_imported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shadow_first: bool
) -> None:
    registry = tmp_path / "registry.yaml"
    registry.write_text(INVOICE_REGISTRY, encoding="utf-8")
    monkeypatch.setenv("REGISTRY_PATH", str(registry))
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("TRACE_POSTGRES", "true")
    monkeypatch.setenv("READ_DSN", "postgresql+psycopg://reader:x@localhost/warehouse")
    monkeypatch.setenv("AUDIT_DSN", "postgresql+psycopg://auditor:x@localhost/warehouse")
    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    tasks = _stub_airflow(monkeypatch)
    monkeypatch.setattr(
        "airflow_dq_agent.airflow_hitl.AuditedApprovalOperator",
        lambda **_kwargs: types.SimpleNamespace(output=None),
    )
    paths = [REPO / "dags/dq_daily.py", REPO / "examples/dq_external_invoice.py"]
    paths.insert(0 if shadow_first else len(paths), DAG_PATH)
    for index, path in enumerate(paths):
        spec = importlib.util.spec_from_file_location(f"selected_registry_{index}", path)
        assert spec is not None and spec.loader is not None
        spec.loader.exec_module(importlib.util.module_from_spec(spec))
    assert set(TABLE_CONTRACTS) == {"invoice"}
    assert set(CHECK_SPECS) == {"invoice.amount.completeness"}
    assert set(tasks) == {
        "run_suite_task",
        "propose_task",
        "audit_candidate_task",
        "prepare_plan_task",
    }


def _invoice_report() -> QualitySuiteReport:
    return run_suite_on_frames(
        {"invoice": pl.DataFrame({"invoice_id": [1, 2], "amount": [10.0, None]})}
    )


def test_shadow_dag_refuses_jsonl_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    registry = tmp_path / "registry.yaml"
    registry.write_text(INVOICE_REGISTRY, encoding="utf-8")
    monkeypatch.setenv("REGISTRY_PATH", str(registry))
    monkeypatch.setenv("TRACE_POSTGRES", "false")
    monkeypatch.setenv("READ_DSN", "postgresql+psycopg://reader:x@localhost/warehouse")
    monkeypatch.setenv("AUDIT_DSN", "postgresql+psycopg://auditor:x@localhost/warehouse")
    with pytest.raises(RuntimeError, match="TRACE_POSTGRES=true"):
        _load(monkeypatch, "dq_shadow_jsonl")


def test_shadow_dag_prepares_one_registry_and_no_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = tmp_path / "registry.yaml"
    registry.write_text(INVOICE_REGISTRY, encoding="utf-8")
    monkeypatch.setenv("REGISTRY_PATH", str(registry))
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setenv("APPLY_MODE", "off")
    monkeypatch.setenv("TRACE_POSTGRES", "true")
    monkeypatch.setenv("READ_DSN", "postgresql+psycopg://reader:x@localhost/warehouse")
    monkeypatch.setenv("AUDIT_DSN", "postgresql+psycopg://auditor:x@localhost/warehouse")
    monkeypatch.setenv("MAX_TARGET_ROWS", "77")
    module, tasks = _load(monkeypatch, "dq_shadow_run")
    assert set(tasks) == {
        "run_suite_task",
        "propose_task",
        "audit_candidate_task",
        "prepare_plan_task",
    }
    events: list[AuditEvent] = []

    class _FakeEngine:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

        def dispose(self) -> None:
            return None

    class _Trail:
        def record_report(self, report: QualitySuiteReport) -> RecordedReport:
            event = quality_report_event(report)
            events.append(event)
            return RecordedReport(
                report=report.model_copy(update={"audit_event_id": event.event_id}),
                event=event,
                mirror=MirrorOutcome(ok=True),
            )

        def append(self, event: AuditEvent) -> MirrorOutcome:
            events.append(event)
            return MirrorOutcome(ok=True)

    class Targets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def __init__(self, *, binding: object, max_target_rows: int | None = None) -> None:
            assert binding.engine.dsn.startswith("postgresql+psycopg://reader")  # type: ignore[attr-defined]
            assert isinstance(max_target_rows, int) and not isinstance(max_target_rows, bool)
            assert max_target_rows == 77

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=1, fingerprint="targets:invoice")

    monkeypatch.setattr(module, "make_engine", _FakeEngine)
    monkeypatch.setattr(module, "read_quality_suite", lambda _engine: _invoice_report())
    monkeypatch.setattr(module, "audit_trail_for_settings", lambda _settings: _Trail())
    monkeypatch.setattr(module, "PostgresTargetSetResolver", Targets)
    report = tasks["run_suite_task"]()
    proposal = tasks["propose_task"](report)
    candidate = tasks["audit_candidate_task"](report, proposal)
    prepared = tasks["prepare_plan_task"](report, candidate)
    assert "billing.invoice" in prepared["shadow_review"]
    assert "No Human Decision" in prepared["shadow_review"]
    assert "does not repair source data" in prepared["shadow_review"]
    assert [event.kind for event in events] == [
        "quality_report",
        "candidate_proposal",
        "plan_compiled",
        "evaluation",
        "approval_review",
    ]
    assert events[1].predecessor_ids == [events[0].event_id]
    assert "fact_orders.total_amount.completeness" not in CHECK_SPECS
