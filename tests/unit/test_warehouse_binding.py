"""Engine-only WarehouseBinding and normalized warehouse environment identity."""

from __future__ import annotations

import dataclasses
import inspect
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy.engine import URL, make_url
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.agent.runner import (
    build_read_only_toolset,
    get_observed_schema,
    sample_failing_rows,
)
from airflow_dq_agent.apply.executor import apply_plan, dry_run_plan
from airflow_dq_agent.contracts.models import (
    AuditEvent,
    CandidateAction,
    DecisionBinding,
    HumanDecision,
    Proposal,
    QualityEvidence,
    RemediationPlan,
    TargetSet,
)
from airflow_dq_agent.contracts.tables import get_table_contract
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.admission import create_apply_admission
from airflow_dq_agent.planning.integrity import warehouse_environment_id as integrity_env_id
from airflow_dq_agent.planning.review import build_approval_review
from airflow_dq_agent.planning.targets import PostgresTargetSetResolver
from airflow_dq_agent.traces import InMemoryAuditRepository
from airflow_dq_agent.traces.lineage import decision_event, review_event
from airflow_dq_agent.traces.repository import PostgresAuditRepository
from airflow_dq_agent.warehouse.db import WarehouseBinding, make_engine, warehouse_environment_id


@pytest.fixture(autouse=True)
def _settings_ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)


NOW = datetime(2026, 8, 30, tzinfo=UTC)
SAMPLE_CHECK_ID = "fact_orders.total_amount.completeness"


def _raiser(*_: object, **__: object) -> None:
    raise AssertionError("settings or engine factory must not be called")


class _Resolver:
    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, **_: object) -> TargetSet:
        return TargetSet(count=5, fingerprint="targets:binding-v1")


def _scoped_proposal() -> tuple[Any, Proposal]:
    report = seeded_failure_report()
    failed = report.get(SAMPLE_CHECK_ID)
    assert failed is not None
    scoped = report.model_copy(update={"checks": [failed]})
    from airflow_dq_agent.contracts.fingerprints import report_payload_fingerprint

    scoped = scoped.model_copy(update={"fingerprint": report_payload_fingerprint(scoped)})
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
        confidence=0.9,
    )
    return scoped, proposal


def _approved_quarantine_plan(
    now: datetime,
) -> tuple[RemediationPlan, Any, Any, Any]:
    report, proposal = _scoped_proposal()
    plan = compile_remediation_plan(report, proposal, target_sets=_Resolver())
    evaluation = evaluate_plan(plan)
    review = build_approval_review(plan, evaluation)
    shown = review_event(review, evaluation, "evaluation-event-1")
    decision = HumanDecision(
        decision="Approve",
        actor="approver-1",
        note="Reviewed target set.",
        decided_at=now,
        review_fingerprint=review.fingerprint,
    )
    event = decision_event(
        plan.quality_run_id,
        decision,
        shown,
        binding=DecisionBinding(
            plan_id=plan.plan_id,
            plan_fingerprint=plan.fingerprint,
            evaluation_id=evaluation.evaluation_id,
            evaluation_fingerprint=evaluation.fingerprint,
        ),
    )
    admission = create_apply_admission(
        plan,
        evaluation,
        decision.model_copy(update={"audit_event_id": event.event_id}),
        report=report,
        now=now,
        audit_repository=InMemoryAuditRepository([shown, event]),
    )
    return plan, evaluation, admission, report


def test_binding_is_frozen_engine_only_and_hides_credentials() -> None:
    engine = make_engine("postgresql+psycopg://role:s3cret@db-host:5432/wh?sslmode=require")
    binding = WarehouseBinding(engine)

    assert binding.engine is engine
    assert binding.environment_id == "db-host:5432/wh"
    assert "s3cret" not in binding.environment_id
    assert "role" not in binding.environment_id
    assert "sslmode" not in binding.environment_id
    assert not hasattr(binding, "from_dsn")
    with pytest.raises(dataclasses.FrozenInstanceError):
        binding.engine = engine  # type: ignore[misc]


def test_environment_id_normalization() -> None:
    assert integrity_env_id is warehouse_environment_id
    assert warehouse_environment_id("postgresql+psycopg://localhost/warehouse") == (
        "localhost:5432/warehouse"
    )
    assert warehouse_environment_id("postgresql+psycopg://localhost:5432/warehouse") == (
        "localhost:5432/warehouse"
    )
    assert (
        warehouse_environment_id("postgresql+psycopg:///warehouse?host=/cluster_a")
        == "/cluster_a:5432/warehouse"
    )
    assert (
        warehouse_environment_id("postgresql+psycopg:///warehouse?host=/cluster_b")
        == "/cluster_b:5432/warehouse"
    )
    assert warehouse_environment_id("postgresql+psycopg://localhost:5432/warehouse?port=5433") == (
        "localhost:5433/warehouse"
    )
    assert warehouse_environment_id(
        "postgresql+psycopg://localhost:5432/warehouse?host=h1:5433"
    ) == ("h1:5433/warehouse")
    assert (
        warehouse_environment_id("postgresql+psycopg://localhost/warehouse?dbname=otherdb")
        == "localhost:5432/otherdb"
    )
    assert warehouse_environment_id("postgresql+psycopg://?host=h1&dbname=db1") == "h1:5432/db1"
    assert (
        warehouse_environment_id(
            "postgresql+psycopg://localhost/warehouse?HOST=h2&PORT=5433&DBNAME=other"
        )
        == "localhost:5432/warehouse"
    )
    single_tuple_url = URL.create(
        "postgresql+psycopg",
        host="localhost",
        database="warehouse",
        query={"host": ("h1",)},
    )
    assert warehouse_environment_id(single_tuple_url) == "h1:5432/warehouse"
    assert warehouse_environment_id("postgresql+psycopg://[::1]/warehouse") == "::1:5432/warehouse"
    assert warehouse_environment_id("sqlite:///:memory:") == ":/:memory:"


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql+psycopg://localhost/warehouse?host=h1&host=h2",
        "postgresql+psycopg://localhost/warehouse?host=h1,h2",
        URL.create("postgresql+psycopg", host="h1,h2", database="wh"),
        "postgresql+psycopg://localhost/warehouse?host=h1:5433&port=5434",
        "postgresql+psycopg://localhost/warehouse?host=h1:notaport",
        "postgresql+psycopg://localhost/warehouse?host=:5433",
        "postgresql+psycopg://localhost/warehouse?host=h1:",
        "postgresql+psycopg://localhost/warehouse?host=[::1]:5433",
        "postgresql+psycopg://localhost/warehouse?port=5433&port=5434",
        "postgresql+psycopg://localhost/warehouse?port=5433,5434",
        "postgresql+psycopg://localhost/warehouse?port=notaport",
        "postgresql+psycopg://localhost/warehouse?dbname=a&dbname=b",
        "postgresql+psycopg://localhost/warehouse?service=myservice",
        "postgresql+psycopg://localhost/warehouse?hostaddr=10.0.0.1",
        "postgresql+psycopg://localhost/warehouse?host=%20",
        URL.create("postgresql+psycopg", host="localhost", database="wh", query={"host": ""}),
        URL.create("postgresql+psycopg", host="localhost", database="wh", query={"host": ()}),
        "postgresql+psycopg://",
        "postgresql+psycopg:///warehouse",
        "postgresql+psycopg://localhost",
        "postgresql+psycopg://localhost/",
    ],
)
def test_environment_id_refuses_ambiguous_or_incomplete_postgres_urls(dsn: str | URL) -> None:
    with pytest.raises(ValueError):
        warehouse_environment_id(dsn)


def test_compile_reads_resolver_environment_id_without_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("airflow_dq_agent.config.get_settings", _raiser)
    report, proposal = _scoped_proposal()

    plan = compile_remediation_plan(report, proposal, target_sets=_Resolver())

    assert plan.warehouse_environment_id == "localhost:5433/warehouse"


def test_compile_explicit_environment_id_wins_over_resolver() -> None:
    report, proposal = _scoped_proposal()

    plan = compile_remediation_plan(
        report,
        proposal,
        target_sets=_Resolver(),
        warehouse_environment_id="staging.example:5432/warehouse",
    )

    assert plan.warehouse_environment_id == "staging.example:5432/warehouse"


def test_compile_rejects_empty_resolver_environment_id() -> None:
    class _EmptyResolver:
        warehouse_environment_id = ""

        def resolve(self, **_: object) -> TargetSet:
            return TargetSet(count=1, fingerprint="targets:empty")

    report, proposal = _scoped_proposal()

    with pytest.raises(ValueError, match="non-empty string"):
        compile_remediation_plan(report, proposal, target_sets=_EmptyResolver())


@pytest.mark.parametrize("bad_env_id", ["", "   "])
def test_compile_rejects_empty_explicit_environment_id(bad_env_id: str) -> None:
    report, proposal = _scoped_proposal()

    with pytest.raises(ValueError, match="non-empty string"):
        compile_remediation_plan(
            report,
            proposal,
            target_sets=_Resolver(),
            warehouse_environment_id=bad_env_id,
        )


def test_postgres_target_resolver_accepts_one_warehouse_source() -> None:
    dsn = "postgresql+psycopg://dq:dq@localhost:5433/warehouse"
    engine = make_engine(dsn)
    binding = WarehouseBinding(engine)

    from_dsn = PostgresTargetSetResolver(dsn=dsn)
    from_engine = PostgresTargetSetResolver(engine=engine)
    from_binding = PostgresTargetSetResolver(binding=binding)

    for resolver in (from_dsn, from_engine, from_binding):
        assert resolver.warehouse_environment_id == "localhost:5433/warehouse"
        assert resolver.binding.environment_id == "localhost:5433/warehouse"
    assert from_binding.binding is binding
    with pytest.raises(ValueError, match="one of binding, engine, or dsn"):
        PostgresTargetSetResolver(binding=binding, engine=engine)


class _BeginTrackingEngine:
    def __init__(self, dsn: str) -> None:
        self.url = make_url(dsn)
        self.begin_calls = 0

    def begin(self) -> None:
        self.begin_calls += 1
        raise AssertionError("engine.begin() must not be called")


def test_apply_plan_refuses_mismatched_environment_before_connecting() -> None:
    plan, evaluation, admission, report = _approved_quarantine_plan(NOW)
    assert plan.warehouse_environment_id == "localhost:5433/warehouse"
    other = _BeginTrackingEngine("postgresql+psycopg://dq:dq@other-host:5432/warehouse")

    with pytest.raises(PermissionError, match="different warehouse/environment"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            binding=WarehouseBinding(other),  # type: ignore[arg-type]
            clock=lambda: NOW,
            run_id="unit-binding-mismatch",
        )

    assert other.begin_calls == 0
    assert "warehouse_environment_id" not in inspect.signature(apply_plan).parameters


@pytest.mark.parametrize("source", ["binding", "engine"])
def test_dry_run_plan_refuses_mismatched_environment_before_connecting(source: str) -> None:
    plan, evaluation, _admission, report = _approved_quarantine_plan(NOW)
    evaluation = evaluation.model_copy(update={"audit_event_id": "evaluation-event-1"})
    assert plan.warehouse_environment_id == "localhost:5433/warehouse"
    other = _BeginTrackingEngine("postgresql+psycopg://dq:dq@other-host:5432/warehouse")
    events: list[object] = []

    class _RecordingTrail:
        def append(self, event: object) -> None:
            events.append(event)

    kwargs: dict[str, Any] = {
        "report": report,
        "run_id": f"unit-dry-run-binding-mismatch-{source}",
        "audit_trail": _RecordingTrail(),
    }
    if source == "binding":
        kwargs["binding"] = WarehouseBinding(other)  # type: ignore[arg-type]
    else:
        kwargs["engine"] = other

    with pytest.raises(
        PermissionError,
        match="Refusing dry run: dry run connection is a different warehouse/environment",
    ):
        dry_run_plan(plan, evaluation, **kwargs)

    assert other.begin_calls == 0
    assert events == []
    assert "warehouse_environment_id" not in inspect.signature(dry_run_plan).parameters


def test_dry_run_plan_accepts_matching_environment() -> None:
    plan, evaluation, _admission, report = _approved_quarantine_plan(NOW)
    evaluation = evaluation.model_copy(update={"audit_event_id": "evaluation-event-1"})
    assert plan.warehouse_environment_id == "localhost:5433/warehouse"
    events: list[object] = []

    class _MatchingConnection:
        def __init__(self) -> None:
            self.statements: list[str] = []

        def execute(self, statement: object) -> None:
            self.statements.append(str(statement))

    class _MatchingTransaction:
        def __init__(self) -> None:
            self.connection = _MatchingConnection()

        def __enter__(self) -> _MatchingConnection:
            return self.connection

        def __exit__(self, *_: object) -> None:
            return None

    class _MatchingEngine:
        def __init__(self, dsn: str) -> None:
            self.url = make_url(dsn)
            self.begin_calls = 0
            self.transaction = _MatchingTransaction()

        def begin(self) -> _MatchingTransaction:
            self.begin_calls += 1
            return self.transaction

    class _MatchingRechecker:
        def recheck(self, _: object, item: object) -> TargetSet:
            return item.target_set  # type: ignore[union-attr]

    class _RecordingTrail:
        def append(self, event: object) -> None:
            events.append(event)

    engine = _MatchingEngine("postgresql+psycopg://dq:dq@localhost:5433/warehouse")

    result = dry_run_plan(
        plan,
        evaluation,
        report=report,
        binding=WarehouseBinding(engine),  # type: ignore[arg-type]
        run_id="unit-dry-run-binding-match",
        resolver=_MatchingRechecker(),
        audit_trail=_RecordingTrail(),
    )

    assert engine.begin_calls == 1
    assert result.dry_run is True
    assert result.plan_id == plan.plan_id
    assert len(result.steps) == 1
    assert [getattr(event, "kind", None) for event in events] == ["dry_run"]


def test_apply_plan_refuses_more_than_one_warehouse_source() -> None:
    plan, evaluation, admission, report = _approved_quarantine_plan(NOW)
    dsn = "postgresql+psycopg://dq:dq@localhost:5433/warehouse"
    binding = WarehouseBinding(make_engine(dsn))

    with pytest.raises(ValueError, match="one of binding, engine, or dsn"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            binding=binding,
            engine=make_engine(dsn),
            clock=lambda: NOW,
        )
    with pytest.raises(ValueError, match="one of binding, engine, or dsn"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            binding=binding,
            dsn=dsn,
            clock=lambda: NOW,
        )


class _AuditResult:
    def __init__(self, row: tuple[str, ...]) -> None:
        self._row = row

    def first(self) -> tuple[str, ...]:
        return self._row


class _AuditConnection:
    def __init__(self, body: str) -> None:
        self._body = body

    def __enter__(self) -> _AuditConnection:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, _statement: object, _params: object) -> _AuditResult:
        return _AuditResult((self._body,))


class _AuditEngine:
    def __init__(self, body: str) -> None:
        self._body = body
        self.connect_calls = 0

    def connect(self) -> _AuditConnection:
        self.connect_calls += 1
        return _AuditConnection(self._body)


def test_postgres_audit_repository_reads_from_supplied_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("airflow_dq_agent.traces.repository.make_engine", _raiser)
    monkeypatch.setattr("airflow_dq_agent.traces.repository.get_settings", _raiser)
    event = AuditEvent(kind="dry_run", quality_run_id="run-1", fingerprint="sha256:test")
    engine = _AuditEngine(event.model_dump_json())

    loaded = PostgresAuditRepository(engine=engine).get(event.event_id)  # type: ignore[arg-type]

    assert loaded == event
    assert engine.connect_calls == 1


def test_postgres_audit_repository_refuses_dsn_and_engine_together() -> None:
    with pytest.raises(ValueError, match="dsn or engine, not both"):
        PostgresAuditRepository(
            "postgresql+psycopg://dq:dq@localhost:5433/warehouse", engine=object()
        )  # type: ignore[arg-type]


class _SampleResult:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def mappings(self) -> list[dict[str, Any]]:
        return self._rows


class _SampleConnection:
    def __init__(self) -> None:
        self.statements: list[str] = []

    def __enter__(self) -> _SampleConnection:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, statement: object, _params: object) -> _SampleResult:
        self.statements.append(str(statement))
        return _SampleResult([{"order_id": 9001, "total_amount": None}])


class _SampleEngine:
    def __init__(self) -> None:
        self.url = make_url("postgresql+psycopg://reader:read-secret@read-host:65432/warehouse")
        self.connection = _SampleConnection()

    def connect(self) -> _SampleConnection:
        return self.connection


def test_bound_read_tools_hide_engine_and_use_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pydantic_ai.toolsets import FunctionToolset

    engine = _SampleEngine()
    toolset = build_read_only_toolset(read_engine=engine)  # type: ignore[arg-type]

    assert isinstance(toolset, FunctionToolset)
    assert "sample_failing_rows" in toolset.tools
    assert "get_observed_schema" in toolset.tools
    sample_schema = toolset.tools["sample_failing_rows"].function_schema.json_schema
    assert set(sample_schema["properties"]) == {"check_id", "limit"}
    schema_schema = toolset.tools["get_observed_schema"].function_schema.json_schema
    assert set(schema_schema["properties"]) == {"table"}
    for schema in (sample_schema, schema_schema):
        assert "engine" not in schema["properties"]
        assert "dsn" not in schema["properties"]

    monkeypatch.setattr("airflow_dq_agent.agent.runner.make_engine", _raiser)
    rows = toolset.tools["sample_failing_rows"].function(check_id=SAMPLE_CHECK_ID, limit=5)

    assert rows == [{"order_id": 9001, "total_amount": None}]
    assert engine.connection.statements


def test_bound_schema_tool_uses_bound_engine(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = make_engine("sqlite:///:memory:")
    contract = get_table_contract("dim_customer")
    seen_engines: list[object] = []

    class _Inspector:
        def get_columns(self, table: str, *, schema: str | None = None) -> list[dict[str, str]]:
            assert table == contract.table
            assert schema == contract.schema_name
            return [
                {"name": "customer_id", "type": "INTEGER"},
                {"name": "name", "type": "TEXT"},
            ]

    def fake_inspect(target: object) -> _Inspector:
        seen_engines.append(target)
        return _Inspector()

    toolset = build_read_only_toolset(read_engine=engine)
    monkeypatch.setattr("airflow_dq_agent.agent.runner.make_engine", _raiser)
    monkeypatch.setattr("airflow_dq_agent.agent.runner.inspect", fake_inspect)

    observed = toolset.tools["get_observed_schema"].function(table="dim_customer")

    assert seen_engines == [engine]
    assert observed == {"customer_id": "INTEGER", "name": "TEXT"}


def test_read_functions_refuse_dsn_and_engine_together() -> None:
    engine = make_engine("sqlite:///:memory:")

    with pytest.raises(ValueError, match="one of dsn or engine"):
        sample_failing_rows(SAMPLE_CHECK_ID, dsn="postgresql+psycopg://x/y", engine=engine)
    with pytest.raises(ValueError, match="one of dsn or engine"):
        get_observed_schema("dim_customer", dsn="postgresql+psycopg://x/y", engine=engine)
