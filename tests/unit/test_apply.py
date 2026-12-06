import inspect
import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, OperationalError
from tests.settings_isolation import use_settings_without_dotenv

import airflow_dq_agent.action_definitions as action_definitions
from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.apply.executor import apply_plan, dry_run_plan
from airflow_dq_agent.contracts.fingerprints import (
    canonical_fingerprint,
    report_payload_fingerprint,
)
from airflow_dq_agent.contracts.models import (
    ApplyAdmission,
    CandidateAction,
    DecisionBinding,
    EvalReport,
    HumanDecision,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
    RemediationPlan,
    TargetSet,
)
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS
from airflow_dq_agent.demo import seeded_failure_report
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.admission import AdmissionExpiredError, create_apply_admission
from airflow_dq_agent.planning.review import build_approval_review
from airflow_dq_agent.traces import InMemoryAuditRepository
from airflow_dq_agent.traces.lineage import apply_result_event, decision_event, review_event
from airflow_dq_agent.traces.writer import TRACE_FILENAME


@pytest.fixture(autouse=True)
def _settings_ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.delenv("APPLY_MODE", raising=False)
    monkeypatch.delenv("TRACE_POSTGRES", raising=False)


class _RecordingConnection:
    def __init__(self) -> None:
        self.statements: list[str] = []

    def execute(self, statement: object) -> None:
        self.statements.append(str(statement))


class _RecordingTransaction:
    def __init__(self) -> None:
        self.connection = _RecordingConnection()

    def __enter__(self) -> _RecordingConnection:
        return self.connection

    def __exit__(self, *_: object) -> None:
        return None


class _RecordingEngine:
    def __init__(self, dsn: str = "postgresql+psycopg://dq:dq@localhost:5433/warehouse") -> None:
        self.transaction = _RecordingTransaction()
        self.url = make_url(dsn)

    def begin(self) -> _RecordingTransaction:
        return self.transaction


class _TargetSets:
    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, **_: object) -> TargetSet:
        return TargetSet(count=5, fingerprint="targets:orders-null-v1")


class _MatchingTargetResolver:
    def __init__(self, **_: object) -> None:
        pass

    def recheck(self, _: object, item: object) -> TargetSet:
        return item.target_set  # type: ignore[union-attr]


class _MutationRecordingConnection:
    def __init__(self) -> None:
        self.statements: list[str] = []

    def execute(self, statement: object, *_: object) -> object:
        self.statements.append(str(statement))
        return type(
            "Result",
            (),
            {"rowcount": 1, "scalar": lambda self: None, "first": lambda self: None},
        )()


class _MutationRecordingTransaction:
    def __init__(self) -> None:
        self.connection = _MutationRecordingConnection()

    def __enter__(self) -> _MutationRecordingConnection:
        return self.connection

    def __exit__(self, *_: object) -> None:
        return None


class _MutationRecordingEngine:
    def __init__(self, dsn: str = "postgresql+psycopg://dq:dq@localhost:5433/warehouse") -> None:
        self.transaction = _MutationRecordingTransaction()
        self.url = make_url(dsn)

    def begin(self) -> _MutationRecordingTransaction:
        return self.transaction


class _NoopAuditSink:
    def append(self, _: object) -> None:
        pass


class _RecordingTrail:
    """An audit trail double that keeps the events it is given."""

    def __init__(self, events: list[object]) -> None:
        self._events = events

    def append(self, event: object) -> None:
        self._events.append(event)


class _ParamRecordingConnection:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, object] | None]] = []

    def execute(self, statement: object, params: dict[str, object] | None = None) -> object:
        self.calls.append((str(statement), params))
        return type(
            "Result",
            (),
            {"rowcount": 1, "scalar": lambda self: None, "first": lambda self: None},
        )()


class _CommitTrackingTransaction:
    def __init__(self) -> None:
        self.connection = _ParamRecordingConnection()
        self.committed = False
        self.rolled_back = False

    def __enter__(self) -> _ParamRecordingConnection:
        return self.connection

    def __exit__(self, exc_type: type[BaseException] | None, *_: object) -> None:
        if exc_type is None:
            self.committed = True
        else:
            self.rolled_back = True


class _CommitTrackingEngine:
    def __init__(self, dsn: str = "postgresql+psycopg://dq:dq@localhost:5433/warehouse") -> None:
        self.transaction = _CommitTrackingTransaction()
        self.url = make_url(dsn)
        self._opened = False

    def begin(self) -> _CommitTrackingTransaction:
        # A later read-only recovery opens its own transaction. The apply
        # transaction stays the one tests inspect.
        if self._opened:
            return _CommitTrackingTransaction()
        self._opened = True
        return self.transaction


class _JsonlFaultAfterCommit:
    """Raises at the real JSONL append seam, but only once the warehouse txn has committed."""

    def __init__(
        self,
        transaction: _CommitTrackingTransaction,
        fault_type: type[Exception] = OSError,
    ) -> None:
        self._transaction = transaction
        self._fault_type = fault_type
        self.events: list[object] = []
        self.append_after_commit = False

    def append(self, event: object) -> None:
        self.append_after_commit = self._transaction.committed
        self.events.append(event)
        raise self._fault_type("jsonl export fault")


class _LockBoomResolver:
    def __init__(self, **_: object) -> None:
        pass

    def recheck(self, _: object, item: object) -> TargetSet:
        del item
        raise RuntimeError("lock failed before mutation")


def _approved_quarantine_plan(
    now: datetime,
) -> tuple[RemediationPlan, EvalReport, ApplyAdmission, QualitySuiteReport]:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped = report.model_copy(update={"checks": [failed]})
    scoped = scoped.model_copy(update={"fingerprint": report_payload_fingerprint(scoped)})
    plan = compile_remediation_plan(
        scoped,
        Proposal(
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
        ),
        target_sets=_TargetSets(),
    )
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
        report=scoped,
        now=now,
        audit_repository=InMemoryAuditRepository([shown, event]),
    )
    return plan, evaluation, admission, scoped


def test_dry_run_retains_applied_steps_on_the_result(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    scoped_report = scoped_report.model_copy(
        update={"fingerprint": report_payload_fingerprint(scoped_report)}
    )
    candidate = Proposal(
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
    plan = compile_remediation_plan(scoped_report, candidate, target_sets=_TargetSets())
    evaluation = evaluate_plan(plan)
    if evaluation.audit_event_id is None:
        evaluation = evaluation.model_copy(update={"audit_event_id": "eval-event-1"})
    monkeypatch.setenv("TRACES_DIR", str(tmp_path))

    result = dry_run_plan(
        plan,
        evaluation,
        report=scoped_report,
        engine=_RecordingEngine(),  # type: ignore[arg-type]
        run_id="unit-dry-run",
        resolver=_MatchingTargetResolver(),
    )

    assert len(result.steps) == 1
    assert result.steps[0].estimated_rows == 5


@pytest.mark.parametrize(
    ("check_id", "action_id", "mutates"),
    [
        ("fact_orders.total_amount.completeness", "quarantine_nulls", True),
        ("fact_orders.status.validity", "quarantine_invalids", True),
        ("fact_orders.order_nk.uniqueness", "dedupe_keep_min_pk", True),
        ("fact_order_items.product_sk.referential_integrity", "quarantine_orphans", True),
        ("dim_customer.schema_drift", "schema_drift_ticket", False),
    ],
)
def test_apply_uses_each_governed_action_mutation_capability(
    monkeypatch: pytest.MonkeyPatch,
    check_id: str,
    action_id: str,
    mutates: bool,
) -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    report = seeded_failure_report()
    failed = report.get(check_id)
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    scoped_report = scoped_report.model_copy(
        update={"fingerprint": report_payload_fingerprint(scoped_report)}
    )
    plan = compile_remediation_plan(
        scoped_report,
        Proposal(
            summary="Apply one governed action.",
            root_cause_hypothesis="A declared check failed.",
            candidate_actions=[
                CandidateAction(
                    action_id=action_id,
                    evidence=[
                        QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
                    ],
                    rationale="Request the reviewed action declared by this check.",
                )
            ],
            confidence=0.9,
        ),
        target_sets=_TargetSets(),
    )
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
        report=scoped_report,
        now=now,
        audit_repository=InMemoryAuditRepository([shown, event]),
    )
    engine = _MutationRecordingEngine()

    result = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=scoped_report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        resolver=_MatchingTargetResolver(),
        audit_sink=_NoopAuditSink(),
    )

    executed_mutations = [
        statement
        for statement in engine.transaction.connection.statements
        if statement.lstrip().startswith(("INSERT", "UPDATE"))
    ]
    assert len(executed_mutations) == int(mutates)
    assert result.steps[0].rowcount == (1 if mutates else 0)


def test_jsonl_fault_after_commit_keeps_terminal_apply_success(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    sink = _JsonlFaultAfterCommit(engine.transaction)
    lineage: list[object] = []

    with caplog.at_level(logging.WARNING, logger="airflow_dq_agent.apply.executor"):
        result = apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: now,
            run_id="unit-jsonl-fault",
            audit_sink=sink,
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    statements = [sql for sql, _ in engine.transaction.connection.calls]
    apply_records = [params for _, params in engine.transaction.connection.calls if params]
    recorded_kinds = [str(params["kind"]) for params in apply_records if "kind" in params]
    bodies = [json.loads(str(params["body"])) for params in apply_records if "body" in params]
    sink_kinds = [getattr(event, "kind", None) for event in sink.events]
    messages = caplog.text + json.dumps(bodies) + json.dumps(sink_kinds)

    assert engine.transaction.committed
    assert not engine.transaction.rolled_back
    assert sink.append_after_commit
    assert any("record_apply_result" in sql for sql in statements)
    assert any(sql.lstrip().startswith(("INSERT", "UPDATE")) for sql in statements)
    assert result.dry_run is False
    assert result.fingerprint
    assert result.audit_event_id
    assert recorded_kinds == ["apply_succeeded"]
    assert sink_kinds == ["apply_succeeded"]
    assert lineage == []
    assert "apply_failed" not in recorded_kinds
    assert "apply_failed" not in sink_kinds
    assert "export" in caplog.text.lower()
    assert "OSError" in caplog.text
    assert "jsonl export fault" not in caplog.text
    assert "sample_failures" not in messages
    assert "root_cause_hypothesis" not in messages


@pytest.mark.parametrize("fault_type", [OSError, ValueError])
def test_a_failing_supplementary_export_after_commit_keeps_apply_success(
    caplog: pytest.LogCaptureFixture,
    fault_type: type[Exception],
) -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    lineage: list[object] = []
    sink = _JsonlFaultAfterCommit(engine.transaction, fault_type)

    with caplog.at_level(logging.WARNING, logger="airflow_dq_agent.apply.executor"):
        result = apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: now,
            run_id="unit-jsonl-export-fault",
            audit_sink=sink,
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert result.dry_run is False
    assert result.fingerprint
    assert engine.transaction.committed
    assert sink.append_after_commit
    assert lineage == []
    assert fault_type.__name__ in caplog.text
    assert "jsonl export fault" not in caplog.text
    assert "sample_failures" not in caplog.text


def _trace_kinds(directory: Path) -> list[str]:
    path = directory / TRACE_FILENAME
    lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    return [str(json.loads(line)["kind"]) for line in lines]


def test_a_committed_apply_exports_to_the_default_jsonl_sink(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.setenv("TRACES_DIR", str(tmp_path))
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)

    apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=_CommitTrackingEngine(),  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-default-sink",
        resolver=_MatchingTargetResolver(),
    )

    assert _trace_kinds(tmp_path) == ["apply_succeeded"]


def test_a_refused_apply_records_apply_failed_through_the_default_audit_trail(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.setenv("TRACES_DIR", str(tmp_path))
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)

    with pytest.raises(RuntimeError, match="lock failed before mutation"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=_CommitTrackingEngine(),  # type: ignore[arg-type]
            clock=lambda: now,
            run_id="unit-default-trail",
            audit_sink=_NoopAuditSink(),
            resolver=_LockBoomResolver(),
        )

    assert _trace_kinds(tmp_path) == ["apply_failed"]


class _RecoveryConnection:
    def __init__(self, engine) -> None:
        self._engine = engine
        self.statements: list[str] = []
        self.calls: list[tuple[str, dict[str, object] | None]] = []

    def execute(self, statement: object, params: dict[str, object] | None = None) -> object:
        sql = str(statement)
        self.statements.append(sql)
        self.calls.append((sql, params))
        admission_id = str(params["admission_id"]) if params and "admission_id" in params else None
        if admission_id is not None and "admission_consumed" in sql:
            consumed = admission_id in self._engine.consumed

            class _ConsumedResult:
                def scalar(self) -> bool:
                    return consumed

                def first(self) -> tuple[bool] | None:
                    return (consumed,)

            return _ConsumedResult()
        if admission_id is not None and "record_apply_result" in sql:
            if admission_id in self._engine.fail_record_for:
                raise IntegrityError(sql, params, Exception("duplicate key value"))
            if admission_id in self._engine.fail_record_serialization_for:
                raise _serialization_failure()
            body = json.loads(str(params["body"])) if params and "body" in params else {}
            self._engine.committed[admission_id] = {
                "run_id": params["run_id"] if params else "",
                "plan_id": params["plan_id"] if params else "",
                "target_count": params["target_count"] if params else None,
                "rowcount": params["rowcount"] if params else None,
                "event_body": body,
            }
            self._engine.consumed.add(admission_id)
            return type(
                "Result",
                (),
                {"rowcount": 1, "scalar": lambda self: None, "first": lambda self: None},
            )()
        if admission_id is not None and "committed_apply_result" in sql:
            if self._engine.lookup_error is not None:
                raise self._engine.lookup_error
            row = self._engine.committed.get(admission_id)

            class _CommittedResult:
                def first(self) -> tuple[object, ...] | None:
                    if row is None:
                        return None
                    return (
                        row["run_id"],
                        row["plan_id"],
                        row["target_count"],
                        row["rowcount"],
                        row["event_body"],
                    )

            return _CommittedResult()
        if self._engine.mutation_error is not None and sql.lstrip().upper().startswith(
            ("INSERT", "UPDATE", "DELETE")
        ):
            raise self._engine.mutation_error
        return type(
            "Result",
            (),
            {"rowcount": 1, "scalar": lambda self: None, "first": lambda self: None},
        )()


class _RecoveryTransaction:
    def __init__(self, engine) -> None:
        self.connection = _RecoveryConnection(engine)

    def __enter__(self) -> _RecoveryConnection:
        return self.connection

    def __exit__(self, *_: object) -> None:
        return None


class _RecoveryEngine:
    def __init__(self) -> None:
        self.url = make_url("postgresql+psycopg://dq:dq@localhost:5433/warehouse")
        self.consumed: set[str] = set()
        self.committed: dict[str, dict[str, object]] = {}
        self.fail_record_for: set[str] = set()
        self.fail_record_serialization_for: set[str] = set()
        self.lookup_error: Exception | None = None
        self.mutation_error: Exception | None = None
        self.transactions: list[_RecoveryTransaction] = []

    def begin(self) -> _RecoveryTransaction:
        transaction = _RecoveryTransaction(self)
        self.transactions.append(transaction)
        return transaction

    def all_sqls(self) -> list[str]:
        return [
            sql for transaction in self.transactions for sql in transaction.connection.statements
        ]

    def mutation_sqls(self) -> list[str]:
        return [sql for sql in self.all_sqls() if sql.lstrip().startswith("INSERT INTO")]


def test_retry_of_committed_admission_returns_the_original_result() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    first = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-recovery-first",
        audit_sink=_ListSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )
    inserts_after_first = len(engine.mutation_sqls())
    record_calls_after_first = engine.all_sqls().count("record_apply_result")

    second = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-recovery-second",
        audit_sink=_ListSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )

    assert first.admission_id == admission.admission_id
    assert second.apply_result_id == first.apply_result_id
    assert second.fingerprint == first.fingerprint
    assert second.audit_event_id == first.audit_event_id
    assert second.run_id == first.run_id
    assert second.dry_run is False
    assert second.plan_id == first.plan_id
    assert second.admission_id == first.admission_id
    assert [(step.rendered.action_id, step.rowcount) for step in second.steps] == [
        (step.rendered.action_id, step.rowcount) for step in first.steps
    ]
    assert len(engine.mutation_sqls()) == inserts_after_first
    assert engine.all_sqls().count("record_apply_result") == record_calls_after_first
    kinds = [getattr(event, "kind", None) for event in sink + lineage]  # type: ignore[operator]
    assert "apply_failed" not in kinds


def test_unknown_committed_result_fails_closed_without_apply_failed() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    engine.consumed.add(admission.admission_id)
    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    with pytest.raises(PermissionError, match="could not be recovered"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: now,
            run_id="unit-unknown-commit",
            audit_sink=_ListSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert engine.mutation_sqls() == []
    kinds = [getattr(event, "kind", None) for event in sink + lineage]  # type: ignore[operator]
    assert "apply_failed" not in kinds


@pytest.mark.parametrize("expired_retry", [False, True])
def test_recovery_refuses_a_tampered_committed_binding(expired_retry: bool) -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    first = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-tamper-first",
        audit_sink=_ListSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )
    committed = engine.committed[admission.admission_id]
    body = committed["event_body"]
    assert isinstance(body, dict)
    body["plan_fingerprint"] = "forged-fingerprint"
    inserts_after_first = len(engine.mutation_sqls())
    retry_time = admission.expires_at + timedelta(seconds=1) if expired_retry else now

    with pytest.raises(PermissionError, match="does not bind the supplied payloads") as raised:
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: retry_time,
            run_id="unit-tamper-second",
            audit_sink=_ListSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert not isinstance(raised.value, AdmissionExpiredError)
    assert len(engine.mutation_sqls()) == inserts_after_first
    assert first.audit_event_id
    kinds = [getattr(event, "kind", None) for event in sink + lineage]  # type: ignore[operator]
    assert "apply_failed" not in kinds
    if expired_retry:
        retry_statements = engine.transactions[-1].connection.statements
        assert retry_statements[0] == "SET TRANSACTION READ ONLY"
        assert not any("SERIALIZABLE" in sql for sql in retry_statements)


def test_integrity_error_loser_recovers_the_committed_result() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    winner = _RecoveryEngine()

    first = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=winner,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-race-winner",
        resolver=_MatchingTargetResolver(),
        audit_sink=_NoopAuditSink(),
    )

    loser = _RecoveryEngine()
    loser.committed.update(winner.committed)
    loser.fail_record_for.add(admission.admission_id)
    lineage: list[object] = []

    second = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=loser,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-race-loser",
        audit_sink=_NoopAuditSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )

    assert second.apply_result_id == first.apply_result_id
    assert second.audit_event_id == first.audit_event_id
    assert second.run_id == first.run_id
    kinds = [getattr(event, "kind", None) for event in lineage]
    assert "apply_failed" not in kinds


def _serialization_failure() -> OperationalError:
    orig = type("SerializationFailure", (Exception,), {"sqlstate": "40001"})(
        "could not serialize access"
    )
    return OperationalError(
        "SELECT dq.record_apply_result(:event_id, :kind, CAST(:body AS jsonb), ...)",
        {},
        orig,
    )


def test_serialization_failure_loser_recovers_when_a_result_exists() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    winner = _RecoveryEngine()

    first = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=winner,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-serialization-winner",
        resolver=_MatchingTargetResolver(),
        audit_sink=_NoopAuditSink(),
    )

    loser = _RecoveryEngine()
    loser.committed.update(winner.committed)
    loser.fail_record_serialization_for.add(admission.admission_id)
    lineage: list[object] = []

    second = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=loser,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-serialization-loser",
        audit_sink=_NoopAuditSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )

    assert second.apply_result_id == first.apply_result_id
    assert second.audit_event_id == first.audit_event_id
    assert second.run_id == first.run_id
    kinds = [getattr(event, "kind", None) for event in lineage]
    assert "apply_failed" not in kinds


def test_serialization_failure_without_committed_result_reports_unknown() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    engine.fail_record_serialization_for.add(admission.admission_id)
    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    with pytest.raises(PermissionError, match="could not be recovered"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: now,
            run_id="unit-serialization-unknown",
            audit_sink=_ListSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert engine.committed == {}
    kinds = [getattr(event, "kind", None) for event in sink + lineage]  # type: ignore[operator]
    assert "apply_failed" not in kinds


def test_expired_admission_with_committed_result_returns_it_read_only() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    first = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-expiry-first",
        audit_sink=_ListSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )
    inserts_after_first = len(engine.mutation_sqls())
    expired = now + timedelta(hours=25)

    second = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: expired,
        run_id="unit-expiry-second",
        audit_sink=_ListSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )

    assert second.apply_result_id == first.apply_result_id
    assert second.audit_event_id == first.audit_event_id
    assert second.run_id == first.run_id
    assert len(engine.mutation_sqls()) == inserts_after_first
    kinds = [getattr(event, "kind", None) for event in sink + lineage]  # type: ignore[operator]
    assert "apply_failed" not in kinds


def test_expiry_after_target_resolution_refuses_without_writing() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    assert now < admission.expires_at
    engine = _CommitTrackingEngine()
    expired_at = admission.expires_at + timedelta(seconds=1)
    resolved = {"done": False}
    readings: list[tuple[bool, datetime]] = []

    def clock() -> datetime:
        reading = expired_at if resolved["done"] else now
        readings.append((resolved["done"], reading))
        return reading

    class _ExpireAfterResolve:
        def __init__(self, **_: object) -> None:
            pass

        def recheck(self, _: object, item: object) -> TargetSet:
            target = item.target_set  # type: ignore[union-attr]
            resolved["done"] = True
            return target

    lineage: list[object] = []

    try:
        outcome: object = apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=clock,
            run_id="unit-expiry-during-resolve",
            audit_sink=_NoopAuditSink(),
            resolver=_ExpireAfterResolve(),
            audit_trail=_RecordingTrail(lineage),
        )
    except PermissionError as exc:
        outcome = exc

    assert isinstance(outcome, PermissionError), outcome
    assert "apply admission has expired" in str(outcome)
    assert resolved["done"] is True
    assert readings
    assert all(reading < admission.expires_at for after, reading in readings if not after)
    assert any(reading > admission.expires_at for after, reading in readings if after)
    assert engine.transaction.rolled_back
    assert engine.transaction.committed is False
    statements = [sql for sql, _params in engine.transaction.connection.calls]
    assert [sql for sql in statements if "record_apply_result" in sql] == []
    assert [
        sql for sql in statements if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
    ] == []
    kinds = [getattr(event, "kind", None) for event in lineage]
    assert "apply_succeeded" not in kinds


def test_expiry_while_the_deadline_is_armed_stops_before_the_next_statement() -> None:
    """Time spent setting the timeouts counts, so the clock is read again once they are set."""
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    expired_at = admission.expires_at + timedelta(seconds=1)

    def clock() -> datetime:
        # Inside the lifetime until SET LOCAL lock_timeout has run, past it from then on.
        timeouts_set = any(
            "lock_timeout" in sql for sql, _params in engine.transaction.connection.calls
        )
        return expired_at if timeouts_set else now

    lineage: list[object] = []

    with pytest.raises(AdmissionExpiredError, match="apply admission has expired"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=clock,
            run_id="unit-expiry-while-arming",
            audit_sink=_NoopAuditSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    statements = [sql for sql, _params in engine.transaction.connection.calls]
    assert "lock_timeout" in statements[-1]
    assert [sql for sql in statements if "admission_consumed" in sql] == []
    assert [sql for sql in statements if "record_apply_result" in sql] == []
    assert [
        sql for sql in statements if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
    ] == []
    assert engine.transaction.rolled_back
    assert engine.transaction.committed is False
    assert "apply_succeeded" not in [getattr(event, "kind", None) for event in lineage]


def test_an_expired_admission_without_a_committed_result_is_refused_with_the_typed_error() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()

    with pytest.raises(AdmissionExpiredError, match="apply admission has expired"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: admission.expires_at + timedelta(seconds=1),
            run_id="unit-expired-at-entry",
            audit_sink=_NoopAuditSink(),
        )

    statements = [sql for sql, _params in engine.transaction.connection.calls]
    assert [
        sql for sql in statements if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
    ] == []
    assert [sql for sql in statements if "admission_consumed" in sql] == []


def test_a_refusal_that_only_mentions_expiry_is_not_an_expired_admission() -> None:
    """Expiry recovery follows the error type; the same words in another refusal do not count."""
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    lineage: list[object] = []

    class _LookalikeResolver:
        def __init__(self, **_: object) -> None:
            pass

        def recheck(self, _: object, item: object) -> TargetSet:
            raise PermissionError("Refusing apply: apply admission has expired")

    with pytest.raises(PermissionError, match="apply admission has expired") as raised:
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: now,
            run_id="unit-lookalike-expiry",
            audit_sink=_NoopAuditSink(),
            resolver=_LookalikeResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert not isinstance(raised.value, AdmissionExpiredError)
    assert [getattr(event, "kind", None) for event in lineage] == ["apply_failed"]


def test_committed_admission_expired_during_resolution_returns_original_result() -> None:
    """A retry that is still valid at entry, then expires inside the transaction, stays read-only."""
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    expired_at = admission.expires_at + timedelta(seconds=1)
    readings = {"n": 0}

    def clock() -> datetime:
        readings["n"] += 1
        # The entry sample is still inside the lifetime. The next sample is the
        # in-transaction check, which runs before consumed-admission recovery.
        return now if readings["n"] == 1 else expired_at

    lineage: list[object] = []

    first = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-expiry-committed-first",
        audit_sink=_NoopAuditSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )
    inserts_after_first = len(engine.mutation_sqls())
    readings["n"] = 0

    second = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=clock,
        run_id="unit-expiry-committed-second",
        audit_sink=_NoopAuditSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail(lineage),
    )

    assert second.apply_result_id == first.apply_result_id
    assert second.audit_event_id == first.audit_event_id
    assert second.run_id == first.run_id
    assert [(step.rendered.action_id, step.rowcount) for step in second.steps] == [
        (step.rendered.action_id, step.rowcount) for step in first.steps
    ]
    assert len(engine.mutation_sqls()) == inserts_after_first
    kinds = [getattr(event, "kind", None) for event in lineage]
    assert "apply_failed" not in kinds


def test_pre_commit_apply_failure_still_emits_apply_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    lineage: list[object] = []
    factory_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    def _spy(*args: object, **kwargs: object) -> object:
        factory_calls.append((args, kwargs))
        return apply_result_event(*args, **kwargs)

    monkeypatch.setattr("airflow_dq_agent.apply.executor.apply_result_event", _spy)

    with pytest.raises(RuntimeError, match="lock failed before mutation"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: now,
            audit_sink=_NoopAuditSink(),
            resolver=_LockBoomResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    apply_records = [
        params
        for sql, params in engine.transaction.connection.calls
        if params and "record_apply_result" in sql
    ]
    lineage_kinds = [getattr(event, "kind", None) for event in lineage]
    assert engine.transaction.rolled_back
    assert not engine.transaction.committed
    assert apply_records == []
    assert lineage_kinds == ["apply_failed"]
    assert len(factory_calls) == 1
    _, kwargs = factory_calls[0]
    assert kwargs["dry_run"] is False
    assert kwargs["failed"] is True
    failure = lineage[0]
    body = json.dumps(failure.model_dump(mode="json"))  # type: ignore[attr-defined]
    assert "sample_failures" not in body
    assert getattr(failure, "reasons", []) == [
        "controlled apply failed before a result could be admitted"
    ]
    assert failure.fingerprint == canonical_fingerprint(  # type: ignore[attr-defined]
        failure.model_dump(mode="json", exclude={"fingerprint"})  # type: ignore[attr-defined]
    )


def test_apply_uses_a_serializable_snapshot_before_target_locking() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    statements_before_recheck: list[str] = []

    class _SnapshotCheckingResolver:
        def recheck(self, _: object, item: object) -> TargetSet:
            statements_before_recheck.extend(
                sql for sql, _params in engine.transaction.connection.calls
            )
            return item.target_set  # type: ignore[union-attr]

    apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-serializable-apply",
        audit_sink=_NoopAuditSink(),
        resolver=_SnapshotCheckingResolver(),
        audit_trail=_RecordingTrail([]),
    )

    all_statements = [sql for sql, _params in engine.transaction.connection.calls]
    assert statements_before_recheck[0] == "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
    assert all_statements.count("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE") == 1


def test_dry_run_uses_the_same_serializable_snapshot_and_read_only_authority() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, _admission, report = _approved_quarantine_plan(now)
    engine = _RecordingEngine()

    dry_run_plan(
        plan,
        evaluation.model_copy(update={"audit_event_id": "evaluation-event-1"}),
        report=report,
        engine=engine,  # type: ignore[arg-type]
        run_id="unit-serializable-dry-run",
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail([]),
    )

    assert engine.transaction.connection.statements == [
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET TRANSACTION READ ONLY",
    ]


def test_renderer_uses_compound_key_and_ignores_claimed_row_count() -> None:
    rendered = get_governed_action("dedupe_keep_min_pk").render(
        table="fact_orders",
        params={"business_key": ["customer_sk", "order_ts"], "pk_column": "order_id"},
        run_id="test-run",
    )
    assert 'GROUP BY s."customer_sk", s."order_ts"' in rendered.sql


def test_quarantine_renderer_binds_json_primary_key_as_text() -> None:
    rendered = get_governed_action("quarantine_nulls").render(
        table="fact_orders",
        params={"column": "total_amount", "pk_column": "order_id"},
        run_id="test-run",
    )

    assert 'jsonb_build_object(CAST(:pk_key AS text), t."order_id")' in rendered.sql


def test_rendering_rejects_composite_primary_key_contracts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    composite_contract = TABLE_CONTRACTS["fact_orders"].model_copy(
        update={"primary_key": ["order_id", "customer_sk"]}
    )
    monkeypatch.setattr(action_definitions, "get_table_contract", lambda _: composite_contract)

    with pytest.raises(ValueError, match="composite primary key"):
        get_governed_action("quarantine_nulls").render(
            table="fact_orders",
            params={"column": "total_amount", "pk_column": "order_id"},
            run_id="test-run",
        )


def test_governed_action_rejects_unknown_column() -> None:
    with pytest.raises(ValueError, match="not_a_column"):
        get_governed_action("null_fill").render(
            table="fact_orders",
            params={"column": "not_a_column", "fill_value": 0.0},
            run_id="test-run",
        )


def test_null_fill_requires_contract_compatible_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        TABLE_CONTRACTS,
        "fact_orders",
        TABLE_CONTRACTS["fact_orders"].model_copy(update={"allow_null_fill": True}),
    )
    with pytest.raises(ValueError, match="float64"):
        get_governed_action("null_fill").render(
            table="fact_orders",
            params={"column": "total_amount", "fill_value": "not-a-float"},
            run_id="test-run",
        )


def test_dry_run_refuses_missing_evaluation_audit_event_id_before_connecting() -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    scoped_report = scoped_report.model_copy(
        update={"fingerprint": report_payload_fingerprint(scoped_report)}
    )
    candidate = Proposal(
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
    plan = compile_remediation_plan(scoped_report, candidate, target_sets=_TargetSets())
    evaluation = evaluate_plan(plan)

    class _BeginTrackingEngine:
        def __init__(self) -> None:
            self.url = make_url("postgresql+psycopg://dq:dq@localhost:5433/warehouse")
            self.begin_calls = 0

        def begin(self) -> None:
            self.begin_calls += 1
            raise AssertionError("engine.begin() must not be called")

    tracker = _BeginTrackingEngine()
    for bad_audit_id in (None, "", "   "):
        missing = evaluation.model_copy(update={"audit_event_id": bad_audit_id})
        with pytest.raises(ValueError, match="persisted predecessor audit event id"):
            dry_run_plan(
                plan,
                missing,
                report=scoped_report,
                engine=tracker,  # type: ignore[arg-type]
                run_id="unit-dry-run-missing-audit-id",
            )
    assert tracker.begin_calls == 0


def test_dry_run_target_drift_raises_permission_error_and_emits_apply_failed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    report = seeded_failure_report()
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None
    scoped_report = report.model_copy(update={"checks": [failed]})
    scoped_report = scoped_report.model_copy(
        update={"fingerprint": report_payload_fingerprint(scoped_report)}
    )
    candidate = Proposal(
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
    plan = compile_remediation_plan(scoped_report, candidate, target_sets=_TargetSets())
    evaluation = evaluate_plan(plan).model_copy(update={"audit_event_id": "eval-event-1"})

    class _DriftedTargetResolver:
        def __init__(self, **_: object) -> None:
            pass

        def recheck(self, _: object, __: object) -> TargetSet:
            return TargetSet(count=99, fingerprint="targets:drifted")

    monkeypatch.setenv("TRACES_DIR", str(tmp_path))

    with pytest.raises(PermissionError, match="controlled target set changed"):
        dry_run_plan(
            plan,
            evaluation,
            report=scoped_report,
            engine=_RecordingEngine(),  # type: ignore[arg-type]
            run_id="unit-dry-run-drift",
            resolver=_DriftedTargetResolver(),
        )

    events = [
        json.loads(line)
        for line in (tmp_path / "agent-traces.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert len(events) == 1
    assert events[0]["kind"] == "apply_failed"
    assert events[0]["predecessor_ids"] == ["eval-event-1"]


@pytest.mark.parametrize("entry_point", ["dry_run_plan", "apply_plan"])
def test_target_set_limit_exceeded_becomes_a_drift_permission_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, entry_point: str
) -> None:
    from airflow_dq_agent.planning.targets import TargetSetLimitExceededError

    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    lineage: list[object] = []

    class _ExceededTargetResolver:
        def __init__(self, **_: object) -> None:
            pass

        def recheck(self, _: object, __: object) -> TargetSet:
            raise TargetSetLimitExceededError("target set for fact_orders exceeded safety cap")

    monkeypatch.setenv("TRACES_DIR", str(tmp_path))

    with pytest.raises(
        PermissionError,
        match="Refusing apply: controlled target set changed after plan compilation",
    ):
        if entry_point == "dry_run_plan":
            dry_run_plan(
                plan,
                evaluation.model_copy(update={"audit_event_id": "evaluation-event-1"}),
                report=report,
                engine=engine,  # type: ignore[arg-type]
                run_id="unit-limit-exceeded-dry",
                resolver=_ExceededTargetResolver(),
                audit_trail=_RecordingTrail(lineage),
            )
        else:
            apply_plan(
                plan,
                evaluation,
                apply_admission=admission,
                report=report,
                engine=engine,  # type: ignore[arg-type]
                clock=lambda: now,
                run_id="unit-limit-exceeded-apply",
                audit_sink=_NoopAuditSink(),
                resolver=_ExceededTargetResolver(),
                audit_trail=_RecordingTrail(lineage),
            )

    assert engine.transaction.rolled_back
    assert not engine.transaction.committed
    assert not any(
        sql.lstrip().startswith(("INSERT", "UPDATE"))
        for sql, _ in engine.transaction.connection.calls
    )
    assert [getattr(event, "kind", None) for event in lineage] == ["apply_failed"]


def test_dry_run_and_apply_are_two_entry_points_with_no_dry_run_switch() -> None:
    apply_parameters = inspect.signature(apply_plan).parameters
    dry_run_parameters = inspect.signature(dry_run_plan).parameters

    assert "dry_run" not in apply_parameters
    assert "dry_run" not in dry_run_parameters
    assert "admission" not in apply_parameters
    assert "now" not in apply_parameters
    assert apply_parameters["apply_admission"].kind is inspect.Parameter.KEYWORD_ONLY
    assert apply_parameters["apply_admission"].default is inspect.Parameter.empty
    # Nothing that only a mutation needs can be passed to a dry run.
    assert {"apply_admission", "admission", "now", "clock", "audit_sink"}.isdisjoint(
        dry_run_parameters
    )


def test_apply_plan_rejects_legacy_pr3_admission_and_now_call_shapes_before_connecting() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)

    class _BeginTrackingEngine:
        def __init__(self) -> None:
            self.url = make_url("postgresql+psycopg://dq:dq@localhost:5433/warehouse")
            self.begin_calls = 0

        def begin(self) -> None:
            self.begin_calls += 1
            raise AssertionError("engine.begin() must not be called")

    tracker = _BeginTrackingEngine()

    with pytest.raises(TypeError, match="positional"):
        apply_plan(  # type: ignore[call-arg,misc]
            plan,
            evaluation,
            admission,
            report=report,
            engine=tracker,  # type: ignore[arg-type]
            clock=lambda: now,
        )
    with pytest.raises(TypeError, match="admission"):
        apply_plan(  # type: ignore[call-arg]
            plan,
            evaluation,
            admission=admission,
            report=report,
            engine=tracker,  # type: ignore[arg-type]
            clock=lambda: now,
        )
    with pytest.raises(TypeError, match="apply_admission"):
        apply_plan(  # type: ignore[call-arg]
            plan,
            evaluation,
            report=report,
            engine=tracker,  # type: ignore[arg-type]
            clock=lambda: now,
        )
    with pytest.raises(TypeError, match="now"):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=tracker,  # type: ignore[arg-type]
            now=now,  # type: ignore[call-arg]
        )

    assert tracker.begin_calls == 0


def test_a_failing_dry_run_append_is_not_reported_as_a_second_failure() -> None:
    """The dry run event is appended after the read only transaction committed.

    Its own failure must surface as it is. Reporting it as an `apply_failed` event would be a
    second append to the trail that just refused the first.
    """
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, _admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    trail = _JsonlFaultAfterCommit(engine.transaction)

    with pytest.raises(OSError, match="jsonl export fault"):
        dry_run_plan(
            plan,
            evaluation.model_copy(update={"audit_event_id": "evaluation-event-1"}),
            report=report,
            engine=engine,  # type: ignore[arg-type]
            run_id="unit-dry-run-append-fault",
            resolver=_MatchingTargetResolver(),
            audit_trail=trail,
        )

    assert engine.transaction.committed
    assert trail.append_after_commit
    assert [getattr(event, "kind", None) for event in trail.events] == ["dry_run"]


def test_dry_run_refuses_more_than_one_warehouse_source_before_connecting() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, _admission, report = _approved_quarantine_plan(now)
    dsn = "postgresql+psycopg://dq:dq@localhost:5433/warehouse"

    with pytest.raises(ValueError, match="dry_run_plan accepts one of binding, engine, or dsn"):
        dry_run_plan(
            plan,
            evaluation.model_copy(update={"audit_event_id": "evaluation-event-1"}),
            report=report,
            engine=_RecordingEngine(dsn),  # type: ignore[arg-type]
            dsn=dsn,
        )


def test_entry_expiry_swallows_a_failing_recovery_lookup_and_refuses(
    caplog: pytest.LogCaptureFixture,
) -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    engine.lookup_error = RuntimeError("recovery lookup unavailable")
    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    with (
        caplog.at_level(logging.WARNING, logger="airflow_dq_agent"),
        pytest.raises(AdmissionExpiredError, match="apply admission has expired"),
    ):
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: admission.expires_at + timedelta(seconds=1),
            run_id="unit-entry-expiry-lookup-error",
            audit_sink=_ListSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert "expired-admission recovery lookup failed" in caplog.text
    assert any("committed_apply_result" in sql for sql in engine.all_sqls())
    assert engine.mutation_sqls() == []
    assert not any("record_apply_result" in sql for sql in engine.all_sqls())
    assert lineage == []
    assert sink == []


@pytest.mark.parametrize("trigger", ["precheck", "record_integrity_error"])
def test_consumed_recovery_propagates_a_failing_lookup_without_apply_failed(
    trigger: str,
) -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    if trigger == "precheck":
        engine.consumed.add(admission.admission_id)
    else:
        engine.fail_record_for.add(admission.admission_id)
    lookup_boom = RuntimeError("recovery lookup unavailable")
    engine.lookup_error = lookup_boom
    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    with pytest.raises(RuntimeError, match="recovery lookup unavailable") as raised:
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: now,
            run_id=f"unit-consumed-lookup-error-{trigger}",
            audit_sink=_ListSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert raised.value is lookup_boom
    if trigger == "precheck":
        assert engine.mutation_sqls() == []
    assert lineage == []
    assert sink == []


@pytest.mark.parametrize("trigger", ["serialization_failure", "in_transaction_expiry"])
def test_serialization_or_in_transaction_expiry_propagates_a_failing_lookup_without_apply_failed(
    trigger: str,
) -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    lookup_boom = RuntimeError("recovery lookup unavailable")
    engine.lookup_error = lookup_boom

    def _fixed_clock() -> datetime:
        return now

    clock: Callable[[], datetime] = _fixed_clock
    if trigger == "serialization_failure":
        engine.fail_record_serialization_for.add(admission.admission_id)
    else:
        expired_at = admission.expires_at + timedelta(seconds=1)
        reads = {"count": 0}

        def _expire_in_txn() -> datetime:
            reads["count"] += 1
            return now if reads["count"] == 1 else expired_at

        clock = _expire_in_txn

    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    with pytest.raises(RuntimeError, match="recovery lookup unavailable") as raised:
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=clock,
            run_id=f"unit-{trigger}-lookup-error",
            audit_sink=_ListSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert raised.value is lookup_boom
    assert lineage == []
    assert sink == []


def test_in_transaction_expiry_without_committed_result_reraises_without_apply_failed() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    expired_at = admission.expires_at + timedelta(seconds=1)
    reads = {"count": 0}

    def clock() -> datetime:
        reads["count"] += 1
        return now if reads["count"] == 1 else expired_at

    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    with pytest.raises(AdmissionExpiredError, match="apply admission has expired") as raised:
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=clock,
            run_id="unit-in-txn-expiry-no-row",
            audit_sink=_ListSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert raised.value.__cause__ is None
    assert any("committed_apply_result" in sql for sql in engine.all_sqls())
    assert engine.mutation_sqls() == []
    assert lineage == []
    assert sink == []


def test_mutation_integrity_error_is_not_treated_as_consumption_and_emits_apply_failed() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    mutation_boom = IntegrityError(
        "INSERT INTO dq.quarantine_rows ...",
        {},
        Exception("check constraint failed"),
    )
    engine.mutation_error = mutation_boom
    engine.lookup_error = AssertionError("recovery lookup must not run for a mutation error")
    sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            sink.append(event)

    lineage: list[object] = []

    with pytest.raises(IntegrityError) as raised:
        apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            engine=engine,  # type: ignore[arg-type]
            clock=lambda: now,
            run_id="unit-mutation-integrity-error",
            audit_sink=_ListSink(),
            resolver=_MatchingTargetResolver(),
            audit_trail=_RecordingTrail(lineage),
        )

    assert raised.value is mutation_boom
    assert not any("committed_apply_result" in sql for sql in engine.all_sqls())
    assert not any("record_apply_result" in sql for sql in engine.all_sqls())
    assert [getattr(event, "kind", None) for event in lineage] == ["apply_failed"]
    assert sink == []


def test_recovered_apply_skips_supplementary_jsonl_export() -> None:
    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _RecoveryEngine()
    apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-recover-no-export-first",
        audit_sink=_NoopAuditSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail([]),
    )
    recovery_sink: list[object] = []

    class _ListSink:
        def append(self, event: object) -> None:
            recovery_sink.append(event)

    recovered = apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-recover-no-export-second",
        audit_sink=_ListSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail([]),
    )

    assert recovered.run_id == "unit-recover-no-export-first"
    assert recovery_sink == []


def test_record_apply_result_params_are_assembled_before_final_deadline_arm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import airflow_dq_agent.apply.executor as executor_module

    now = datetime(2026, 8, 30, tzinfo=UTC)
    plan, evaluation, admission, report = _approved_quarantine_plan(now)
    engine = _CommitTrackingEngine()
    real_fingerprint = executor_module.canonical_fingerprint
    real_dumps = executor_module.json.dumps
    fingerprint_arm_counts: list[int] = []
    json_dumps_arm_counts: list[int] = []

    def _current_arm_count() -> int:
        return sum(1 for sql, _ in engine.transaction.connection.calls if "lock_timeout" in sql)

    def _spy_fingerprint(payload: object) -> str:
        fingerprint_arm_counts.append(_current_arm_count())
        return real_fingerprint(payload)

    def _spy_dumps(*args: object, **kwargs: object) -> str:
        json_dumps_arm_counts.append(_current_arm_count())
        return real_dumps(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(executor_module, "canonical_fingerprint", _spy_fingerprint)
    monkeypatch.setattr(executor_module.json, "dumps", _spy_dumps)

    apply_plan(
        plan,
        evaluation,
        apply_admission=admission,
        report=report,
        engine=engine,  # type: ignore[arg-type]
        clock=lambda: now,
        run_id="unit-prearm-record",
        audit_sink=_NoopAuditSink(),
        resolver=_MatchingTargetResolver(),
        audit_trail=_RecordingTrail([]),
    )

    final_arm_count = _current_arm_count()
    assert final_arm_count >= 3
    assert fingerprint_arm_counts
    assert json_dumps_arm_counts
    assert max(fingerprint_arm_counts) < final_arm_count
    assert max(json_dumps_arm_counts) < final_arm_count
