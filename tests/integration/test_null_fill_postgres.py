"""Real PostgreSQL integration proof for opted-in governed null_fill (issues #10, #111)."""

from __future__ import annotations

import importlib.util
import json
import os
import re
import sys
import threading
import time
import types
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError, ProgrammingError
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.apply import ApplyResult, apply_plan
from airflow_dq_agent.apply import executor as apply_executor
from airflow_dq_agent.contracts.models import (
    ApplyAdmission,
    AuditEvent,
    CandidateAction,
    CheckResult,
    CheckStatus,
    DecisionBinding,
    Dimension,
    EvalReport,
    HumanDecision,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
    RemediationPlan,
)
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS, ColumnContract
from airflow_dq_agent.evals import evaluate_plan, evaluate_proposal
from airflow_dq_agent.hitl import audit_then_complete_approval
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.admission import AdmissionExpiredError, create_apply_admission
from airflow_dq_agent.planning.integrity import (
    admission_payload_fingerprint,
    evaluation_payload_fingerprint,
    plan_payload_fingerprint,
)
from airflow_dq_agent.planning.targets import PostgresTargetSetResolver
from airflow_dq_agent.quality.registry import CHECK_SPECS, CheckPolicy, CheckSpec, register_check
from airflow_dq_agent.traces import append_event
from airflow_dq_agent.warehouse.db import WarehouseBinding, make_engine

EXAMPLE_DAG = Path(__file__).resolve().parents[2] / "examples" / "dq_null_fill_patient_sex.py"
_HEX_IDENTIFIER = re.compile(r"\b[0-9a-fA-F]{32,}\b")
_ISO_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})")


class _AirflowSkipException(Exception):
    pass


class _AirflowFailException(Exception):
    pass


_WAITING_DIM_PATIENT_LOCK_SQL = """
SELECT count(*)
FROM pg_locks AS held
JOIN pg_class AS relation ON relation.oid = held.relation
JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
WHERE namespace.nspname = 'warehouse'
  AND relation.relname = 'dim_patient'
  AND NOT held.granted
"""

_WAITING_TX_LOCK_SQL = """
SELECT count(*)
FROM pg_locks
WHERE locktype = 'transactionid'
  AND NOT granted
"""


@pytest.fixture(scope="module")
def required_warehouse_dsn() -> Iterator[str]:
    """PostgreSQL for #10/#111. Fail, do not skip, when the proof cannot run."""
    configured = os.getenv("TEST_WAREHOUSE_DSN")
    if configured:
        yield configured
        return
    try:
        from testcontainers.postgres import PostgresContainer

        container = PostgresContainer("postgres:16")
        container.start()
    except Exception as exc:
        pytest.fail(
            "PostgreSQL is required for governed null_fill acceptance (issues #10, #111); "
            f"a skip is incomplete: {exc}"
        )
    try:
        yield container.get_connection_url().replace("postgresql+psycopg2", "postgresql+psycopg")
    finally:
        container.stop()


@pytest.fixture
def isolated_null_fill_catalog() -> Iterator[None]:
    contracts = dict(TABLE_CONTRACTS)
    checks = dict(CHECK_SPECS)
    TABLE_CONTRACTS.clear()
    CHECK_SPECS.clear()
    try:
        yield
    finally:
        TABLE_CONTRACTS.clear()
        TABLE_CONTRACTS.update(contracts)
        CHECK_SPECS.clear()
        CHECK_SPECS.update(checks)


def _provision_null_fill_env(warehouse_dsn: str) -> tuple[Any, str]:
    from airflow_dq_agent.adoption import (
        apply_governance_schema,
        provision_null_fill_apply_login,
        provision_restricted_logins,
        seed_null_fill_patient_sex,
    )

    apply_governance_schema(warehouse_dsn)
    seed_null_fill_patient_sex(warehouse_dsn)
    restricted = provision_restricted_logins(warehouse_dsn)
    null_fill_dsn = provision_null_fill_apply_login(warehouse_dsn)
    engine = make_engine(warehouse_dsn)
    try:
        with engine.begin() as conn:
            conn.execute(text("TRUNCATE dq.quarantine_rows RESTART IDENTITY"))
            conn.execute(text("TRUNCATE dq.apply_log RESTART IDENTITY"))
    finally:
        engine.dispose()
    return restricted, null_fill_dsn


def _load_null_fill_dag(
    monkeypatch: pytest.MonkeyPatch,
    *,
    warehouse_dsn: str,
    read_dsn: str,
    audit_dsn: str,
    apply_dsn: str,
) -> tuple[types.ModuleType, dict[str, Callable[..., Any]]]:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.delenv("REGISTRY_PATH", raising=False)
    monkeypatch.setenv("WAREHOUSE_DSN", warehouse_dsn)
    monkeypatch.setenv("READ_DSN", read_dsn)
    monkeypatch.setenv("AUDIT_DSN", audit_dsn)
    monkeypatch.setenv("APPLY_DSN", apply_dsn)
    monkeypatch.setenv("LLM_MODE", "stub")
    monkeypatch.setenv("APPLY_MODE", "hitl")
    monkeypatch.setenv("HITL_APPROVER_IDS", "approver-1")
    monkeypatch.setenv("TRACE_POSTGRES", "true")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)

    exceptions_module = types.ModuleType("airflow.exceptions")
    exceptions_module.AirflowSkipException = _AirflowSkipException
    exceptions_module.AirflowFailException = _AirflowFailException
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

    class _FakeApproval:
        output = "approval-xcom"

        def __init__(self, **kwargs: Any) -> None:
            del kwargs

        def __rshift__(self, other: object) -> object:
            return other

    import airflow_dq_agent.airflow_hitl as hitl

    monkeypatch.setattr(hitl, "AuditedApprovalOperator", _FakeApproval)

    spec = importlib.util.spec_from_file_location("dq_null_fill_integration", EXAMPLE_DAG)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, tasks


def _patient_snapshot(connection: Any) -> dict[int, tuple[str, int, str | None, int, date]]:
    return {
        int(row[0]): (str(row[1]), int(row[2]), row[3], int(row[4]), row[5])
        for row in connection.execute(
            text(
                "SELECT patient_sk, subject_id, site_sk, sex, birth_year, enrolled_on "
                "FROM warehouse.dim_patient ORDER BY patient_sk"
            )
        )
    }


def _site_snapshot(connection: Any) -> list[tuple[int, str, str, str]]:
    return [
        (int(row[0]), str(row[1]), str(row[2]), str(row[3]))
        for row in connection.execute(
            text(
                "SELECT site_sk, site_id, country, region FROM warehouse.dim_site ORDER BY site_sk"
            )
        )
    ]


def _privilege_denied(engine: Any, sql: str) -> None:
    with pytest.raises(ProgrammingError), engine.begin() as connection:
        connection.execute(text(sql))


def _record_decision(
    *,
    provider_event: dict[str, Any],
    report: QualitySuiteReport,
    plan: RemediationPlan,
    evaluation: EvalReport,
    evaluated_payload: dict[str, Any],
    audit_dsn: str,
) -> HumanDecision:
    def persist(event: object) -> None:
        assert isinstance(event, AuditEvent)
        append_event(event, dsn=audit_dsn, mirror_postgres=True)

    return audit_then_complete_approval(
        provider_event,
        approver_ids={"approver-1"},
        quality_run_id=report.run_id,
        predecessor=str(evaluated_payload["review_event_id"]),
        persist=persist,
        complete_provider=lambda: None,
        binding=DecisionBinding(
            plan_id=plan.plan_id,
            plan_fingerprint=plan.fingerprint,
            review_fingerprint=evaluated_payload["approval_review"]["fingerprint"],
            evaluation_id=evaluation.evaluation_id,
            evaluation_fingerprint=evaluation.fingerprint,
        ),
    )


def _prepare_and_admit_null_fill(
    monkeypatch: pytest.MonkeyPatch,
    warehouse_dsn: str,
) -> tuple[
    dict[str, Callable[..., Any]],
    dict[str, Any],
    dict[str, Any],
    dict[str, Any],
    Any,
    str,
]:
    restricted, null_fill_dsn = _provision_null_fill_env(warehouse_dsn)
    _module, tasks = _load_null_fill_dag(
        monkeypatch,
        warehouse_dsn=warehouse_dsn,
        read_dsn=restricted.read_dsn,
        audit_dsn=restricted.audit_dsn,
        apply_dsn=null_fill_dsn,
    )
    report_payload = tasks["run_suite_task"]()
    proposal_payload = tasks["propose_task"](report_payload)
    candidate_payload = tasks["audit_candidate_task"](report_payload, proposal_payload)
    evaluated_payload = tasks["prepare_plan_task"](report_payload, candidate_payload)
    report = QualitySuiteReport.model_validate(report_payload)
    plan = RemediationPlan.model_validate(evaluated_payload["plan"])
    evaluation = EvalReport.model_validate(evaluated_payload["evaluation"])
    decision = _record_decision(
        provider_event={
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "approver-1"},
            "params_input": {"approval_note": "Approve governed null_fill for dim_patient.sex."},
            "timedout": False,
        },
        report=report,
        plan=plan,
        evaluation=evaluation,
        evaluated_payload=evaluated_payload,
        audit_dsn=restricted.audit_dsn,
    )
    admission_payload = tasks["admit_apply_task"](
        report_payload, evaluated_payload, decision.model_dump(mode="json")
    )
    return tasks, report_payload, evaluated_payload, admission_payload, restricted, null_fill_dsn


def _is_bounded_wait_timeout(exc: BaseException) -> bool:
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        origin = getattr(current, "orig", None)
        sqlstate = getattr(origin, "sqlstate", None) or getattr(current, "sqlstate", None)
        if sqlstate in {"57014", "55P03"}:
            return True
        message = str(current).lower()
        if "statement timeout" in message or "lock timeout" in message:
            return True
        current = current.__cause__ or current.__context__
    return False


# --- 1. Least-privilege credential separation ---


@pytest.mark.integration
def test_null_fill_least_privilege_credential_matrix(
    required_warehouse_dsn: str,
) -> None:
    from airflow_dq_agent.adoption import APPLY_LOGIN, NULL_FILL_APPLY_LOGIN

    restricted, null_fill_dsn = _provision_null_fill_env(required_warehouse_dsn)
    owner = make_engine(required_warehouse_dsn)
    read_engine = make_engine(restricted.read_dsn)
    quarantine_apply = make_engine(restricted.apply_dsn)
    null_fill_apply = make_engine(null_fill_dsn)
    try:
        with owner.connect() as conn:
            flags = conn.execute(
                text(
                    "SELECT rolsuper, rolcreatedb, rolcreaterole "
                    "FROM pg_roles WHERE rolname = :role"
                ),
                {"role": NULL_FILL_APPLY_LOGIN},
            ).one()
            assert flags == (False, False, False)

            for other_role in ("dq_apply", "dq_read", "dq_audit", APPLY_LOGIN):
                assert (
                    conn.execute(
                        text("SELECT pg_has_role(:login, :other, 'MEMBER')"),
                        {"login": NULL_FILL_APPLY_LOGIN, "other": other_role},
                    ).scalar_one()
                    is False
                )

            assert (
                conn.execute(
                    text("SELECT has_table_privilege(:login, 'warehouse.dim_patient', 'UPDATE')"),
                    {"login": NULL_FILL_APPLY_LOGIN},
                ).scalar_one()
                is False
            )
            assert (
                conn.execute(
                    text(
                        "SELECT has_column_privilege(:login, 'warehouse.dim_patient', 'sex', 'UPDATE')"
                    ),
                    {"login": NULL_FILL_APPLY_LOGIN},
                ).scalar_one()
                is True
            )
            assert (
                conn.execute(
                    text(
                        "SELECT has_column_privilege(:login, 'warehouse.dim_patient', 'patient_sk', 'SELECT')"
                    ),
                    {"login": NULL_FILL_APPLY_LOGIN},
                ).scalar_one()
                is True
            )
            assert (
                conn.execute(
                    text(
                        "SELECT has_column_privilege(:login, 'warehouse.dim_patient', 'sex', 'SELECT')"
                    ),
                    {"login": NULL_FILL_APPLY_LOGIN},
                ).scalar_one()
                is True
            )
            assert (
                conn.execute(
                    text(
                        "SELECT has_column_privilege(:login, 'warehouse.dim_patient', 'subject_id', 'UPDATE')"
                    ),
                    {"login": NULL_FILL_APPLY_LOGIN},
                ).scalar_one()
                is False
            )
            assert (
                conn.execute(
                    text(
                        "SELECT has_column_privilege(:login, 'warehouse.dim_patient', 'subject_id', 'SELECT')"
                    ),
                    {"login": NULL_FILL_APPLY_LOGIN},
                ).scalar_one()
                is False
            )

        # Default quarantine, read, and audit logins stay unable to mutate source tables.
        audit_engine = make_engine(restricted.audit_dsn)
        try:
            _privilege_denied(
                quarantine_apply,
                "UPDATE warehouse.dim_patient SET sex = 'U' WHERE patient_sk = 501",
            )
            _privilege_denied(
                read_engine,
                "UPDATE warehouse.dim_patient SET sex = 'U' WHERE patient_sk = 501",
            )
            _privilege_denied(
                audit_engine,
                "UPDATE warehouse.dim_patient SET sex = 'U' WHERE patient_sk = 501",
            )
        finally:
            audit_engine.dispose()

        # null_fill apply login is denied other columns, other tables, INSERT/DELETE, quarantine, and audit.
        for denied_sql in (
            "UPDATE warehouse.dim_patient SET subject_id = 'HACK' WHERE patient_sk = 501",
            "UPDATE warehouse.dim_patient SET site_sk = 2 WHERE patient_sk = 501",
            "UPDATE warehouse.dim_patient SET birth_year = 1999 WHERE patient_sk = 501",
            "SELECT subject_id FROM warehouse.dim_patient LIMIT 1",
            "INSERT INTO warehouse.dim_patient (patient_sk, subject_id, site_sk, sex, birth_year, enrolled_on) "
            "VALUES (999, 'SUBJ-0999', 1, 'U', 2000, DATE '2025-01-01')",
            "DELETE FROM warehouse.dim_patient WHERE patient_sk = 501",
            "UPDATE warehouse.dim_site SET region = 'Other' WHERE site_sk = 1",
            "SELECT count(*) FROM warehouse.dim_site",
            "INSERT INTO dq.quarantine_rows (run_id, table_name, pk_json, reason, payload) "
            "VALUES ('r', 'warehouse.dim_patient', '{}', 'no', '{}')",
            "SELECT count(*) FROM dq.traces",
            "UPDATE dq.traces SET body = '{}'::jsonb",
            "DELETE FROM dq.traces",
            "INSERT INTO dq.traces (trace_id, kind, body) VALUES ('forged', 'apply_succeeded', '{}')",
            "SELECT count(*) FROM dq.apply_log",
            "INSERT INTO dq.apply_log (run_id, action_id, table_name) VALUES ('r', 'null_fill', 'dim_patient')",
            "UPDATE dq.apply_log SET rowcount = 0",
            "DELETE FROM dq.apply_log",
        ):
            _privilege_denied(null_fill_apply, denied_sql)

        # Re-running provision_null_fill_apply_login rotates password and strips broadened grants.
        from airflow_dq_agent.adoption import NULL_FILL_ROLE, provision_null_fill_apply_login

        with owner.begin() as conn:
            conn.execute(text(f"ALTER ROLE {NULL_FILL_ROLE} WITH CREATEDB"))
            conn.execute(text(f"GRANT CREATE ON SCHEMA warehouse TO {NULL_FILL_ROLE}"))
            conn.execute(
                text(f"GRANT UPDATE (subject_id) ON warehouse.dim_patient TO {NULL_FILL_ROLE}")
            )
        rotated_dsn = provision_null_fill_apply_login(required_warehouse_dsn)
        old_engine = make_engine(null_fill_dsn)
        rotated_engine = make_engine(rotated_dsn)
        try:
            with pytest.raises(OperationalError), old_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            with owner.connect() as conn:
                assert (
                    conn.execute(
                        text("SELECT rolcreatedb FROM pg_roles WHERE rolname = :r"),
                        {"r": NULL_FILL_ROLE},
                    ).scalar_one()
                    is False
                )
                assert (
                    conn.execute(
                        text("SELECT has_schema_privilege(:r, 'warehouse', 'CREATE')"),
                        {"r": NULL_FILL_APPLY_LOGIN},
                    ).scalar_one()
                    is False
                )
                assert (
                    conn.execute(
                        text(
                            "SELECT has_column_privilege(:r, 'warehouse.dim_patient', 'subject_id', 'UPDATE')"
                        ),
                        {"r": NULL_FILL_APPLY_LOGIN},
                    ).scalar_one()
                    is False
                )
            with rotated_engine.connect() as conn:
                assert (
                    conn.execute(
                        text("SELECT count(patient_sk) FROM warehouse.dim_patient")
                    ).scalar_one()
                    == 5
                )
        finally:
            old_engine.dispose()
            rotated_engine.dispose()
    finally:
        owner.dispose()
        read_engine.dispose()
        quarantine_apply.dispose()
        null_fill_apply.dispose()


# --- 2. Approved end-to-end Airflow DAG flow ---


@pytest.mark.integration
def test_approved_null_fill_end_to_end_updates_only_target_pks_and_records_lineage(
    required_warehouse_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_null_fill_catalog: None,
) -> None:
    restricted, null_fill_dsn = _provision_null_fill_env(required_warehouse_dsn)
    owner = make_engine(required_warehouse_dsn)
    try:
        with owner.connect() as conn:
            before_patients = _patient_snapshot(conn)
            before_sites = _site_snapshot(conn)

        _module, tasks = _load_null_fill_dag(
            monkeypatch,
            warehouse_dsn=required_warehouse_dsn,
            read_dsn=restricted.read_dsn,
            audit_dsn=restricted.audit_dsn,
            apply_dsn=null_fill_dsn,
        )
        report_payload = tasks["run_suite_task"]()
        proposal_payload = tasks["propose_task"](report_payload)
        candidate_payload = tasks["audit_candidate_task"](report_payload, proposal_payload)
        evaluated_payload = tasks["prepare_plan_task"](report_payload, candidate_payload)

        review_body = evaluated_payload["approval_review_body"]
        assert "dim_patient.sex" in review_body
        assert "'U'" in review_body
        assert "Source UPDATE" in review_body
        assert "Not reversible" in review_body
        assert "no automatic undo" in review_body
        assert "count=2" in review_body
        assert "quarantine" not in review_body.lower()

        assert (
            proposal_payload["root_cause_hypothesis"]
            == "Model-authored narrative is not retained in durable task data."
        )
        for payload in (report_payload, proposal_payload, candidate_payload, evaluated_payload):
            cleaned = _ISO_TIMESTAMP.sub("", _HEX_IDENTIFIER.sub("", json.dumps(payload)))
            assert "sample_failures" not in cleaned
            assert "SUBJ-0501" not in cleaned
            assert "SUBJ-0504" not in cleaned
            for pk in ("501", "504"):
                assert not re.search(rf"\b{pk}\b", cleaned)

        report = QualitySuiteReport.model_validate(report_payload)
        plan = RemediationPlan.model_validate(evaluated_payload["plan"])
        evaluation = EvalReport.model_validate(evaluated_payload["evaluation"])
        assert evaluation.passed is True

        decision = _record_decision(
            provider_event={
                "chosen_options": ["Approve"],
                "responded_by_user": {"id": "approver-1"},
                "params_input": {"approval_note": "Approve governed dim_patient.sex null_fill."},
                "timedout": False,
            },
            report=report,
            plan=plan,
            evaluation=evaluation,
            evaluated_payload=evaluated_payload,
            audit_dsn=restricted.audit_dsn,
        )
        admission_payload = tasks["admit_apply_task"](
            report_payload, evaluated_payload, decision.model_dump(mode="json")
        )
        result_payload = tasks["apply_after_admission_task"](
            report_payload, evaluated_payload, admission_payload
        )
        cleaned_result = _ISO_TIMESTAMP.sub("", _HEX_IDENTIFIER.sub("", json.dumps(result_payload)))
        assert "SUBJ-0501" not in cleaned_result
        for pk in ("501", "504"):
            assert not re.search(rf"\b{pk}\b", cleaned_result)
        assert result_payload["dry_run"] is False
        assert result_payload["steps"][0]["rowcount"] == 2

        with owner.connect() as conn:
            after_patients = _patient_snapshot(conn)
            after_sites = _site_snapshot(conn)
            quarantine_count = conn.execute(
                text("SELECT count(*) FROM dq.quarantine_rows")
            ).scalar_one()
            apply_log_rows = list(
                conn.execute(
                    text(
                        "SELECT admission_id, rowcount, event_id FROM dq.apply_log "
                        "WHERE admission_id = :aid"
                    ),
                    {"aid": admission_payload["admission_id"]},
                )
            )
            trace_kinds = [
                row[0]
                for row in conn.execute(
                    text(
                        "SELECT kind FROM dq.traces "
                        "WHERE body ->> 'quality_run_id' = :qrid ORDER BY seq"
                    ),
                    {"qrid": report.run_id},
                )
            ]

        expected_patients = dict(before_patients)
        for pk in (501, 504):
            subject_id, site_sk, old_sex, birth_year, enrolled_on = before_patients[pk]
            assert old_sex is None
            expected_patients[pk] = (subject_id, site_sk, "U", birth_year, enrolled_on)
        assert after_patients == expected_patients
        assert after_sites == before_sites
        assert quarantine_count == 0
        assert len(apply_log_rows) == 1
        assert apply_log_rows[0][1] == 2
        assert apply_log_rows[0][2] == result_payload["audit_event_id"]
        assert trace_kinds == [
            "quality_report",
            "candidate_proposal",
            "plan_compiled",
            "evaluation",
            "approval_review",
            "human_approved",
            "apply_succeeded",
        ]
    finally:
        owner.dispose()


# --- 3. Zero-mutation refusals: Reject, Timeout, green, unrelated, tampered, incomplete ---


@pytest.mark.integration
def test_null_fill_zero_mutation_on_reject_timeout_green_unrelated_tampered_and_incomplete(
    required_warehouse_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_null_fill_catalog: None,
) -> None:
    restricted, null_fill_dsn = _provision_null_fill_env(required_warehouse_dsn)
    owner = make_engine(required_warehouse_dsn)
    try:
        with owner.connect() as conn:
            seeded_patients = _patient_snapshot(conn)

        _module, tasks = _load_null_fill_dag(
            monkeypatch,
            warehouse_dsn=required_warehouse_dsn,
            read_dsn=restricted.read_dsn,
            audit_dsn=restricted.audit_dsn,
            apply_dsn=null_fill_dsn,
        )
        skip_exc = sys.modules["airflow.exceptions"].AirflowSkipException

        # Reject and Timeout paths skip admission and mutate zero rows.
        for outcome, provider_event, expected_kind in (
            (
                "Reject",
                {
                    "chosen_options": ["Reject"],
                    "responded_by_user": {"id": "approver-1"},
                    "params_input": {"approval_note": "Do not modify dim_patient."},
                    "timedout": False,
                },
                "human_rejected",
            ),
            (
                "Timeout",
                {
                    "chosen_options": None,
                    "responded_by_user": None,
                    "params_input": {},
                    "timedout": True,
                },
                "human_timed_out",
            ),
        ):
            report_payload = tasks["run_suite_task"]()
            proposal_payload = tasks["propose_task"](report_payload)
            candidate_payload = tasks["audit_candidate_task"](report_payload, proposal_payload)
            evaluated_payload = tasks["prepare_plan_task"](report_payload, candidate_payload)
            report = QualitySuiteReport.model_validate(report_payload)
            plan = RemediationPlan.model_validate(evaluated_payload["plan"])
            evaluation = EvalReport.model_validate(evaluated_payload["evaluation"])
            decision = _record_decision(
                provider_event=provider_event,
                report=report,
                plan=plan,
                evaluation=evaluation,
                evaluated_payload=evaluated_payload,
                audit_dsn=restricted.audit_dsn,
            )
            assert decision.decision == outcome
            with pytest.raises(skip_exc):
                tasks["admit_apply_task"](
                    report_payload, evaluated_payload, decision.model_dump(mode="json")
                )
            with owner.connect() as conn:
                assert _patient_snapshot(conn) == seeded_patients
                assert (
                    conn.execute(
                        text(
                            "SELECT count(*) FROM dq.traces "
                            "WHERE kind = :kind AND body ->> 'quality_run_id' = :qrid"
                        ),
                        {"kind": expected_kind, "qrid": report.run_id},
                    ).scalar_one()
                    == 1
                )
                assert conn.execute(text("SELECT count(*) FROM dq.apply_log")).scalar_one() == 0

        # Tampered fill_value in executable plan item is refused before mutation.
        (
            tasks2,
            report_payload,
            evaluated_payload,
            admission_payload,
            restricted2,
            null_fill_dsn2,
        ) = _prepare_and_admit_null_fill(monkeypatch, required_warehouse_dsn)
        report = QualitySuiteReport.model_validate(report_payload)
        plan = RemediationPlan.model_validate(evaluated_payload["plan"])
        evaluation = EvalReport.model_validate(evaluated_payload["evaluation"])
        admission = ApplyAdmission.model_validate(admission_payload)
        tampered_item = plan.items[0].model_copy(  # type: ignore[union-attr]
            update={"params": {"column": "sex", "fill_value": "F"}}
        )
        tampered_plan = plan.model_copy(update={"items": (tampered_item,)})
        with pytest.raises(PermissionError):
            apply_plan(
                tampered_plan,
                evaluation,
                apply_admission=admission,
                report=report,
                dsn=null_fill_dsn2,
            )
        # Rehashed tampered fill_value passes plan integrity and hits Check Policy param check.
        rehashed_plan_fp = plan_payload_fingerprint(
            plan_id=plan.plan_id,
            quality_run_id=plan.quality_run_id,
            candidate_fingerprint=plan.candidate_fingerprint,
            policy_fingerprint=plan.policy_fingerprint,
            warehouse_environment_id=plan.warehouse_environment_id,
            items=(tampered_item,),
        )
        rehashed_plan = tampered_plan.model_copy(update={"fingerprint": rehashed_plan_fp})
        rehashed_eval_fp = evaluation_payload_fingerprint(
            evaluation_id=evaluation.evaluation_id,
            plan_id=rehashed_plan.plan_id,
            plan_fingerprint=rehashed_plan_fp,
            passed=evaluation.passed,
            scores=evaluation.scores,
            blocked_reasons=evaluation.blocked_reasons,
        )
        rehashed_eval = evaluation.model_copy(
            update={"plan_fingerprint": rehashed_plan_fp, "fingerprint": rehashed_eval_fp}
        )
        rehashed_adm_fp = admission_payload_fingerprint(
            admission_id=admission.admission_id,
            quality_run_id=admission.quality_run_id,
            plan_id=admission.plan_id,
            plan_fingerprint=rehashed_plan_fp,
            evaluation_id=admission.evaluation_id,
            evaluation_fingerprint=rehashed_eval_fp,
            decision_id=admission.decision_id,
            decision_event_id=admission.decision_event_id,
            policy_fingerprint=admission.policy_fingerprint,
            warehouse_environment_id=admission.warehouse_environment_id,
            issued_at=admission.issued_at,
            expires_at=admission.expires_at,
        )
        rehashed_admission = admission.model_copy(
            update={
                "plan_fingerprint": rehashed_plan_fp,
                "evaluation_fingerprint": rehashed_eval_fp,
                "fingerprint": rehashed_adm_fp,
            }
        )
        with pytest.raises(PermissionError, match="do not match Check Policy"):
            apply_plan(
                rehashed_plan,
                rehashed_eval,
                apply_admission=rehashed_admission,
                report=report,
                dsn=null_fill_dsn2,
            )
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == seeded_patients

        # Unrelated failed check and incomplete suite block plan compilation.
        register_check(
            CheckSpec(
                check_id="dim_patient.subject_id.uniqueness",
                table="dim_patient",
                column="subject_id",
                dimension=Dimension.UNIQUENESS,
                description="subject_id is unique",
                business_key=["subject_id"],
                policies=[CheckPolicy(action_id="no_op_alert")],
            )
        )
        unrelated_report = QualitySuiteReport(
            checks=[
                CheckResult(
                    check_id="dim_patient.subject_id.uniqueness",
                    table="dim_patient",
                    column="subject_id",
                    dimension=Dimension.UNIQUENESS,
                    status=CheckStatus.FAIL,
                    n_failed=2,
                    n_total=5,
                    message="duplicate subject_id",
                    contract_id="warehouse.dim_patient",
                )
            ]
        )
        unrelated_proposal = Proposal(
            summary="Wrong action.",
            root_cause_hypothesis="Unrelated.",
            candidate_actions=[
                CandidateAction(
                    action_id="null_fill",
                    evidence=[
                        QualityEvidence(
                            check_id="dim_patient.subject_id.uniqueness",
                            contract_id="warehouse.dim_patient",
                        )
                    ],
                    rationale="Not declared.",
                )
            ],
            confidence=0.2,
        )
        read_engine = make_engine(restricted2.read_dsn)
        try:
            unrelated_plan = compile_remediation_plan(
                unrelated_report,
                unrelated_proposal,
                target_sets=PostgresTargetSetResolver(engine=read_engine),
            )
            assert unrelated_plan.blocked is True
            assert evaluate_plan(unrelated_plan).passed is False

            incomplete_report = QualitySuiteReport(
                checks=[
                    CheckResult(
                        check_id="dim_patient.sex.completeness",
                        table="dim_patient",
                        column="sex",
                        dimension=Dimension.COMPLETENESS,
                        status=CheckStatus.ERROR,
                        n_failed=0,
                        n_total=0,
                        message="failed query",
                        contract_id="warehouse.dim_patient",
                    )
                ]
            )
            assert (
                evaluate_proposal(
                    incomplete_report,
                    Proposal(
                        summary="Incomplete.",
                        root_cause_hypothesis="Error.",
                        candidate_actions=[],
                        confidence=1.0,
                    ),
                ).passed
                is False
            )
            incomplete_plan = compile_remediation_plan(
                incomplete_report,
                Proposal(
                    summary="Incomplete.",
                    root_cause_hypothesis="Error.",
                    candidate_actions=[],
                    confidence=1.0,
                ),
                target_sets=PostgresTargetSetResolver(engine=read_engine),
            )
            assert incomplete_plan.blocked is True
            incomplete_eval = evaluate_plan(incomplete_plan)
            assert incomplete_eval.passed is False

            empty_report = QualitySuiteReport(checks=[])
            empty_proposal = Proposal(
                summary="Empty.",
                root_cause_hypothesis="No checks executed.",
                candidate_actions=[],
                confidence=1.0,
            )
            assert evaluate_proposal(empty_report, empty_proposal).passed is False
            empty_plan = compile_remediation_plan(
                empty_report,
                empty_proposal,
                target_sets=PostgresTargetSetResolver(engine=read_engine),
            )
            assert empty_plan.blocked is True
            empty_eval = evaluate_plan(empty_plan)
            assert empty_eval.passed is False

            unrelated_eval = evaluate_plan(unrelated_plan)
            for blk_report, blk_plan, blk_eval in (
                (unrelated_report, unrelated_plan, unrelated_eval),
                (incomplete_report, incomplete_plan, incomplete_eval),
                (empty_report, empty_plan, empty_eval),
            ):
                with pytest.raises(skip_exc):
                    tasks2["require_approval"](
                        {
                            "plan": blk_plan.model_dump(mode="json"),
                            "evaluation": blk_eval.model_dump(mode="json"),
                        }
                    )
                with pytest.raises(PermissionError):
                    create_apply_admission(
                        blk_plan,
                        blk_eval,
                        HumanDecision(decision="Approve", actor="approver-1", note="denied"),
                        report=blk_report,
                    )
                with pytest.raises(PermissionError):
                    apply_plan(
                        blk_plan,
                        blk_eval,
                        apply_admission=admission,
                        report=blk_report,
                        dsn=null_fill_dsn2,
                    )
        finally:
            read_engine.dispose()

        with owner.connect() as conn:
            assert _patient_snapshot(conn) == seeded_patients

        # Green table produces empty plan and skips approval with zero mutations.
        with owner.begin() as conn:
            conn.execute(text("UPDATE warehouse.dim_patient SET sex = 'U' WHERE sex IS NULL"))
            green_snapshot = _patient_snapshot(conn)
        green_report_payload = tasks2["run_suite_task"]()
        green_proposal = tasks2["propose_task"](green_report_payload)
        green_candidate = tasks2["audit_candidate_task"](green_report_payload, green_proposal)
        green_evaluated = tasks2["prepare_plan_task"](green_report_payload, green_candidate)
        assert green_evaluated["plan"]["items"] == []
        with pytest.raises(skip_exc):
            tasks2["require_approval"](green_evaluated)
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == green_snapshot
    finally:
        owner.dispose()


# --- 4. Target drift, Policy Snapshot drift, and expired unconsumed admission ---


@pytest.mark.integration
def test_null_fill_zero_mutation_on_target_drift_policy_drift_and_expiry(
    required_warehouse_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_null_fill_catalog: None,
) -> None:
    owner = make_engine(required_warehouse_dsn)
    try:
        # Target drift A: insert a new NULL row after admission.
        _tasks, rp, ep, ap, _creds, null_fill_dsn = _prepare_and_admit_null_fill(
            monkeypatch, required_warehouse_dsn
        )
        with owner.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.dim_patient "
                    "(patient_sk, subject_id, site_sk, sex, birth_year, enrolled_on) "
                    "VALUES (509, 'SUBJ-0509', 1, NULL, 1995, DATE '2025-01-20')"
                )
            )
            drifted_insert = _patient_snapshot(conn)
        with pytest.raises(PermissionError, match="target set changed"):
            apply_plan(
                RemediationPlan.model_validate(ep["plan"]),
                EvalReport.model_validate(ep["evaluation"]),
                apply_admission=ApplyAdmission.model_validate(ap),
                report=QualitySuiteReport.model_validate(rp),
                dsn=null_fill_dsn,
            )
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == drifted_insert

        # Target drift B: fill one admitted NULL row before apply.
        _tasks, rp, ep, ap, _creds, null_fill_dsn = _prepare_and_admit_null_fill(
            monkeypatch, required_warehouse_dsn
        )
        with owner.begin() as conn:
            conn.execute(text("UPDATE warehouse.dim_patient SET sex = 'F' WHERE patient_sk = 501"))
            drifted_fill = _patient_snapshot(conn)
        with pytest.raises(PermissionError, match="target set changed"):
            apply_plan(
                RemediationPlan.model_validate(ep["plan"]),
                EvalReport.model_validate(ep["evaluation"]),
                apply_admission=ApplyAdmission.model_validate(ap),
                report=QualitySuiteReport.model_validate(rp),
                dsn=null_fill_dsn,
            )
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == drifted_fill

        # Target drift C: clear a non-null row before apply.
        _tasks, rp, ep, ap, _creds, null_fill_dsn = _prepare_and_admit_null_fill(
            monkeypatch, required_warehouse_dsn
        )
        with owner.begin() as conn:
            conn.execute(text("UPDATE warehouse.dim_patient SET sex = NULL WHERE patient_sk = 500"))
            drifted_clear = _patient_snapshot(conn)
        with pytest.raises(PermissionError, match="target set changed"):
            apply_plan(
                RemediationPlan.model_validate(ep["plan"]),
                EvalReport.model_validate(ep["evaluation"]),
                apply_admission=ApplyAdmission.model_validate(ap),
                report=QualitySuiteReport.model_validate(rp),
                dsn=null_fill_dsn,
            )
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == drifted_clear

        # Policy snapshot drift A/B/C + expired unconsumed admission.
        _tasks, rp, ep, ap, _creds, null_fill_dsn = _prepare_and_admit_null_fill(
            monkeypatch, required_warehouse_dsn
        )
        with owner.connect() as conn:
            seeded = _patient_snapshot(conn)
        plan = RemediationPlan.model_validate(ep["plan"])
        evaluation = EvalReport.model_validate(ep["evaluation"])
        admission = ApplyAdmission.model_validate(ap)
        report = QualitySuiteReport.model_validate(rp)

        # Drift A: change fill_value 'U' -> 'F'
        orig_spec = CHECK_SPECS["dim_patient.sex.completeness"]
        with monkeypatch.context() as mp:
            mp.setitem(
                CHECK_SPECS,
                "dim_patient.sex.completeness",
                orig_spec.model_copy(
                    update={
                        "policies": [
                            CheckPolicy(action_id="null_fill", parameters={"fill_value": "F"})
                        ]
                    }
                ),
            )
            with pytest.raises(PermissionError, match="policy snapshot drifted"):
                apply_plan(
                    plan, evaluation, apply_admission=admission, report=report, dsn=null_fill_dsn
                )

        # Drift B: remove null_fill policy
        with monkeypatch.context() as mp:
            mp.setitem(
                CHECK_SPECS,
                "dim_patient.sex.completeness",
                orig_spec.model_copy(
                    update={"policies": [CheckPolicy(action_id="quarantine_nulls")]}
                ),
            )
            with pytest.raises(PermissionError, match="policy snapshot drifted"):
                apply_plan(
                    plan, evaluation, apply_admission=admission, report=report, dsn=null_fill_dsn
                )

        # Drift C: mutate TableContract
        orig_contract = TABLE_CONTRACTS["dim_patient"]
        with monkeypatch.context() as mp:
            mp.setitem(
                TABLE_CONTRACTS,
                "dim_patient",
                orig_contract.model_copy(
                    update={
                        "columns": [
                            *orig_contract.columns,
                            ColumnContract(name="extra_col", dtype="utf8", nullable=True),
                        ]
                    }
                ),
            )
            with pytest.raises(PermissionError, match="policy snapshot drifted"):
                apply_plan(
                    plan, evaluation, apply_admission=admission, report=report, dsn=null_fill_dsn
                )

        # Expired unconsumed admission
        with pytest.raises(AdmissionExpiredError, match="expired"):
            apply_plan(
                plan,
                evaluation,
                apply_admission=admission,
                report=report,
                dsn=null_fill_dsn,
                clock=lambda: admission.expires_at + timedelta(seconds=1),
            )

        with owner.connect() as conn:
            assert _patient_snapshot(conn) == seeded
            assert conn.execute(text("SELECT count(*) FROM dq.apply_log")).scalar_one() == 0
    finally:
        owner.dispose()


# --- 5. #31 deadline crossing under table lock, row lock, and pre-UPDATE clock ---


@pytest.mark.integration
def test_null_fill_deadline_crossing_under_table_lock_row_lock_and_pre_update_clock(
    required_warehouse_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_null_fill_catalog: None,
) -> None:
    owner = make_engine(required_warehouse_dsn)
    try:
        # Subcase A: ACCESS EXCLUSIVE table lock held past 2000ms admission deadline.
        _tasks, rp, ep, ap, _creds, null_fill_dsn = _prepare_and_admit_null_fill(
            monkeypatch, required_warehouse_dsn
        )
        plan = RemediationPlan.model_validate(ep["plan"])
        evaluation = EvalReport.model_validate(ep["evaluation"])
        admission = ApplyAdmission.model_validate(ap)
        report = QualitySuiteReport.model_validate(rp)
        with owner.connect() as conn:
            seeded = _patient_snapshot(conn)

        release = threading.Event()
        saw_wait = threading.Event()
        thread_errors: list[BaseException] = []

        def _hold_table_lock() -> None:
            conn = owner.connect()
            tx = conn.begin()
            try:
                conn.execute(text("LOCK TABLE warehouse.dim_patient IN ACCESS EXCLUSIVE MODE"))
                release.wait(timeout=30)
            except Exception as exc:
                thread_errors.append(exc)
            finally:
                tx.rollback()
                conn.close()

        def _watch_lock(sql: str) -> None:
            try:
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline and not release.is_set():
                    with owner.connect() as conn:
                        if conn.execute(text(sql)).scalar_one():
                            saw_wait.set()
                            time.sleep(3)
                            return
                    time.sleep(0.05)
            except Exception as exc:
                thread_errors.append(exc)
            finally:
                release.set()

        holder = threading.Thread(target=_hold_table_lock)
        watcher = threading.Thread(target=_watch_lock, args=(_WAITING_DIM_PATIENT_LOCK_SQL,))
        holder.start()
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and holder.is_alive() and not thread_errors:
            with owner.connect() as conn:
                granted = conn.execute(
                    text(
                        "SELECT count(*) FROM pg_locks l "
                        "JOIN pg_class c ON c.oid = l.relation "
                        "JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE n.nspname = 'warehouse' AND c.relname = 'dim_patient' "
                        "AND l.granted AND l.mode = 'AccessExclusiveLock'"
                    )
                ).scalar_one()
            if granted:
                break
            time.sleep(0.05)
        else:
            release.set()
            holder.join(timeout=10)
            raise AssertionError(thread_errors or "table lock was not acquired")
        watcher.start()
        err: Exception | None = None
        try:
            apply_plan(
                plan,
                evaluation,
                apply_admission=admission,
                report=report,
                dsn=null_fill_dsn,
                clock=lambda: admission.expires_at - timedelta(milliseconds=2000),
            )
        except Exception as exc:
            err = exc
        finally:
            release.set()
            watcher.join(timeout=25)
            holder.join(timeout=10)

        assert not thread_errors
        assert saw_wait.is_set(), err
        assert err is not None and (
            _is_bounded_wait_timeout(err) or isinstance(err, AdmissionExpiredError)
        ), err
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == seeded
            assert (
                conn.execute(
                    text("SELECT dq.admission_consumed(:aid)"),
                    {"aid": admission.admission_id},
                ).scalar_one()
                is False
            )

        # Subcase B: Row-level FOR UPDATE lock on patient_sk=501 held past 2000ms deadline.
        release2 = threading.Event()
        saw_row_wait = threading.Event()
        row_locked = threading.Event()
        row_errors: list[BaseException] = []

        def _hold_row_lock() -> None:
            conn = owner.connect()
            tx = conn.begin()
            try:
                conn.execute(
                    text(
                        "SELECT patient_sk FROM warehouse.dim_patient WHERE patient_sk = 501 FOR UPDATE"
                    )
                ).one()
                row_locked.set()
                release2.wait(timeout=30)
            except Exception as exc:
                row_errors.append(exc)
            finally:
                tx.rollback()
                conn.close()

        def _watch_row_wait() -> None:
            try:
                deadline_t = time.monotonic() + 20
                while time.monotonic() < deadline_t and not release2.is_set():
                    with owner.connect() as conn:
                        if conn.execute(text(_WAITING_TX_LOCK_SQL)).scalar_one():
                            saw_row_wait.set()
                            time.sleep(3)
                            return
                    time.sleep(0.05)
            except Exception as exc:
                row_errors.append(exc)
            finally:
                release2.set()

        holder2 = threading.Thread(target=_hold_row_lock)
        watcher2 = threading.Thread(target=_watch_row_wait)
        holder2.start()
        assert row_locked.wait(timeout=10), row_errors
        watcher2.start()
        row_err: Exception | None = None
        try:
            apply_plan(
                plan,
                evaluation,
                apply_admission=admission,
                report=report,
                dsn=null_fill_dsn,
                clock=lambda: admission.expires_at - timedelta(milliseconds=2000),
            )
        except Exception as exc:
            row_err = exc
        finally:
            release2.set()
            watcher2.join(timeout=25)
            holder2.join(timeout=10)

        assert not row_errors
        assert saw_row_wait.is_set(), row_err
        assert row_err is not None and (
            _is_bounded_wait_timeout(row_err) or isinstance(row_err, AdmissionExpiredError)
        ), row_err
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == seeded
            assert (
                conn.execute(
                    text("SELECT dq.admission_consumed(:aid)"),
                    {"aid": admission.admission_id},
                ).scalar_one()
                is False
            )

        # Subcase C: Clock crosses expires_at immediately before UPDATE arm_deadline().
        readings = iter(
            [
                admission.expires_at - timedelta(seconds=10),  # entry expiry check
                admission.expires_at - timedelta(seconds=10),  # initial arm_deadline before SET
                admission.expires_at - timedelta(seconds=10),  # initial arm_deadline after SET
                admission.expires_at + timedelta(seconds=1),  # pre-UPDATE arm_deadline -> expires!
            ]
        )
        with pytest.raises(AdmissionExpiredError, match="expired"):
            apply_plan(
                plan,
                evaluation,
                apply_admission=admission,
                report=report,
                dsn=null_fill_dsn,
                clock=lambda: next(readings, admission.expires_at + timedelta(seconds=1)),
            )
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == seeded
            assert (
                conn.execute(
                    text("SELECT dq.admission_consumed(:aid)"),
                    {"aid": admission.admission_id},
                ).scalar_one()
                is False
            )
            assert conn.execute(text("SELECT count(*) FROM dq.apply_log")).scalar_one() == 0
    finally:
        owner.dispose()


# --- 6. Pre-commit fault rollback ---


@pytest.mark.integration
def test_null_fill_pre_commit_fault_rolls_back_source_update_atomically(
    required_warehouse_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_null_fill_catalog: None,
) -> None:
    _tasks, rp, ep, ap, restricted, null_fill_dsn = _prepare_and_admit_null_fill(
        monkeypatch, required_warehouse_dsn
    )
    owner = make_engine(required_warehouse_dsn)
    try:
        with owner.connect() as conn:
            seeded = _patient_snapshot(conn)

        plan = RemediationPlan.model_validate(ep["plan"])
        evaluation = EvalReport.model_validate(ep["evaluation"])
        admission = ApplyAdmission.model_validate(ap)
        report = QualitySuiteReport.model_validate(rp)

        def _fault_after_update(*_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError("injected pre-commit fault after UPDATE")

        monkeypatch.setattr(apply_executor, "_record_apply_result", _fault_after_update)

        class _PostgresAuditTrail:
            def append(self, event: AuditEvent) -> None:
                append_event(event, dsn=restricted.audit_dsn, mirror_postgres=True)

        with pytest.raises(RuntimeError, match="injected pre-commit fault"):
            apply_plan(
                plan,
                evaluation,
                apply_admission=admission,
                report=report,
                dsn=null_fill_dsn,
                audit_trail=_PostgresAuditTrail(),
            )

        with owner.connect() as conn:
            assert _patient_snapshot(conn) == seeded
            assert (
                conn.execute(
                    text("SELECT dq.admission_consumed(:aid)"),
                    {"aid": admission.admission_id},
                ).scalar_one()
                is False
            )
            assert conn.execute(text("SELECT count(*) FROM dq.apply_log")).scalar_one() == 0
            assert (
                conn.execute(
                    text(
                        "SELECT count(*) FROM dq.traces "
                        "WHERE kind = 'apply_succeeded' AND body ->> 'quality_run_id' = :qrid"
                    ),
                    {"qrid": report.run_id},
                ).scalar_one()
                == 0
            )
            assert (
                conn.execute(
                    text(
                        "SELECT count(*) FROM dq.traces "
                        "WHERE kind = 'apply_failed' AND body ->> 'quality_run_id' = :qrid"
                    ),
                    {"qrid": report.run_id},
                ).scalar_one()
                == 1
            )

        # Also prove rollback AFTER dq.record_apply_result runs (all three writes roll back together).
        monkeypatch.undo()
        real_record = apply_executor._record_apply_result
        recorded_before_commit = False

        def _fault_after_record(connection: Any, *, params: dict[str, object]) -> None:
            nonlocal recorded_before_commit
            real_record(connection, params=params)
            recorded_before_commit = bool(
                connection.execute(
                    text("SELECT dq.admission_consumed(:aid)"),
                    {"aid": admission.admission_id},
                ).scalar_one()
            )
            raise RuntimeError("injected pre-commit fault after record_apply_result")

        monkeypatch.setattr(apply_executor, "_record_apply_result", _fault_after_record)
        apply_engine = make_engine(null_fill_dsn)
        try:
            with pytest.raises(RuntimeError, match="after record_apply_result"):
                apply_plan(
                    plan,
                    evaluation,
                    apply_admission=admission,
                    report=report,
                    binding=WarehouseBinding(apply_engine),
                    audit_trail=_PostgresAuditTrail(),
                )
        finally:
            apply_engine.dispose()

        assert recorded_before_commit is True
        with owner.connect() as conn:
            assert _patient_snapshot(conn) == seeded
            assert (
                conn.execute(
                    text("SELECT dq.admission_consumed(:aid)"),
                    {"aid": admission.admission_id},
                ).scalar_one()
                is False
            )
            assert conn.execute(text("SELECT count(*) FROM dq.apply_log")).scalar_one() == 0
            assert (
                conn.execute(
                    text(
                        "SELECT count(*) FROM dq.traces "
                        "WHERE kind = 'apply_succeeded' AND body ->> 'quality_run_id' = :qrid"
                    ),
                    {"qrid": report.run_id},
                ).scalar_one()
                == 0
            )
            assert (
                conn.execute(
                    text(
                        "SELECT count(*) FROM dq.traces "
                        "WHERE kind = 'apply_failed' AND body ->> 'quality_run_id' = :qrid"
                    ),
                    {"qrid": report.run_id},
                ).scalar_one()
                == 2
            )
    finally:
        owner.dispose()


# --- 7. Post-commit retry (before & after expiry) + concurrent race ---


@pytest.mark.integration
def test_null_fill_post_commit_retry_and_concurrent_race_recover_without_second_update(
    required_warehouse_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_null_fill_catalog: None,
) -> None:
    _tasks, rp, ep, ap, _restricted, null_fill_dsn = _prepare_and_admit_null_fill(
        monkeypatch, required_warehouse_dsn
    )
    owner = make_engine(required_warehouse_dsn)
    try:
        plan = RemediationPlan.model_validate(ep["plan"])
        evaluation = EvalReport.model_validate(ep["evaluation"])
        admission = ApplyAdmission.model_validate(ap)
        report = QualitySuiteReport.model_validate(rp)

        first = apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            dsn=null_fill_dsn,
            run_id="null-fill-commit-1",
        )
        assert first.steps[0].rowcount == 2

        # Insert a brand-new NULL row AFTER commit: retries must never touch it!
        with owner.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO warehouse.dim_patient "
                    "(patient_sk, subject_id, site_sk, sex, birth_year, enrolled_on) "
                    "VALUES (509, 'SUBJ-0509', 1, NULL, 1995, DATE '2025-01-20')"
                )
            )
            after_insert = _patient_snapshot(conn)
        assert after_insert[501][2] == "U"
        assert after_insert[504][2] == "U"
        assert after_insert[509][2] is None

        # Retry BEFORE expiry recovers committed result even though original NULLs are gone.
        retry_before_expiry = apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            dsn=null_fill_dsn,
            run_id="null-fill-retry-before-expiry",
            clock=lambda: datetime.now(UTC),
        )
        assert retry_before_expiry.apply_result_id == first.apply_result_id
        assert retry_before_expiry.audit_event_id == first.audit_event_id
        assert retry_before_expiry.run_id == first.run_id
        assert retry_before_expiry.steps[0].rowcount == 2

        # Retry AFTER expiry also recovers exact committed result with zero mutation.
        retry_after_expiry = apply_plan(
            plan,
            evaluation,
            apply_admission=admission,
            report=report,
            dsn=null_fill_dsn,
            run_id="null-fill-retry-after-expiry",
            clock=lambda: admission.expires_at + timedelta(seconds=1),
        )
        assert retry_after_expiry.apply_result_id == first.apply_result_id
        assert retry_after_expiry.audit_event_id == first.audit_event_id
        assert retry_after_expiry.run_id == first.run_id
        assert retry_after_expiry.steps[0].rowcount == 2

        with owner.connect() as conn:
            assert _patient_snapshot(conn) == after_insert
            assert (
                conn.execute(
                    text("SELECT count(*) FROM dq.apply_log WHERE admission_id = :aid"),
                    {"aid": admission.admission_id},
                ).scalar_one()
                == 1
            )
            assert (
                conn.execute(
                    text(
                        "SELECT count(*) FROM dq.traces "
                        "WHERE kind = 'apply_failed' AND body ->> 'quality_run_id' = :qrid"
                    ),
                    {"qrid": report.run_id},
                ).scalar_one()
                == 0
            )

        # Concurrent racing threads on a fresh admitted null_fill plan commit once.
        _tasks_r, rp_r, ep_r, ap_r, _restricted_r, null_fill_dsn_r = _prepare_and_admit_null_fill(
            monkeypatch, required_warehouse_dsn
        )
        plan_r = RemediationPlan.model_validate(ep_r["plan"])
        eval_r = EvalReport.model_validate(ep_r["evaluation"])
        adm_r = ApplyAdmission.model_validate(ap_r)
        rep_r = QualitySuiteReport.model_validate(rp_r)

        outcomes: list[ApplyResult | None] = [None, None]
        errors: list[BaseException | None] = [None, None]

        def _race(index: int) -> None:
            try:
                outcomes[index] = apply_plan(
                    plan_r,
                    eval_r,
                    apply_admission=adm_r,
                    report=rep_r,
                    dsn=null_fill_dsn_r,
                    run_id=f"null-fill-race-{index}",
                )
            except Exception as exc:
                errors[index] = exc

        threads = [threading.Thread(target=_race, args=(i,)) for i in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        with owner.connect() as conn:
            race_patients = _patient_snapshot(conn)
            apply_rows = list(
                conn.execute(
                    text(
                        "SELECT run_id, event_id, rowcount FROM dq.apply_log "
                        "WHERE admission_id = :aid"
                    ),
                    {"aid": adm_r.admission_id},
                )
            )
            succeeded = conn.execute(
                text(
                    "SELECT count(*) FROM dq.traces "
                    "WHERE kind = 'apply_succeeded' AND body ->> 'quality_run_id' = :qrid"
                ),
                {"qrid": rep_r.run_id},
            ).scalar_one()

        assert race_patients[501][2] == "U"
        assert race_patients[504][2] == "U"
        assert len(apply_rows) == 1
        assert apply_rows[0][2] == 2
        assert succeeded == 1
        returned = [out for out in outcomes if out is not None]
        assert returned
        for out in returned:
            assert out.run_id == apply_rows[0][0]
            assert out.audit_event_id == apply_rows[0][1]
        for err in [e for e in errors if e is not None]:
            assert isinstance(err, PermissionError)
    finally:
        owner.dispose()


def test_null_fill_login_identity_and_inherited_privileges_fail_closed(
    required_warehouse_dsn: str,
    isolated_null_fill_catalog: None,
) -> None:
    """PR #170 review: the apply login must be the dedicated one, with nothing inherited."""
    from airflow_dq_agent.adoption import (
        NULL_FILL_APPLY_LOGIN,
        NULL_FILL_ROLE,
        NullFillCredentialError,
        provision_null_fill_apply_login,
        verify_null_fill_apply_identity,
    )

    restricted, null_fill_dsn = _provision_null_fill_env(required_warehouse_dsn)
    owner = make_engine(required_warehouse_dsn)
    engines: list[Any] = []

    def _engine(dsn: str) -> Any:
        engines.append(make_engine(dsn))
        return engines[-1]

    def _member(role: str) -> bool:
        with owner.connect() as conn:
            return bool(
                conn.execute(
                    text("SELECT pg_has_role(:login, :role, 'MEMBER')"),
                    {"login": NULL_FILL_APPLY_LOGIN, "role": role},
                ).scalar_one()
            )

    try:
        verify_null_fill_apply_identity(_engine(null_fill_dsn))
        for wrong_dsn in (required_warehouse_dsn, restricted.apply_dsn, restricted.read_dsn):
            with pytest.raises(NullFillCredentialError, match=NULL_FILL_APPLY_LOGIN):
                verify_null_fill_apply_identity(_engine(wrong_dsn))

        with owner.begin() as conn:
            conn.execute(text("CREATE ROLE dq_stray_writer NOLOGIN"))
            conn.execute(text("GRANT UPDATE, DELETE ON warehouse.dim_site TO dq_stray_writer"))
            conn.execute(text(f"GRANT dq_stray_writer TO {NULL_FILL_APPLY_LOGIN}"))
            conn.execute(text(f"GRANT pg_write_all_data TO {NULL_FILL_ROLE}"))
        with pytest.raises(NullFillCredentialError) as inherited:
            verify_null_fill_apply_identity(_engine(null_fill_dsn))
        assert "dq_stray_writer" in str(inherited.value)
        assert "warehouse.dim_site" in str(inherited.value)

        rotated_dsn = provision_null_fill_apply_login(required_warehouse_dsn)
        assert _member("dq_stray_writer") is False
        assert _member("pg_write_all_data") is False
        assert _member(NULL_FILL_ROLE) is True
        rotated = _engine(rotated_dsn)
        verify_null_fill_apply_identity(rotated)
        _privilege_denied(rotated, "UPDATE warehouse.dim_site SET region = 'X' WHERE site_sk = 1")
        _privilege_denied(rotated, "DELETE FROM warehouse.dim_site WHERE site_sk = 1")

        with owner.begin() as conn:
            conn.execute(text("GRANT UPDATE ON warehouse.dim_site TO PUBLIC"))
        with pytest.raises(NullFillCredentialError, match=r"warehouse\.dim_site") as refused:
            provision_null_fill_apply_login(required_warehouse_dsn)
        assert "postgresql" not in str(refused.value)
        with pytest.raises(NullFillCredentialError, match=r"warehouse\.dim_site"):
            verify_null_fill_apply_identity(rotated)
        # A fresh engine re-authenticates, so the previous password must still be valid.
        with _engine(rotated_dsn).connect() as conn:
            assert conn.execute(text("SELECT current_user")).scalar_one() == NULL_FILL_APPLY_LOGIN
    finally:
        with owner.begin() as conn:
            conn.execute(text("REVOKE UPDATE ON warehouse.dim_site FROM PUBLIC"))
            conn.execute(text(f"REVOKE pg_write_all_data FROM {NULL_FILL_ROLE}"))
            conn.execute(
                text(
                    "DO $$ BEGIN "
                    "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dq_stray_writer') THEN "
                    "DROP OWNED BY dq_stray_writer; DROP ROLE dq_stray_writer; "
                    "END IF; END $$"
                )
            )
        for engine in engines:
            engine.dispose()
        owner.dispose()


@pytest.mark.parametrize(
    ("grant", "revoke", "violation"),
    [
        (
            "GRANT CREATE ON SCHEMA dq TO PUBLIC",
            "REVOKE CREATE ON SCHEMA dq FROM PUBLIC",
            "create on schema dq",
        ),
        (
            "CREATE SCHEMA dq_stray AUTHORIZATION dq_null_fill_apply",
            "DROP SCHEMA IF EXISTS dq_stray CASCADE",
            "owns schema dq_stray",
        ),
        (
            "CREATE FUNCTION warehouse.stray_wipe() RETURNS void LANGUAGE sql "
            "SECURITY DEFINER AS 'DELETE FROM warehouse.dim_site'",
            "DROP FUNCTION IF EXISTS warehouse.stray_wipe()",
            "security definer function warehouse.stray_wipe()",
        ),
        (
            'GRANT CREATE ON DATABASE "{database}" TO PUBLIC',
            'REVOKE CREATE ON DATABASE "{database}" FROM PUBLIC',
            "create on database",
        ),
        (
            "CREATE SEQUENCE warehouse.stray_seq; "
            "GRANT USAGE ON SEQUENCE warehouse.stray_seq TO PUBLIC",
            "DROP SEQUENCE IF EXISTS warehouse.stray_seq",
            "sequence write on warehouse.stray_seq",
        ),
        (
            "GRANT TRIGGER ON warehouse.dim_site TO PUBLIC",
            "REVOKE TRIGGER ON warehouse.dim_site FROM PUBLIC",
            "table write on warehouse.dim_site",
        ),
        (
            "ALTER DEFAULT PRIVILEGES IN SCHEMA warehouse GRANT INSERT ON TABLES TO PUBLIC",
            "ALTER DEFAULT PRIVILEGES IN SCHEMA warehouse REVOKE INSERT ON TABLES FROM PUBLIC",
            "default privilege INSERT for PUBLIC",
        ),
        (
            "ALTER DATABASE postgres OWNER TO dq_null_fill_apply",
            "ALTER DATABASE postgres OWNER TO CURRENT_USER",
            "owns database postgres",
        ),
        (
            "ALTER DEFAULT PRIVILEGES IN SCHEMA warehouse "
            "GRANT INSERT ON TABLES TO dq_null_fill_apply",
            "ALTER DEFAULT PRIVILEGES IN SCHEMA warehouse "
            "REVOKE INSERT ON TABLES FROM dq_null_fill_apply",
            "default privilege INSERT for dq_null_fill_apply",
        ),
        (
            "CREATE FUNCTION warehouse.stray_echo(TEXT) RETURNS TEXT LANGUAGE sql "
            "AS 'SELECT $1'; "
            "GRANT EXECUTE ON FUNCTION warehouse.stray_echo(TEXT) "
            "TO dq_null_fill_apply WITH GRANT OPTION",
            "DROP FUNCTION IF EXISTS warehouse.stray_echo(TEXT)",
            "grant option on function warehouse.stray_echo(text)",
        ),
        (
            "CREATE SCHEMA dq_stray; "
            "GRANT USAGE ON SCHEMA dq_stray TO dq_null_fill_apply WITH GRANT OPTION",
            "DROP SCHEMA IF EXISTS dq_stray CASCADE",
            "grant option on schema dq_stray",
        ),
        (
            "GRANT CONNECT ON DATABASE postgres TO dq_null_fill_apply_login WITH GRANT OPTION",
            "REVOKE CONNECT ON DATABASE postgres FROM dq_null_fill_apply_login CASCADE",
            "grant option on database postgres",
        ),
    ],
    ids=[
        "schema-create-public",
        "schema-owner",
        "security-definer",
        "database-create-public",
        "sequence-usage-public",
        "table-trigger-public",
        "default-privilege-public",
        "other-database-owner",
        "default-privilege-role",
        "function-grant-option-elsewhere",
        "schema-grant-option-elsewhere",
        "database-grant-option-elsewhere",
    ],
)
def test_null_fill_privilege_check_covers_schemas_databases_and_definer_functions(
    required_warehouse_dsn: str,
    isolated_null_fill_catalog: None,
    grant: str,
    revoke: str,
    violation: str,
) -> None:
    """Code review of ccbe0eb: write paths outside table grants must also fail closed."""
    from airflow_dq_agent.adoption import (
        NullFillCredentialError,
        provision_null_fill_apply_login,
        verify_null_fill_apply_identity,
    )

    _restricted, null_fill_dsn = _provision_null_fill_env(required_warehouse_dsn)
    owner = make_engine(required_warehouse_dsn)
    apply_engine = make_engine(null_fill_dsn)
    with owner.connect() as conn:
        database = str(conn.execute(text("SELECT current_database()")).scalar_one())
    try:
        verify_null_fill_apply_identity(apply_engine)
        with owner.begin() as conn:
            for statement in grant.format(database=database).split("; "):
                conn.execute(text(statement))
        with pytest.raises(NullFillCredentialError, match=re.escape(violation)):
            verify_null_fill_apply_identity(apply_engine)
        with pytest.raises(NullFillCredentialError, match=re.escape(violation)):
            provision_null_fill_apply_login(required_warehouse_dsn)
    finally:
        with owner.begin() as conn:
            conn.execute(text(revoke.format(database=database)))
        apply_engine.dispose()
        owner.dispose()


@pytest.mark.parametrize(
    ("grant", "cleanup", "violation"),
    [
        (
            "ALTER ROLE dq_null_fill_apply SUPERUSER",
            "ALTER ROLE dq_null_fill_apply NOSUPERUSER",
            "role attribute SUPERUSER on dq_null_fill_apply",
        ),
        (
            "ALTER ROLE dq_null_fill_apply BYPASSRLS",
            "ALTER ROLE dq_null_fill_apply NOBYPASSRLS",
            "role attribute BYPASSRLS on dq_null_fill_apply",
        ),
        (
            "ALTER ROLE dq_null_fill_apply_login REPLICATION",
            "ALTER ROLE dq_null_fill_apply_login NOREPLICATION",
            "role attribute REPLICATION on dq_null_fill_apply_login",
        ),
        (
            "GRANT dq_null_fill_apply TO dq_null_fill_apply_login WITH ADMIN OPTION",
            "SELECT 1",
            "membership option ADMIN on dq_null_fill_apply",
        ),
        (
            "GRANT dq_null_fill_apply TO dq_null_fill_apply_login WITH SET TRUE",
            "SELECT 1",
            "membership option SET on dq_null_fill_apply",
        ),
        (
            "CREATE SEQUENCE warehouse.stray_seq; "
            "GRANT USAGE ON SEQUENCE warehouse.stray_seq TO dq_null_fill_apply",
            "DROP SEQUENCE IF EXISTS warehouse.stray_seq",
            "sequence write on warehouse.stray_seq",
        ),
        (
            "GRANT UPDATE (sex) ON warehouse.dim_patient TO dq_null_fill_apply WITH GRANT OPTION",
            "SELECT 1",
            "grant option on warehouse.dim_patient",
        ),
        (
            "GRANT SELECT ON warehouse.dim_site TO dq_null_fill_apply WITH GRANT OPTION",
            "SELECT 1",
            "grant option on warehouse.dim_site",
        ),
        (
            "CREATE SEQUENCE warehouse.stray_seq; "
            "GRANT SELECT ON SEQUENCE warehouse.stray_seq TO dq_null_fill_apply WITH GRANT OPTION",
            "DROP SEQUENCE IF EXISTS warehouse.stray_seq",
            "grant option on warehouse.stray_seq",
        ),
        (
            "GRANT EXECUTE ON FUNCTION dq.admission_consumed(TEXT) "
            "TO dq_null_fill_apply WITH GRANT OPTION",
            "SELECT 1",
            "grant option on function dq.admission_consumed(text)",
        ),
        (
            "GRANT USAGE ON SCHEMA warehouse TO dq_null_fill_apply WITH GRANT OPTION",
            "SELECT 1",
            "grant option on schema warehouse",
        ),
        (
            'GRANT CONNECT, TEMPORARY ON DATABASE "{database}" '
            "TO dq_null_fill_apply_login WITH GRANT OPTION",
            "SELECT 1",
            "grant option on database {database}",
        ),
    ],
    ids=[
        "role-superuser",
        "role-bypassrls",
        "login-replication",
        "membership-admin",
        "membership-set",
        "warehouse-sequence-usage",
        "column-grant-option",
        "table-grant-option",
        "sequence-grant-option",
        "dq-function-grant-option",
        "schema-grant-option",
        "database-grant-option",
    ],
)
def test_null_fill_provisioning_reconciles_role_powers_it_owns(
    required_warehouse_dsn: str,
    isolated_null_fill_catalog: None,
    grant: str,
    cleanup: str,
    violation: str,
) -> None:
    """Review of 1fc5908: powers on the null_fill roles are refused at apply, reset on rotation."""
    from airflow_dq_agent.adoption import (
        NullFillCredentialError,
        provision_null_fill_apply_login,
        verify_null_fill_apply_identity,
    )

    _restricted, null_fill_dsn = _provision_null_fill_env(required_warehouse_dsn)
    owner = make_engine(required_warehouse_dsn)
    engines = [make_engine(null_fill_dsn)]
    with owner.connect() as conn:
        database = str(conn.execute(text("SELECT current_database()")).scalar_one())
    try:
        verify_null_fill_apply_identity(engines[0])
        with owner.begin() as conn:
            for statement in grant.format(database=database).split("; "):
                conn.execute(text(statement))
        with pytest.raises(
            NullFillCredentialError, match=re.escape(violation.format(database=database))
        ):
            verify_null_fill_apply_identity(engines[0])
        engines.append(make_engine(provision_null_fill_apply_login(required_warehouse_dsn)))
        verify_null_fill_apply_identity(engines[-1])
    finally:
        with owner.begin() as conn:
            conn.execute(text(cleanup))
        for engine in engines:
            engine.dispose()
        owner.dispose()


def test_null_fill_provisioning_strips_database_create_from_its_roles(
    required_warehouse_dsn: str,
    isolated_null_fill_catalog: None,
) -> None:
    """A database CREATE grant held by the null_fill roles is revoked, not just refused."""
    from airflow_dq_agent.adoption import (
        NULL_FILL_APPLY_LOGIN,
        NULL_FILL_ROLE,
        provision_null_fill_apply_login,
        verify_null_fill_apply_identity,
    )

    _provision_null_fill_env(required_warehouse_dsn)
    owner = make_engine(required_warehouse_dsn)
    with owner.connect() as conn:
        database = str(conn.execute(text("SELECT current_database()")).scalar_one())
    with owner.begin() as conn:
        conn.execute(
            text(
                f'GRANT CREATE ON DATABASE "{database}" TO {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN}'
            )
        )
    rotated = make_engine(provision_null_fill_apply_login(required_warehouse_dsn))
    try:
        verify_null_fill_apply_identity(rotated)
        with owner.connect() as conn:
            assert (
                conn.execute(
                    text("SELECT has_database_privilege(:login, current_database(), 'CREATE')"),
                    {"login": NULL_FILL_APPLY_LOGIN},
                ).scalar_one()
                is False
            )
    finally:
        rotated.dispose()
        owner.dispose()


def test_null_fill_provisioning_revokes_grants_the_login_passed_on(
    required_warehouse_dsn: str,
    isolated_null_fill_catalog: None,
) -> None:
    """Review of 4132931: a right the login handed on must not block rotation."""
    from airflow_dq_agent.adoption import (
        NULL_FILL_ROLE,
        provision_null_fill_apply_login,
        verify_null_fill_apply_identity,
    )

    _restricted, null_fill_dsn = _provision_null_fill_env(required_warehouse_dsn)
    owner = make_engine(required_warehouse_dsn)
    engines = [make_engine(null_fill_dsn)]
    function = "dq.admission_consumed(TEXT)"

    def _reader_can_execute() -> bool:
        with owner.connect() as conn:
            return bool(
                conn.execute(
                    text("SELECT has_function_privilege('dq_stray_reader', :fn, 'EXECUTE')"),
                    {"fn": function},
                ).scalar_one()
            )

    try:
        with owner.begin() as conn:
            conn.execute(text("CREATE ROLE dq_stray_reader NOLOGIN"))
            conn.execute(
                text(f"GRANT EXECUTE ON FUNCTION {function} TO {NULL_FILL_ROLE} WITH GRANT OPTION")
            )
            conn.execute(text(f"GRANT USAGE ON SCHEMA dq TO {NULL_FILL_ROLE} WITH GRANT OPTION"))
        with engines[0].begin() as conn:
            conn.execute(text(f"GRANT EXECUTE ON FUNCTION {function} TO dq_stray_reader"))
            conn.execute(text("GRANT USAGE ON SCHEMA dq TO dq_stray_reader"))
        assert _reader_can_execute() is True
        engines.append(make_engine(provision_null_fill_apply_login(required_warehouse_dsn)))
        verify_null_fill_apply_identity(engines[-1])
        assert _reader_can_execute() is False
    finally:
        with owner.begin() as conn:
            conn.execute(
                text(
                    "DO $$ BEGIN "
                    "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dq_stray_reader') THEN "
                    "DROP OWNED BY dq_stray_reader; DROP ROLE dq_stray_reader; "
                    "END IF; END $$"
                )
            )
        for engine in engines:
            engine.dispose()
        owner.dispose()
