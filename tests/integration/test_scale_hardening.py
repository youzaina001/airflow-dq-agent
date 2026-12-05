"""Real PostgreSQL integration tests for scale hardening: projection and bounded target sets."""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import event, text
from sqlalchemy.engine import Connection
from tests.settings_isolation import use_settings_without_dotenv

from airflow_dq_agent.agent import run_proposal_agent
from airflow_dq_agent.apply import apply_plan
from airflow_dq_agent.contracts.models import (
    CheckStatus,
    DecisionBinding,
    ExecutablePlanItem,
    HumanDecision,
)
from airflow_dq_agent.demo import seed_warehouse
from airflow_dq_agent.evals import evaluate_plan
from airflow_dq_agent.hitl import record_human_decision
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.planning.admission import create_apply_admission
from airflow_dq_agent.planning.review import build_approval_review
from airflow_dq_agent.planning.targets import PostgresTargetSetResolver
from airflow_dq_agent.quality import read_quality_suite, run_quality_suite
from airflow_dq_agent.quality.registry import CHECK_SPECS
from airflow_dq_agent.traces import PostgresAuditRepository, append_event, candidate_proposal_event
from airflow_dq_agent.traces.lineage import evaluation_event, plan_event, review_event
from airflow_dq_agent.warehouse.db import make_engine


@pytest.fixture(autouse=True)
def _ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)
    monkeypatch.setenv("LLM_MODE", "stub")


def _param_values(parameters: Any) -> list[Any]:
    if isinstance(parameters, dict):
        return list(parameters.values())
    if isinstance(parameters, (list, tuple)):
        return list(parameters)
    return [parameters]


@pytest.mark.integration
def test_postgres_projection_omits_extra_column_while_detecting_schema_drift(
    warehouse_dsn: str,
) -> None:
    seed_warehouse(warehouse_dsn)
    engine = make_engine(warehouse_dsn)
    statements: list[str] = []

    def capture_statement(
        _connection: Connection, _cursor: object, statement: str, *_rest: object
    ) -> None:
        statements.append(statement)

    try:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "ALTER TABLE warehouse.dim_customer "
                    "ADD COLUMN IF NOT EXISTS scale_extra_blob TEXT"
                )
            )
        event.listen(engine, "before_cursor_execute", capture_statement)
        report = read_quality_suite(engine)
    finally:
        if event.contains(engine, "before_cursor_execute", capture_statement):
            event.remove(engine, "before_cursor_execute", capture_statement)
        with engine.begin() as connection:
            connection.execute(
                text("ALTER TABLE warehouse.dim_customer DROP COLUMN IF EXISTS scale_extra_blob")
            )
        engine.dispose()
        seed_warehouse(warehouse_dsn)

    assert not any("SELECT *" in statement for statement in statements)
    customer_selects = [
        statement for statement in statements if 'FROM "warehouse"."dim_customer"' in statement
    ]
    assert customer_selects
    assert all("scale_extra_blob" not in statement for statement in customer_selects)
    assert all("shadow_segment" not in statement for statement in customer_selects)
    assert "scale_extra_blob" in report.observed_columns["dim_customer"]

    drift = report.get("dim_customer.schema_drift")
    assert drift is not None
    assert drift.status == CheckStatus.FAIL
    drifted_columns = {row["column"] for row in drift.sample_failures}
    assert {"shadow_segment", "scale_extra_blob"}.issubset(drifted_columns)


@pytest.mark.integration
def test_postgres_bounded_target_set_blocks_over_cap_and_apply_fails_closed_on_growth(
    warehouse_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    seed_warehouse(warehouse_dsn)
    for check_id in list(CHECK_SPECS):
        if check_id != "fact_orders.total_amount.completeness":
            monkeypatch.delitem(CHECK_SPECS, check_id)

    report = run_quality_suite(warehouse_dsn)
    failed = report.get("fact_orders.total_amount.completeness")
    assert failed is not None and failed.n_failed > 1
    exact_count = failed.n_failed

    proposal = run_proposal_agent(report).proposal
    assert report.audit_event_id is not None
    candidate_audit_event = candidate_proposal_event(report, proposal, report.audit_event_id)
    append_event(candidate_audit_event)

    engine = make_engine(warehouse_dsn)
    captured: list[tuple[str, Any]] = []

    def capture_statement(
        _connection: Connection, _cursor: object, statement: str, parameters: Any, *_rest: object
    ) -> None:
        captured.append((statement, parameters))

    event.listen(engine, "before_cursor_execute", capture_statement)
    try:
        over_cap_plan = compile_remediation_plan(
            report,
            proposal,
            target_sets=PostgresTargetSetResolver(engine=engine, max_target_rows=1),
        )
        assert over_cap_plan.blocked is True
        assert over_cap_plan.blocked_reasons == [
            "remediation target set exceeded configured row safety cap"
        ]
        target_queries = [
            (sql, params)
            for sql, params in captured
            if 'FROM "warehouse"."fact_orders"' in sql and "LIMIT" in sql
        ]
        assert target_queries
        assert all(2 in _param_values(params) for _, params in target_queries)

        captured.clear()
        plan = compile_remediation_plan(
            report,
            proposal,
            target_sets=PostgresTargetSetResolver(engine=engine, max_target_rows=exact_count),
        )
        assert plan.blocked is False
        executable_items = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]
        assert len(executable_items) == 1
        assert executable_items[0].target_set.count == exact_count

        plan_audit_event = plan_event(plan, candidate_audit_event)
        append_event(plan_audit_event)
        evaluation = evaluate_plan(plan)
        assert evaluation.passed is True
        evaluation_audit_event = evaluation_event(plan, evaluation, plan_audit_event)
        append_event(evaluation_audit_event)
        evaluation = evaluation.model_copy(
            update={"audit_event_id": evaluation_audit_event.event_id}
        )
        review = build_approval_review(plan, evaluation)
        review_audit_event = review_event(review, evaluation, evaluation_audit_event)
        append_event(review_audit_event, dsn=warehouse_dsn, mirror_postgres=True)

        decision = HumanDecision(
            decision="Approve",
            actor="integration-test",
            note="Approve bounded target set before post-compile warehouse growth.",
            review_fingerprint=review.fingerprint,
        )
        audited_decision = record_human_decision(
            decision,
            approver_ids={"integration-test"},
            quality_run_id=report.run_id,
            predecessor=review_audit_event,
            persist=lambda ev: append_event(ev, dsn=warehouse_dsn, mirror_postgres=True),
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
            audited_decision,
            report=report,
            audit_repository=PostgresAuditRepository(warehouse_dsn),
        )

        # Simulate warehouse target growth after plan compilation and admission.
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO warehouse.fact_orders "
                    "(order_id, customer_sk, order_ts, status, total_amount, currency) "
                    "VALUES (99001, 1, NOW(), 'placed', NULL, 'USD')"
                )
            )

        captured.clear()
        with pytest.raises(PermissionError, match="controlled target set changed"):
            apply_plan(
                plan,
                evaluation,
                admission,
                report=report,
                dry_run=True,
                engine=engine,
                run_id="scale-hardening-dry-run",
            )
        dry_run_queries = [
            (sql, params)
            for sql, params in captured
            if 'FROM "warehouse"."fact_orders"' in sql and "LIMIT" in sql
        ]
        assert dry_run_queries
        assert all((exact_count + 1) in _param_values(params) for _, params in dry_run_queries)

        captured.clear()
        with pytest.raises(PermissionError, match="controlled target set changed"):
            apply_plan(
                plan,
                evaluation,
                admission,
                report=report,
                dry_run=False,
                engine=engine,
                run_id="scale-hardening-apply",
            )

        apply_target_queries = [
            (sql, params)
            for sql, params in captured
            if 'FROM "warehouse"."fact_orders"' in sql and "LIMIT" in sql
        ]
        assert apply_target_queries
        assert all((exact_count + 1) in _param_values(params) for _, params in apply_target_queries)

        with engine.connect() as connection:
            quarantined = connection.execute(
                text(
                    "SELECT count(*) FROM dq.quarantine_rows WHERE run_id = 'scale-hardening-apply'"
                )
            ).scalar_one()
        assert quarantined == 0
    finally:
        if event.contains(engine, "before_cursor_execute", capture_statement):
            event.remove(engine, "before_cursor_execute", capture_statement)
        engine.dispose()
        seed_warehouse(warehouse_dsn)
