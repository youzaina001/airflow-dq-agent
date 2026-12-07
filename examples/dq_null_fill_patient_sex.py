"""Opted-in governed null_fill DAG: warehouse.dim_patient.sex in-place source UPDATE.

Copy this file into `dags/` only when opting into governed source UPDATEs for
`warehouse.dim_patient.sex` (setting NULL values to fixed typed value `'U'`).
Do not load this DAG in the same process registry as `dags/dq_daily.py` (`register_demo()`).
This action modifies source rows in place and is not reversible with automatic undo.

Safe defaults remain LLM_MODE=stub and APPLY_MODE=off. Set APPLY_MODE=hitl,
TRACE_POSTGRES=true, READ_DSN, AUDIT_DSN, and a separate least-privilege APPLY_DSN
from `provision_null_fill_apply_login` (granting only column-level SELECT on
`patient_sk, sex` and UPDATE on `sex`). The apply task fails without retrying
unless APPLY_DSN connects as `dq_null_fill_apply_login` with no wider privileges;
it never falls back to WAREHOUSE_DSN. Default quarantine-only `dq_apply_login`
cannot execute source UPDATEs.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from typing import Any

from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import dag, task
from sqlalchemy.exc import SQLAlchemyError

from airflow_dq_agent.adoption import (
    NullFillCredentialError,
    register_null_fill_patient_sex,
    verify_null_fill_apply_identity,
)
from airflow_dq_agent.agent import run_proposal_agent, safe_proposal_for_xcom
from airflow_dq_agent.airflow_hitl import AuditedApprovalOperator
from airflow_dq_agent.apply import apply_plan
from airflow_dq_agent.config import get_settings
from airflow_dq_agent.contracts import (
    ApplyAdmission,
    EvalReport,
    HumanDecision,
    Proposal,
    QualitySuiteReport,
    RemediationPlan,
)
from airflow_dq_agent.evals import evaluate_proposal
from airflow_dq_agent.planning.admission import create_apply_admission
from airflow_dq_agent.planning.integrity import verify_report_integrity
from airflow_dq_agent.planning.preparation import CandidateEvaluationFailed, prepare_plan_review
from airflow_dq_agent.planning.targets import PostgresTargetSetResolver
from airflow_dq_agent.quality import read_quality_suite, sample_free_report
from airflow_dq_agent.traces import (
    PostgresAuditRepository,
    audit_trail_for_settings,
    candidate_proposal_event,
)
from airflow_dq_agent.warehouse.db import (
    WarehouseBinding,
    make_engine,
    raise_read_connection_failed,
)

settings = get_settings()
if settings.registry_path is None:
    register_null_fill_patient_sex()
if settings.apply_mode == "hitl" and not settings.hitl_approver_id_set:
    raise RuntimeError("APPLY_MODE=hitl requires at least one HITL_APPROVER_IDS identity")

# Pinned apache-airflow-providers-standard==1.22.0; DQ_HITL_TIMEOUT_SECONDS sets execution_timeout.
_HITL_TIMEOUT = timedelta(seconds=int(os.environ.get("DQ_HITL_TIMEOUT_SECONDS", "86400")))


@dag(
    dag_id="dq_null_fill_patient_sex",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    is_paused_upon_creation=True,
    tags=["data-quality", "governed-ai", "null-fill-example"],
)
def dq_null_fill_patient_sex() -> None:
    @task
    def run_suite_task() -> dict[str, Any]:
        # XCom is durable storage: only IDs, counts, messages, and observed columns cross here.
        try:
            read_engine = make_engine(settings.read_dsn or settings.warehouse_dsn)
        except (SQLAlchemyError, ValueError):
            raise_read_connection_failed()
        try:
            report = read_quality_suite(read_engine)
        finally:
            read_engine.dispose()
        recorded = audit_trail_for_settings(settings).record_report(report).report
        return sample_free_report(recorded)

    @task
    def propose_task(report_data: dict[str, Any]) -> dict[str, Any]:
        report = QualitySuiteReport.model_validate(report_data)
        verify_report_integrity(report, refusing="proposal")
        return safe_proposal_for_xcom(report, run_proposal_agent(report).proposal)

    @task
    def audit_candidate_task(
        report_data: dict[str, Any], proposal_data: dict[str, Any]
    ) -> dict[str, Any]:
        report = QualitySuiteReport.model_validate(report_data)
        proposal = Proposal.model_validate(proposal_data)
        verify_report_integrity(report, refusing="candidate audit")
        if report.audit_event_id is None:
            raise RuntimeError("quality report has no persisted audit root")
        event = candidate_proposal_event(report, proposal, report.audit_event_id)
        audit_trail_for_settings(settings).append(event)
        candidate_evaluation = evaluate_proposal(report, proposal)
        return {
            "proposal": proposal.model_dump(mode="json"),
            "candidate_event_id": event.event_id,
            "candidate_evaluation": candidate_evaluation.model_dump(mode="json"),
        }

    @task
    def prepare_plan_task(
        report_data: dict[str, Any], candidate_data: dict[str, Any]
    ) -> dict[str, Any]:
        report = QualitySuiteReport.model_validate(report_data)
        proposal = Proposal.model_validate(candidate_data["proposal"])
        candidate_evaluation = EvalReport.model_validate(candidate_data["candidate_evaluation"])
        try:
            read_engine = make_engine(settings.read_dsn or settings.warehouse_dsn)
        except (SQLAlchemyError, ValueError):
            raise_read_connection_failed()
        try:
            trail = audit_trail_for_settings(settings)
            return prepare_plan_review(
                report,
                proposal,
                candidate_evaluation=candidate_evaluation,
                candidate_event_id=str(candidate_data["candidate_event_id"]),
                target_sets=PostgresTargetSetResolver(
                    binding=WarehouseBinding(read_engine),
                    max_target_rows=settings.max_target_rows,
                ),
                persist=trail.append,
                ttl=settings.apply_admission_ttl,
            )
        except CandidateEvaluationFailed as exc:
            raise AirflowSkipException(str(exc)) from exc
        finally:
            read_engine.dispose()

    report = run_suite_task()
    proposal = propose_task(report)
    candidate = audit_candidate_task(report, proposal)
    evaluated = prepare_plan_task(report, candidate)

    @task
    def require_approval(evaluation_data: dict[str, Any]) -> None:
        if settings.apply_mode != "hitl":
            raise AirflowSkipException("APPLY_MODE=off does not request human approval")
        plan = RemediationPlan.model_validate(evaluation_data["plan"])
        evaluation = EvalReport.model_validate(evaluation_data["evaluation"])
        if plan.blocked or not evaluation.passed or not plan.items:
            raise AirflowSkipException("No passing executable remediation plan requires approval")

    @task
    def admit_apply_task(
        report_data: dict[str, Any],
        evaluation_data: dict[str, Any],
        decision_data: dict[str, Any],
    ) -> dict[str, Any]:
        if settings.apply_mode != "hitl":
            raise AirflowSkipException("APPLY_MODE=off refuses apply admission")
        # Honest Reject/Timeout skip the apply branch; in hitl mode invalid decisions fail loudly.
        report = QualitySuiteReport.model_validate(report_data)
        plan = RemediationPlan.model_validate(evaluation_data["plan"])
        evaluation = EvalReport.model_validate(evaluation_data["evaluation"])
        parsed_decision = HumanDecision.model_validate(decision_data)
        if parsed_decision.decision in {"Reject", "Timeout"}:
            raise AirflowSkipException("HITL did not approve this remediation plan")
        audit_engine = make_engine(settings.audit_dsn or settings.warehouse_dsn)
        try:
            return create_apply_admission(
                plan,
                evaluation,
                parsed_decision,
                report=report,
                ttl=settings.apply_admission_ttl,
                audit_repository=PostgresAuditRepository(engine=audit_engine),
            ).model_dump(mode="json")
        finally:
            audit_engine.dispose()

    @task(retries=2, retry_delay=timedelta(seconds=5))
    def apply_after_admission_task(
        report_data: dict[str, Any],
        evaluation_data: dict[str, Any],
        admission_data: dict[str, Any],
    ) -> dict[str, Any]:
        if settings.apply_mode != "hitl":
            raise AirflowSkipException("APPLY_MODE=off refuses mutation")
        # Source UPDATEs run only as the dedicated login; never fall back to WAREHOUSE_DSN.
        if not settings.apply_dsn:
            raise AirflowFailException(
                "null_fill requires APPLY_DSN from provision_null_fill_apply_login"
            )
        apply_engine = make_engine(settings.apply_dsn)
        try:
            try:
                verify_null_fill_apply_identity(apply_engine)
            except NullFillCredentialError as exc:
                raise AirflowFailException(str(exc)) from None
            report = QualitySuiteReport.model_validate(report_data)
            plan = RemediationPlan.model_validate(evaluation_data["plan"])
            evaluation = EvalReport.model_validate(evaluation_data["evaluation"])
            admission = ApplyAdmission.model_validate(admission_data)
            result = apply_plan(
                plan,
                evaluation,
                apply_admission=admission,
                report=report,
                binding=WarehouseBinding(apply_engine),
            )
        finally:
            apply_engine.dispose()
        return result.model_dump(mode="json")

    approval_gate = require_approval(evaluated)
    approval = AuditedApprovalOperator(
        task_id="approve_remediation_plan",
        subject="Approve governed DQ null_fill source UPDATE plan",
        body="{{ ti.xcom_pull(task_ids='prepare_plan_task')['approval_review_body'] }}",
        quality_run_id="{{ ti.xcom_pull(task_ids='run_suite_task')['run_id'] }}",
        predecessor_event_id=(
            "{{ ti.xcom_pull(task_ids='prepare_plan_task')['review_event_id'] }}"
        ),
        plan_id="{{ ti.xcom_pull(task_ids='prepare_plan_task')['plan']['plan_id'] }}",
        plan_fingerprint=(
            "{{ ti.xcom_pull(task_ids='prepare_plan_task')['plan']['fingerprint'] }}"
        ),
        review_fingerprint=(
            "{{ ti.xcom_pull(task_ids='prepare_plan_task')['approval_review']['fingerprint'] }}"
        ),
        evaluation_id=(
            "{{ ti.xcom_pull(task_ids='prepare_plan_task')['evaluation']['evaluation_id'] }}"
        ),
        evaluation_fingerprint=(
            "{{ ti.xcom_pull(task_ids='prepare_plan_task')['evaluation']['fingerprint'] }}"
        ),
        approver_ids=settings.hitl_approver_id_set,
        audit_dsn=settings.audit_dsn,
        defaults="Reject",
        fail_on_reject=False,
        params={
            "approval_note": {
                "type": "string",
                "title": "Approval note",
                "minLength": 1,
            }
        },
        execution_timeout=_HITL_TIMEOUT,
    )
    approval_gate >> approval
    admission = admit_apply_task(report, evaluated, approval.output)
    apply_after_admission_task(report, evaluated, admission)


if settings.registry_path is None:
    dq_null_fill_patient_sex()
