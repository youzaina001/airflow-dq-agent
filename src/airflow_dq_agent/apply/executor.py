"""Transactional execution of already evaluated and human-approved renderings."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import datetime
from typing import NamedTuple, Protocol
from uuid import uuid4

from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import IntegrityError

from airflow_dq_agent.action_definitions import (
    RenderedStep,
    get_governed_action,
)
from airflow_dq_agent.config import get_settings
from airflow_dq_agent.contracts.fingerprints import canonical_fingerprint
from airflow_dq_agent.contracts.models import (
    AppliedStepEvidence,
    ApplyAdmission,
    AuditEvent,
    EvalReport,
    ExecutablePlanItem,
    QualitySuiteReport,
    RemediationPlan,
)
from airflow_dq_agent.planning.admission import (
    AdmissionConsumedError,
    CommittedApplyRecord,
    admitted_transaction,
)
from airflow_dq_agent.planning.authorization import authorize_apply, authorize_dry_run
from airflow_dq_agent.planning.integrity import verify_executable_params, verify_plan_integrity
from airflow_dq_agent.planning.targets import (
    PostgresTargetSetResolver,
    TargetSetLimitExceededError,
    TargetSetRechecker,
)
from airflow_dq_agent.traces.lineage import apply_result_event
from airflow_dq_agent.traces.writer import JsonlAuditSink, LineageAppender, append_event
from airflow_dq_agent.warehouse.db import WarehouseBinding, make_engine

logger = logging.getLogger(__name__)


class _AuditEventSink(Protocol):
    def append(self, event: AuditEvent) -> None: ...


class _ApplyOutcome(NamedTuple):
    result: ApplyResult
    event: AuditEvent | None


class _SettingsLineage:
    """The default Audit Lineage appender: the module level `append_event`, built from settings."""

    def append(self, event: AuditEvent) -> object:
        return append_event(event)


class AppliedStep(BaseModel):
    rendered: RenderedStep
    estimated_rows: int | None = None
    rowcount: int | None = None


class ApplyResult(BaseModel):
    apply_result_id: str = Field(default_factory=lambda: uuid4().hex)
    fingerprint: str | None = None
    audit_event_id: str | None = None
    run_id: str
    dry_run: bool
    plan_id: str | None = None
    admission_id: str | None = None
    steps: list[AppliedStep] = Field(default_factory=list)


def _require_one_warehouse_source(
    entry_point: str,
    *,
    binding: WarehouseBinding | None,
    engine: Engine | None,
    dsn: str | None,
) -> None:
    if sum(value is not None for value in (binding, engine, dsn)) > 1:
        raise ValueError(f"{entry_point} accepts one of binding, engine, or dsn")


def _resolve_binding(
    *,
    binding: WarehouseBinding | None,
    engine: Engine | None,
    dsn: str | None,
) -> WarehouseBinding:
    if binding is not None:
        return binding
    if engine is not None:
        return WarehouseBinding(engine)
    return WarehouseBinding(make_engine(dsn or get_settings().apply_dsn))


def _require_warehouse_environment(
    plan: RemediationPlan,
    *,
    binding: WarehouseBinding,
    refusing: str,
    admission: ApplyAdmission | None = None,
) -> None:
    connected = binding.environment_id
    if connected != plan.warehouse_environment_id or (
        admission is not None and connected != admission.warehouse_environment_id
    ):
        raise PermissionError(
            f"Refusing {refusing}: {refusing} connection is a different warehouse/environment"
        )


def _rebuild_committed_result(
    record: CommittedApplyRecord,
    *,
    plan: RemediationPlan,
    admission: ApplyAdmission,
) -> ApplyResult:
    """Verify a committed apply record against the supplied payloads and rebuild ApplyResult.

    A payload that does not bind the committed evidence is refused instead of being silently
    accepted.
    """
    body = record.event_body

    def _refuse(detail: str) -> PermissionError:
        return PermissionError(
            "Refusing apply recovery: committed result does not bind the "
            f"supplied payloads ({detail})"
        )

    if not isinstance(body, dict):
        raise _refuse("event body is not an object")
    if record.plan_id != plan.plan_id:
        raise _refuse("apply log plan_id does not match")
    bound = {
        "kind": "apply_succeeded",
        "quality_run_id": plan.quality_run_id,
        "plan_id": plan.plan_id,
        "plan_fingerprint": plan.fingerprint,
        "policy_fingerprint": admission.policy_fingerprint,
        "evaluation_id": admission.evaluation_id,
        "evaluation_fingerprint": admission.evaluation_fingerprint,
        "decision_id": admission.decision_id,
    }
    for key, wanted in bound.items():
        if body.get(key) != wanted:
            raise _refuse(f"{key} does not match")
    recorded_steps = body.get("apply_steps")
    executable = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]
    if not isinstance(recorded_steps, list) or len(recorded_steps) != len(executable):
        raise _refuse("apply step evidence does not match the supplied plan")
    steps: list[AppliedStep] = []
    for item, entry in zip(executable, recorded_steps, strict=True):
        if not isinstance(entry, dict):
            raise _refuse("apply step evidence is malformed")
        if entry.get("action_id") != item.action_id or entry.get("table") != item.table:
            raise _refuse("apply step evidence does not match the supplied plan")
        action = get_governed_action(item.action_id)
        rendered = action.render(table=item.table, params=item.params, run_id=record.run_id)
        estimated = entry.get("estimated_rows")
        rowcount = entry.get("rowcount")
        steps.append(
            AppliedStep(
                rendered=rendered,
                estimated_rows=estimated if isinstance(estimated, int) else None,
                rowcount=rowcount if isinstance(rowcount, int) else None,
            )
        )
    recomputed = _result_fingerprint(plan, admission, record.run_id, False, steps)
    if recomputed != body.get("apply_result_fingerprint"):
        raise _refuse("result fingerprint does not match the committed evidence")
    result_id = body.get("apply_result_id")
    event_id = body.get("event_id")
    if not isinstance(result_id, str) or not result_id:
        raise _refuse("apply result id is missing")
    if not isinstance(event_id, str) or not event_id:
        raise _refuse("audit event id is missing")
    return ApplyResult(
        apply_result_id=result_id,
        fingerprint=recomputed,
        audit_event_id=event_id,
        run_id=record.run_id,
        dry_run=False,
        plan_id=plan.plan_id,
        admission_id=admission.admission_id,
        steps=steps,
    )


def _result_fingerprint(
    plan: RemediationPlan,
    admission: ApplyAdmission | None,
    run_id: str,
    dry_run: bool,
    steps: list[AppliedStep],
) -> str:
    return canonical_fingerprint(
        {
            "quality_run_id": plan.quality_run_id,
            "plan_fingerprint": plan.fingerprint,
            "admission_fingerprint": admission.fingerprint if admission else None,
            "run_id": run_id,
            "dry_run": dry_run,
            "steps": [
                {
                    "action_id": step.rendered.action_id,
                    "table": step.rendered.table,
                    "estimated_rows": step.estimated_rows,
                    "rowcount": step.rowcount,
                }
                for step in steps
            ],
        }
    )


def _record_apply_result_params(
    *,
    event: AuditEvent,
    result: ApplyResult,
    plan: RemediationPlan,
    admission: ApplyAdmission,
) -> dict[str, object]:
    """Assemble `dq.record_apply_result` SQL parameters before arming the final deadline."""
    target_count = sum(
        item.target_set.count for item in plan.items if isinstance(item, ExecutablePlanItem)
    )
    target_fingerprint = canonical_fingerprint(
        [item.target_set.fingerprint for item in plan.items if isinstance(item, ExecutablePlanItem)]
    )
    rowcounts = [step.rowcount for step in result.steps if step.rowcount is not None]
    return {
        "event_id": event.event_id,
        "kind": event.kind,
        "body": json.dumps(event.model_dump(mode="json"), sort_keys=True, separators=(",", ":")),
        "run_id": result.run_id,
        "plan_id": plan.plan_id,
        "admission_id": admission.admission_id,
        "item_id": "whole-plan",
        "action_id": "whole_plan",
        "table_name": "multiple",
        "target_count": target_count,
        "target_fingerprint": target_fingerprint,
        "rowcount": sum(rowcounts) if rowcounts else None,
    }


def _record_apply_result(
    connection: Connection,
    *,
    params: dict[str, object],
) -> None:
    connection.execute(
        text(
            "SELECT dq.record_apply_result("
            ":event_id, :kind, CAST(:body AS jsonb), :run_id, :plan_id, :admission_id, "
            ":item_id, :action_id, :table_name, :target_count, :target_fingerprint, :rowcount)"
        ),
        params,
    )


def _emit_apply_failed(
    plan: RemediationPlan,
    evaluation: EvalReport,
    admission: ApplyAdmission | None,
    *,
    result: ApplyResult,
    resolved_run_id: str,
    dry_run: bool,
    trail: LineageAppender,
) -> None:
    failure = apply_result_event(
        plan,
        evaluation,
        admission,
        result_id=result.apply_result_id,
        result_fingerprint=_result_fingerprint(
            plan, admission, resolved_run_id, dry_run, result.steps
        ),
        dry_run=dry_run,
        reasons=["controlled apply failed before a result could be admitted"],
        failed=True,
    )
    trail.append(failure)


def _export_supplementary_apply_event(sink: _AuditEventSink, event: AuditEvent) -> None:
    try:
        sink.append(event)
    except Exception as exc:
        # After commit; re-raising would invite Airflow to retry a mutation.
        logger.warning(
            "supplementary jsonl export failed after committed apply event_id=%s kind=%s error=%s",
            event.event_id,
            event.kind,
            type(exc).__name__,
        )


_TARGET_SET_DRIFT = "Refusing apply: controlled target set changed after plan compilation"


def _recheck_targets(
    resolver: TargetSetRechecker,
    connection: Connection,
    executable: list[ExecutablePlanItem],
) -> None:
    """Refuse unless every controlled target set still equals the one the plan was built on."""
    for item in executable:
        try:
            actual_targets = resolver.recheck(connection, item)
        except TargetSetLimitExceededError as exc:
            raise PermissionError(_TARGET_SET_DRIFT) from exc
        if actual_targets != item.target_set:
            raise PermissionError(_TARGET_SET_DRIFT)


def _step_evidence(steps: list[AppliedStep]) -> list[AppliedStepEvidence]:
    return [
        AppliedStepEvidence(
            action_id=step.rendered.action_id,
            table=step.rendered.table,
            estimated_rows=step.estimated_rows,
            rowcount=step.rowcount,
        )
        for step in steps
    ]


def dry_run_plan(
    plan: RemediationPlan,
    evaluation: EvalReport,
    *,
    report: QualitySuiteReport,
    binding: WarehouseBinding | None = None,
    engine: Engine | None = None,
    dsn: str | None = None,
    run_id: str | None = None,
    resolver: TargetSetRechecker | None = None,
    audit_trail: LineageAppender | None = None,
) -> ApplyResult:
    """Preview a plan in a read only transaction: recheck the targets, render, mutate nothing.

    A dry run needs no admission. It is authorized by the evaluation alone, and its `dry_run`
    event follows the evaluation's own audit event. The event is appended to `audit_trail` after
    the transaction has committed, so a failing append surfaces as itself and is never reported
    as a second `apply_failed` event. `resolver` and `audit_trail` default as in `apply_plan`.
    """
    _require_one_warehouse_source("dry_run_plan", binding=binding, engine=engine, dsn=dsn)
    authorize_dry_run(plan, evaluation, report=report)
    resolved_binding = _resolve_binding(binding=binding, engine=engine, dsn=dsn)
    _require_warehouse_environment(plan, binding=resolved_binding, refusing="dry run")
    resolved_run_id = run_id or uuid4().hex
    executable = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]
    target_resolver: TargetSetRechecker = (
        resolver if resolver is not None else PostgresTargetSetResolver(binding=resolved_binding)
    )
    trail: LineageAppender = audit_trail if audit_trail is not None else _SettingsLineage()
    result = ApplyResult(run_id=resolved_run_id, dry_run=True, plan_id=plan.plan_id)
    try:
        with resolved_binding.engine.begin() as connection:
            # Freeze the target snapshot before re-checking controlled predicates.
            connection.execute(text("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"))
            connection.execute(text("SET TRANSACTION READ ONLY"))
            _recheck_targets(target_resolver, connection, executable)
            verify_plan_integrity(plan, refusing="dry run")
            verify_executable_params(plan, report=report, refusing="dry run")
            for item in executable:
                rendered = get_governed_action(item.action_id).render(
                    table=item.table, params=item.params, run_id=resolved_run_id
                )
                result.steps.append(
                    AppliedStep(rendered=rendered, estimated_rows=item.target_set.count)
                )
            result.fingerprint = _result_fingerprint(
                plan, None, resolved_run_id, True, result.steps
            )
            event = apply_result_event(
                plan,
                evaluation,
                None,
                result_id=result.apply_result_id,
                result_fingerprint=result.fingerprint,
                dry_run=True,
                apply_steps=_step_evidence(result.steps),
            )
            result.audit_event_id = event.event_id
    except Exception:
        _emit_apply_failed(
            plan,
            evaluation,
            None,
            result=result,
            resolved_run_id=resolved_run_id,
            dry_run=True,
            trail=trail,
        )
        raise
    trail.append(event)
    return result


def apply_plan(
    plan: RemediationPlan,
    evaluation: EvalReport,
    *,
    apply_admission: ApplyAdmission,
    report: QualitySuiteReport,
    binding: WarehouseBinding | None = None,
    engine: Engine | None = None,
    dsn: str | None = None,
    run_id: str | None = None,
    audit_sink: _AuditEventSink | None = None,
    resolver: TargetSetRechecker | None = None,
    audit_trail: LineageAppender | None = None,
    clock: Callable[[], datetime] | None = None,
) -> ApplyResult:
    """Recheck a whole-plan admission, lock targets, and mutate only matching rows.

    The apply path requires a keyword-only `apply_admission` and never accepts a candidate
    proposal. It validates the immutable admission first, then recomputes each controlled target
    set in the same database transaction that performs all mutation statements. Both entry-time
    checks and in-transaction deadline arming read `clock` (never a static pre-transaction `now`
    timestamp), and time spent arming PostgreSQL timeouts is rechecked before starting each
    guarded statement.

    `resolver` rechecks target sets and defaults to a PostgreSQL resolver over the resolved
    binding. `audit_trail` receives the authoritative lineage event written outside the apply
    transaction (`apply_failed`) and defaults to the settings audit trail. `audit_sink`
    receives only the supplementary export after a committed apply.
    """
    _require_one_warehouse_source("apply_plan", binding=binding, engine=engine, dsn=dsn)
    authorize_apply(plan, evaluation, apply_admission, report=report)
    resolved_binding = _resolve_binding(binding=binding, engine=engine, dsn=dsn)
    _require_warehouse_environment(
        plan, admission=apply_admission, binding=resolved_binding, refusing="apply"
    )
    resolved_run_id = run_id or uuid4().hex
    executable = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]
    target_resolver: TargetSetRechecker = (
        resolver if resolver is not None else PostgresTargetSetResolver(binding=resolved_binding)
    )
    trail: LineageAppender = audit_trail if audit_trail is not None else _SettingsLineage()
    result = ApplyResult(
        run_id=resolved_run_id,
        dry_run=False,
        plan_id=plan.plan_id,
        admission_id=apply_admission.admission_id,
    )

    def _run_apply_body(
        connection: Connection,
        arm_deadline: Callable[[], None],
    ) -> _ApplyOutcome:
        _recheck_targets(target_resolver, connection, executable)
        verify_plan_integrity(plan, refusing="apply")
        verify_executable_params(plan, report=report, refusing="apply")
        for item in executable:
            action = get_governed_action(item.action_id)
            rendered = action.render(table=item.table, params=item.params, run_id=resolved_run_id)
            arm_deadline()
            rowcount: int | None = 0
            if action.mutates:
                mutation = connection.execute(text(rendered.sql), rendered.params)
                rowcount = int(mutation.rowcount) if mutation.rowcount is not None else None
            result.steps.append(
                AppliedStep(
                    rendered=rendered, estimated_rows=item.target_set.count, rowcount=rowcount
                )
            )
        result.fingerprint = _result_fingerprint(
            plan, apply_admission, resolved_run_id, False, result.steps
        )
        event = apply_result_event(
            plan,
            evaluation,
            apply_admission,
            result_id=result.apply_result_id,
            result_fingerprint=result.fingerprint,
            dry_run=False,
            apply_steps=_step_evidence(result.steps),
        )
        result.audit_event_id = event.event_id
        record_params = _record_apply_result_params(
            event=event,
            result=result,
            plan=plan,
            admission=apply_admission,
        )
        arm_deadline()
        try:
            _record_apply_result(connection, params=record_params)
        except IntegrityError as exc:
            raise AdmissionConsumedError(
                "Refusing apply: apply admission has already been consumed"
            ) from exc
        return _ApplyOutcome(result=result, event=event)

    outcome = admitted_transaction(
        resolved_binding.engine,
        apply_admission,
        authorize=lambda: authorize_apply(plan, evaluation, apply_admission, report=report),
        run=_run_apply_body,
        recover=lambda record: _ApplyOutcome(
            result=_rebuild_committed_result(record, plan=plan, admission=apply_admission),
            event=None,
        ),
        on_failure=lambda: _emit_apply_failed(
            plan,
            evaluation,
            apply_admission,
            result=result,
            resolved_run_id=resolved_run_id,
            dry_run=False,
            trail=trail,
        ),
        clock=clock,
    )
    if outcome.event is not None:
        sink: _AuditEventSink = audit_sink if audit_sink is not None else JsonlAuditSink()
        _export_supplementary_apply_event(sink, outcome.event)
    return outcome.result
