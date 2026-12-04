"""Transactional execution of already evaluated and human-approved renderings."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Protocol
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
from airflow_dq_agent.planning.admission import AdmissionExpiredError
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


class _AdmissionConsumed(PermissionError):
    """Raised in-transaction when the admission already carries a committed result."""


def _is_serialization_failure(exc: BaseException) -> bool:
    """Detect a SQLSTATE 40001 abort: the txn rolled back, commit fate unknown."""
    return getattr(getattr(exc, "orig", None), "sqlstate", None) == "40001"


class _AuditEventSink(Protocol):
    def append(self, event: AuditEvent) -> None: ...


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


def _require_apply_warehouse_environment(
    plan: RemediationPlan,
    admission: ApplyAdmission,
    *,
    binding: WarehouseBinding,
) -> None:
    applied = binding.environment_id
    if applied != plan.warehouse_environment_id or applied != admission.warehouse_environment_id:
        raise PermissionError(
            "Refusing apply: apply connection is a different warehouse/environment"
        )


def _refuse_consumed_admission(connection: Connection, admission: ApplyAdmission) -> None:
    consumed = connection.execute(
        text("SELECT dq.admission_consumed(:admission_id)"),
        {"admission_id": admission.admission_id},
    ).scalar()
    if consumed:
        raise _AdmissionConsumed("Refusing apply: apply admission has already been consumed")


def _recover_committed_result(
    database: Engine,
    *,
    plan: RemediationPlan,
    evaluation: EvalReport,
    admission: ApplyAdmission,
) -> ApplyResult | None:
    """Return the already committed result for this admission, without mutating.

    Deliberately read-only: a repeated or expired call may report the committed
    outcome, but the lookup never authorizes a new mutation and never mints
    fresh authority.  A payload that does not bind the committed evidence is
    refused instead of being silently accepted.
    """
    with database.begin() as connection:
        connection.execute(text("SET TRANSACTION READ ONLY"))
        row = connection.execute(
            text(
                "SELECT run_id, plan_id, target_count, rowcount, event_body "
                "FROM dq.committed_apply_result(:admission_id)"
            ),
            {"admission_id": admission.admission_id},
        ).first()
    if row is None:
        return None
    run_id, apply_log_plan_id, _target_count, _rowcount_total, event_body = row
    body = json.loads(event_body) if isinstance(event_body, (str, bytes)) else event_body

    def _refuse(detail: str) -> PermissionError:
        return PermissionError(
            "Refusing apply recovery: committed result does not bind the "
            f"supplied payloads ({detail})"
        )

    if not isinstance(body, dict):
        raise _refuse("event body is not an object")
    if apply_log_plan_id != plan.plan_id:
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
        rendered = action.render(table=item.table, params=item.params, run_id=str(run_id))
        estimated = entry.get("estimated_rows")
        rowcount = entry.get("rowcount")
        steps.append(
            AppliedStep(
                rendered=rendered,
                estimated_rows=estimated if isinstance(estimated, int) else None,
                rowcount=rowcount if isinstance(rowcount, int) else None,
            )
        )
    recomputed = _result_fingerprint(plan, admission, str(run_id), False, steps)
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
        run_id=str(run_id),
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


def _set_controlled_transaction_mode(connection: Connection, *, dry_run: bool) -> None:
    """Freeze the target snapshot before locking/re-rendering controlled predicates.

    The target summary deliberately never retains raw primary keys.  Serializable
    isolation therefore makes the subsequent controlled DML observe the same target
    snapshot that was fingerprinted and locked; a conflicting phantom causes the
    whole transaction to abort rather than expanding the approved target set.
    """
    connection.execute(text("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"))
    if dry_run:
        connection.execute(text("SET TRANSACTION READ ONLY"))


def _record_apply_result(
    connection: Connection,
    *,
    event: AuditEvent,
    result: ApplyResult,
    plan: RemediationPlan,
    admission: ApplyAdmission,
) -> None:
    target_count = sum(
        item.target_set.count for item in plan.items if isinstance(item, ExecutablePlanItem)
    )
    target_fingerprint = canonical_fingerprint(
        [item.target_set.fingerprint for item in plan.items if isinstance(item, ExecutablePlanItem)]
    )
    rowcounts = [step.rowcount for step in result.steps if step.rowcount is not None]
    connection.execute(
        text(
            "SELECT dq.record_apply_result("
            ":event_id, :kind, CAST(:body AS jsonb), :run_id, :plan_id, :admission_id, "
            ":item_id, :action_id, :table_name, :target_count, :target_fingerprint, :rowcount)"
        ),
        {
            "event_id": event.event_id,
            "kind": event.kind,
            "body": json.dumps(
                event.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
            ),
            "run_id": result.run_id,
            "plan_id": plan.plan_id,
            "admission_id": admission.admission_id,
            "item_id": "whole-plan",
            "action_id": "whole_plan",
            "table_name": "multiple",
            "target_count": target_count,
            "target_fingerprint": target_fingerprint,
            "rowcount": sum(rowcounts) if rowcounts else None,
        },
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


def _read_apply_clock(
    clock: Callable[[], datetime] | None,
    now: datetime | None,
) -> datetime:
    if clock is not None:
        return clock()
    if now is not None:
        return now
    return datetime.now(UTC)


def _remaining_lifetime_ms(admission: ApplyAdmission, reading: datetime) -> int:
    """A spent admission must refuse; a zero timeout would disable the wait bound."""
    remaining_ms = int((admission.expires_at - reading).total_seconds() * 1000)
    if reading > admission.expires_at or remaining_ms <= 0:
        raise AdmissionExpiredError("Refusing apply: apply admission has expired")
    return remaining_ms


def _arm_admission_deadline(
    connection: Connection,
    admission: ApplyAdmission,
    *,
    clock: Callable[[], datetime] | None,
    now: datetime | None,
) -> None:
    """Bound the next statements by the admission's remaining lifetime, or refuse.

    Setting the timeouts takes time, so the clock is read again once they are in place: a
    statement must not start on an admission that expired while it was being armed.
    """
    remaining_ms = _remaining_lifetime_ms(admission, _read_apply_clock(clock, now))
    connection.execute(text(f"SET LOCAL statement_timeout = {remaining_ms}"))
    connection.execute(text(f"SET LOCAL lock_timeout = {remaining_ms}"))
    _remaining_lifetime_ms(admission, _read_apply_clock(clock, now))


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
    resolved_run_id = run_id or uuid4().hex
    executable = [item for item in plan.items if isinstance(item, ExecutablePlanItem)]
    target_resolver: TargetSetRechecker = (
        resolver if resolver is not None else PostgresTargetSetResolver(binding=resolved_binding)
    )
    trail: LineageAppender = audit_trail if audit_trail is not None else _SettingsLineage()
    result = ApplyResult(run_id=resolved_run_id, dry_run=True, plan_id=plan.plan_id)
    try:
        with resolved_binding.engine.begin() as connection:
            _set_controlled_transaction_mode(connection, dry_run=True)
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
    admission: ApplyAdmission,
    *,
    report: QualitySuiteReport,
    binding: WarehouseBinding | None = None,
    engine: Engine | None = None,
    dsn: str | None = None,
    run_id: str | None = None,
    now: datetime | None = None,
    audit_sink: _AuditEventSink | None = None,
    resolver: TargetSetRechecker | None = None,
    audit_trail: LineageAppender | None = None,
    clock: Callable[[], datetime] | None = None,
) -> ApplyResult:
    """Recheck a whole-plan admission, lock targets, and mutate only matching rows.

    The apply path never accepts a candidate proposal.  It validates the immutable
    admission first, then recomputes each controlled target set in the same database
    transaction that performs all mutation statements.  A timestamp sampled before that
    transaction does not authorize a later write.

    `resolver` rechecks target sets and defaults to a PostgreSQL resolver over the resolved
    binding. `audit_trail` receives the authoritative lineage event written outside the apply
    transaction (`apply_failed`) and defaults to the settings audit trail. `audit_sink`
    receives only the supplementary export after a committed apply.
    """
    applied_at = _read_apply_clock(clock, now)
    _require_one_warehouse_source("apply_plan", binding=binding, engine=engine, dsn=dsn)
    authorize_apply(plan, evaluation, admission, report=report)
    resolved_binding = _resolve_binding(binding=binding, engine=engine, dsn=dsn)
    _require_apply_warehouse_environment(plan, admission, binding=resolved_binding)
    database = resolved_binding.engine
    if applied_at > admission.expires_at:
        try:
            recovered = _recover_committed_result(
                database, plan=plan, evaluation=evaluation, admission=admission
            )
        except Exception:
            logger.warning(
                "expired-admission recovery lookup failed; refusing the expired admission"
            )
            recovered = None
        if recovered is not None:
            return recovered
        raise AdmissionExpiredError("Refusing apply: apply admission has expired")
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
        admission_id=admission.admission_id,
    )
    sink: _AuditEventSink = audit_sink if audit_sink is not None else JsonlAuditSink()
    try:
        with database.begin() as connection:
            _set_controlled_transaction_mode(connection, dry_run=False)
            _arm_admission_deadline(connection, admission, clock=clock, now=now)
            authorize_apply(plan, evaluation, admission, report=report)
            _refuse_consumed_admission(connection, admission)
            _recheck_targets(target_resolver, connection, executable)
            verify_plan_integrity(plan, refusing="apply")
            verify_executable_params(plan, report=report, refusing="apply")
            for item in executable:
                action = get_governed_action(item.action_id)
                rendered = action.render(
                    table=item.table, params=item.params, run_id=resolved_run_id
                )
                _arm_admission_deadline(connection, admission, clock=clock, now=now)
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
                plan, admission, resolved_run_id, False, result.steps
            )
            event = apply_result_event(
                plan,
                evaluation,
                admission,
                result_id=result.apply_result_id,
                result_fingerprint=result.fingerprint,
                dry_run=False,
                apply_steps=_step_evidence(result.steps),
            )
            result.audit_event_id = event.event_id
            _arm_admission_deadline(connection, admission, clock=clock, now=now)
            try:
                _record_apply_result(
                    connection, event=event, result=result, plan=plan, admission=admission
                )
            except IntegrityError as exc:
                raise _AdmissionConsumed(
                    "Refusing apply: apply admission has already been consumed"
                ) from exc
    except _AdmissionConsumed as exc:
        recovered = _recover_committed_result(
            database, plan=plan, evaluation=evaluation, admission=admission
        )
        if recovered is not None:
            return recovered
        raise PermissionError(
            "Refusing apply: apply admission has already been consumed and its "
            "committed result could not be recovered"
        ) from exc
    except Exception as exc:
        if _is_serialization_failure(exc) or isinstance(exc, AdmissionExpiredError):
            recovered = _recover_committed_result(
                database, plan=plan, evaluation=evaluation, admission=admission
            )
            if recovered is not None:
                return recovered
            if _is_serialization_failure(exc):
                raise PermissionError(
                    "Refusing apply: apply could not commit under concurrent access and "
                    "its committed result could not be recovered"
                ) from exc
            raise
        _emit_apply_failed(
            plan,
            evaluation,
            admission,
            result=result,
            resolved_run_id=resolved_run_id,
            dry_run=False,
            trail=trail,
        )
        raise
    _export_supplementary_apply_event(sink, event)
    return result
