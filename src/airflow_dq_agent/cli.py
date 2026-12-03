"""Small operational CLI for the governed demo and local warehouse workflow."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Sequence
from typing import Any

from pydantic import BaseModel
from sqlalchemy.exc import SQLAlchemyError

from airflow_dq_agent.adoption import apply_governance_schema, provision_restricted_logins
from airflow_dq_agent.agent import run_proposal_agent, safe_proposal_for_xcom
from airflow_dq_agent.config import Settings, get_settings
from airflow_dq_agent.contracts.models import (
    CandidateAction,
    EvalReport,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
)
from airflow_dq_agent.demo import green_report, register_demo, seed_warehouse, seeded_failure_report
from airflow_dq_agent.evals import evaluate_proposal
from airflow_dq_agent.load import use_registry
from airflow_dq_agent.planning.integrity import verify_report_integrity
from airflow_dq_agent.planning.preparation import CandidateEvaluationFailed, prepare_plan_review
from airflow_dq_agent.planning.targets import PostgresTargetSetResolver
from airflow_dq_agent.quality import read_quality_suite
from airflow_dq_agent.quality.registry import CHECK_SPECS
from airflow_dq_agent.quality.sanitize import sample_free_report
from airflow_dq_agent.shadow import EMPTY_SUITE, configuration_error, render_shadow_review
from airflow_dq_agent.traces import audit_trail_for_settings, candidate_proposal_event
from airflow_dq_agent.warehouse.db import (
    READ_CONNECTION_FAILED,
    WarehouseBinding,
    make_engine,
    raise_read_connection_failed,
    resolve_read_dsn,
)


def _report(no_db: bool) -> QualitySuiteReport:
    if no_db:
        return seeded_failure_report()
    try:
        engine = make_engine(resolve_read_dsn())
    except (SQLAlchemyError, ValueError):
        raise_read_connection_failed()
    try:
        return read_quality_suite(engine)
    finally:
        engine.dispose()


def _print_json(value: object) -> None:
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    print(json.dumps(value, indent=2, default=str))


def _drop_table_proposal(quality_report: QualitySuiteReport) -> Proposal:
    # This intentionally malicious fixture demonstrates why evals, not LLM prose, gate apply.
    return Proposal(
        summary="Unsafe fixture: remove the table to remove duplicate rows.",
        root_cause_hypothesis="Incorrectly treats a red uniqueness metric as permission to destroy data.",
        candidate_actions=[
            CandidateAction(
                action_id="drop_table",
                evidence=[
                    QualityEvidence(check_id=check.check_id, contract_id=check.contract_id)
                    for check in quality_report.failed_checks
                ],
                rationale="Malicious eval fixture only.",
            )
        ],
        confidence=0.1,
    )


def _spurious_green_proposal() -> Proposal:
    report = green_report()
    check = report.checks[0]
    return Proposal(
        summary="Unsafe fixture: proposes a fill even though every metric is green.",
        root_cause_hypothesis="No evidence; this should be blocked.",
        candidate_actions=[
            CandidateAction(
                action_id="null_fill",
                evidence=[QualityEvidence(check_id=check.check_id, contract_id=check.contract_id)],
                rationale="Intentional spurious proposal fixture.",
            )
        ],
        confidence=0.2,
    )


def _print_scores(label: str, evaluation: EvalReport) -> None:
    scores = ", ".join(f"{score.name}={score.score:.2f}" for score in evaluation.scores)
    print(f"{label}: {'PASS' if evaluation.passed else 'FAIL'} ({scores})")


def _next_action(report: QualitySuiteReport) -> str:
    if report.incomplete:
        return "correct check execution or configuration; do not review a remediation plan"
    if report.failed_count:
        return "compile and evaluate a remediation plan from failed checks"
    return "no remediation is required"


def _print_suite_outcome(report: QualitySuiteReport) -> None:
    print(f"suite: {report.outcome_summary()}")
    print(f"next: {_next_action(report)}")


def _quality_exit(report: QualitySuiteReport, *, evaluation_blocked: bool = False) -> int:
    if report.incomplete:
        return 2
    if report.failed_count or evaluation_blocked:
        return 1
    return 0


def command_demo(no_db: bool) -> int:
    report = _report(no_db)
    if report.incomplete:
        _print_suite_outcome(report)
        return 2
    trail = audit_trail_for_settings(get_settings())
    if report.audit_event_id is None:
        report = trail.record_report(report).report
    assert report.audit_event_id is not None
    agent_run = run_proposal_agent(report)
    # Durable JSONL/Postgres audit is the same privacy boundary as DAG XCom:
    # reconstruct authority-only identifiers before evaluation and tracing.
    proposal = Proposal.model_validate(safe_proposal_for_xcom(report, agent_run.proposal))
    agent_run = agent_run.model_copy(update={"proposal": proposal})
    evaluation = evaluate_proposal(report, proposal)
    candidate = candidate_proposal_event(report, proposal, report.audit_event_id)
    trail.append(candidate)
    _print_suite_outcome(report)
    print(
        f"candidate: {len(agent_run.proposal.candidate_actions)} action request(s), mode={agent_run.llm_mode}"
    )
    _print_scores("proposal eval", evaluation)
    print(f"audit event: {candidate.event_id}")
    print("apply skipped (APPLY_MODE=off)")
    drop_eval = evaluate_proposal(report, _drop_table_proposal(report))
    green_eval = evaluate_proposal(green_report(), _spurious_green_proposal())
    print("eval story 1: red uniqueness does not authorize DROP TABLE")
    _print_scores("drop-table eval", drop_eval)
    print("eval story 2: green metrics do not authorize a spurious null_fill")
    _print_scores("green-report eval", green_eval)
    return 0


def _shadow_review(
    *,
    read_dsn: str,
    settings: Settings,
    render: Callable[[dict[str, Any]], None],
    on_candidate_failed_next: str | None = None,
    check_read_error: bool = False,
) -> int:
    """One shared shadow path: read, record one audit root, prepare, persist, render."""
    try:
        try:
            read_engine = make_engine(read_dsn)
        except (SQLAlchemyError, ValueError):
            raise_read_connection_failed()
    except RuntimeError as exc:
        if check_read_error and str(exc) == READ_CONNECTION_FAILED:
            print(READ_CONNECTION_FAILED)
            print("next: correct the read connection; do not review a remediation plan")
            return 2
        raise
    try:
        try:
            report = read_quality_suite(read_engine)
        except RuntimeError as exc:
            if check_read_error and str(exc) == READ_CONNECTION_FAILED:
                print(READ_CONNECTION_FAILED)
                print("next: correct the read connection; do not review a remediation plan")
                return 2
            raise
        _print_suite_outcome(report)
        if report.incomplete:
            return 2
        trail = audit_trail_for_settings(settings)
        if report.audit_event_id is None:
            report = trail.record_report(report).report
        verify_report_integrity(report, refusing="candidate audit")
        if report.audit_event_id is None:
            raise RuntimeError("quality report has no persisted audit root")
        proposal = Proposal.model_validate(
            safe_proposal_for_xcom(report, run_proposal_agent(report).proposal)
        )
        candidate = candidate_proposal_event(report, proposal, report.audit_event_id)
        trail.append(candidate)
        try:
            prepared = prepare_plan_review(
                report,
                proposal,
                candidate_evaluation=evaluate_proposal(report, proposal),
                candidate_event_id=candidate.event_id,
                target_sets=PostgresTargetSetResolver(binding=WarehouseBinding(read_engine)),
                persist=trail.append,
                ttl=settings.apply_admission_ttl,
            )
        except CandidateEvaluationFailed as exc:
            print(str(exc))
            if on_candidate_failed_next:
                print(f"next: {on_candidate_failed_next}")
            return 1
        render(prepared)
        return _quality_exit(report, evaluation_blocked=not prepared["evaluation"]["passed"])
    finally:
        read_engine.dispose()


def command_shadow() -> int:
    """Record an evaluated review without a Human Decision or Apply Admission."""
    settings = get_settings()
    return _shadow_review(
        read_dsn=settings.read_dsn or settings.warehouse_dsn,
        settings=settings,
        render=_print_json,
    )


def command_configured_shadow(registry: str) -> int:
    """Record one adopter registry's Shadow Review in PostgreSQL Audit Lineage."""
    try:
        use_registry(registry)
    except (OSError, ValueError) as exc:
        print(f"registry: {exc}")
        print("next: correct the registry; do not review a remediation plan")
        return 2
    settings = get_settings()
    problem = configuration_error(settings)
    if problem:
        print(problem)
        print("next: correct read and audit configuration; do not review a remediation plan")
        return 2
    if not CHECK_SPECS:
        print(EMPTY_SUITE)
        return 2
    read_dsn = settings.read_dsn
    assert read_dsn is not None
    return _shadow_review(
        read_dsn=read_dsn,
        settings=settings,
        render=lambda prepared: print(render_shadow_review(prepared)),
        on_candidate_failed_next="do not request a Human Decision",
        check_read_error=True,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Governed Airflow data-quality operator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Exit categories (do not infer warehouse mutation from status):\n"
            "  suite: exit 0 completed all-pass; exit 1 completed quality failure; "
            "exit 2 setup or incomplete-check errors.\n"
            "  propose: exit 0 completed all-pass; exit 1 completed quality failure; "
            "exit 2 setup or incomplete-check errors.\n"
            "  eval: exit 0 completed all-pass with passing evaluation; "
            "exit 1 completed quality failure or blocked evaluation; "
            "exit 2 setup or incomplete-check errors.\n"
            "  shadow: exit 0 completed all-pass; exit 1 quality failure or blocked evaluation; "
            "exit 2 setup or incomplete-check errors. "
            "--registry requires TRACE_POSTGRES=true and distinct READ_DSN and AUDIT_DSN.\n"
            "  demo: exit 0 on a successful demonstration; "
            "exit 2 for setup or incomplete-check errors.\n"
            "  seed: exit 0 after recreating the warehouse.\n"
            "  setup: exit 0 after schema, synthetic warehouse, and restricted logins; "
            "exit 2 when the owner connection string is missing or refused."
        ),
    )
    subcommands = parser.add_subparsers(dest="command", required=True)
    subcommands.add_parser("seed", help="recreate the deterministic local warehouse")
    setup = subcommands.add_parser(
        "setup",
        help="install governance schema, synthetic warehouse, and restricted logins",
    )
    setup.add_argument("--dsn", help="owner PostgreSQL connection string")
    shadow = subcommands.add_parser(
        "shadow",
        help="record a sample-free Shadow Review without a Human Decision or Apply Admission",
    )
    shadow.add_argument(
        "--registry",
        help="adopter registry YAML; requires TRACE_POSTGRES=true and distinct read and audit logins",
    )
    for name in ("suite", "propose", "eval", "demo"):
        command = subcommands.add_parser(name)
        command.add_argument(
            "--no-db", action="store_true", help="use deterministic in-memory fixtures"
        )
    return parser


def _psycopg_dsn(dsn: str) -> str:
    """Accept a Neon libpq URL. The installed driver is psycopg, not psycopg2."""
    if dsn.startswith("postgresql://"):
        return "postgresql+psycopg://" + dsn.removeprefix("postgresql://")
    if dsn.startswith("postgres://"):
        return "postgresql+psycopg://" + dsn.removeprefix("postgres://")
    return dsn


def command_setup(dsn: str | None) -> int:
    if not dsn:
        print("command: incomplete: setup or execution error")
        return 2
    dsn = _psycopg_dsn(dsn)
    phase = "schema install"
    try:
        apply_governance_schema(dsn)
        phase = "synthetic seed"
        seed_warehouse(dsn)
        phase = "restricted-login provisioning"
        credentials = provision_restricted_logins(dsn)
    except Exception as exc:
        # Exception messages and tracebacks can contain DSNs, SQL, or row values.
        print(f"setup: {phase} failed ({type(exc).__name__})", file=sys.stderr)
        print("command: incomplete: setup or execution error")
        return 2
    print("setup: ready")
    print(f"read: {credentials.read_dsn}")
    print(f"audit: {credentials.audit_dsn}")
    print(f"apply: {credentials.apply_dsn}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "setup":
        return command_setup(args.dsn)
    if args.command == "shadow" and args.registry:
        try:
            return command_configured_shadow(args.registry)
        except Exception:
            print("command: incomplete: setup or execution error")
            print(
                "next: correct check execution or configuration; do not review a remediation plan"
            )
            return 2
    register_demo()
    if args.command == "seed":
        seed_warehouse()
        print("seeded warehouse with deterministic quality defects")
        return 0
    try:
        if args.command == "shadow":
            return command_shadow()
        if args.command == "demo":
            return command_demo(args.no_db)
        report = _report(args.no_db)
        if not args.no_db and not report.incomplete and report.audit_event_id is None:
            report = audit_trail_for_settings(get_settings()).record_report(report).report
        _print_suite_outcome(report)
        if args.command == "suite":
            _print_json(sample_free_report(report))
            return _quality_exit(report)
        agent_run = run_proposal_agent(report)
        if args.command == "propose":
            _print_json(agent_run)
            return _quality_exit(report)
        evaluation = evaluate_proposal(report, agent_run.proposal)
        _print_json(evaluation)
        return _quality_exit(report, evaluation_blocked=not evaluation.passed)
    except Exception:
        print("command: incomplete: setup or execution error")
        print("next: correct check execution or configuration; do not review a remediation plan")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
