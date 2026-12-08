"""Governed proposal generation.

The proposal agent may inspect catalog metadata, but it cannot execute arbitrary
SQL or apply a remediation.  The deterministic stub is the default used by CI
and the portfolio demo; live mode deliberately fails closed on setup or model
errors.
"""

from __future__ import annotations

import functools
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field
from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from airflow_dq_agent.catalog import service as catalog
from airflow_dq_agent.config import Settings, get_settings
from airflow_dq_agent.contracts.models import (
    CandidateAction,
    CheckResult,
    CheckStatus,
    Proposal,
    QualityEvidence,
    QualitySuiteReport,
    ToolCallRecord,
)
from airflow_dq_agent.contracts.tables import get_table_contract
from airflow_dq_agent.quality.registry import CHECK_SPECS
from airflow_dq_agent.warehouse.db import (
    make_engine,
    raise_read_connection_failed,
    resolve_read_dsn,
)

SYSTEM_PROMPT = """You are a governed data-quality proposal agent.
Return only the Candidate Proposal contract. Each requested action must cite one
or more failed checks with their contract IDs. You may choose only an action ID;
the deterministic compiler derives tables, values, target rows, and SQL. You have
read-only catalog, controlled check sampling, and observed-schema tools only.
"""


class AgentRun(BaseModel):
    """The structured output and audit context from a single proposal attempt."""

    proposal: Proposal
    prompt: str
    tool_calls: list[ToolCallRecord] = Field(default_factory=list)
    llm_mode: str


def _candidate_action_for_failure(check: CheckResult) -> CandidateAction:
    """Ask only for the first declared policy action; compilation owns all parameters."""
    spec = CHECK_SPECS.get(check.check_id)
    if spec is None or not spec.policies:
        action_id = "no_op_alert"
        rationale = "The check has no reviewed executable policy; record an alert only."
    else:
        action_id = spec.policies[0].action_id
        rationale = "Request the reviewed action declared by this failed check's policy."
    return CandidateAction(
        action_id=action_id,
        evidence=[QualityEvidence(check_id=check.check_id, contract_id=check.contract_id)],
        rationale=rationale,
    )


def build_prompt(report: QualitySuiteReport) -> str:
    """Make the agent's evidence boundary explicit in a compact deterministic prompt."""
    failures = [
        {
            "check_id": check.check_id,
            "table": check.table,
            "column": check.column,
            "dimension": check.dimension.value,
            "n_failed": check.n_failed,
            "message": check.message,
        }
        for check in report.failed_checks
    ]
    errors = [
        {
            "check_id": check.check_id,
            "table": check.table,
            "status": check.status.value,
            "message": check.message,
        }
        for check in report.checks
        if check.status is CheckStatus.ERROR
    ]
    header = report.outcome_summary()
    return (
        f"{SYSTEM_PROMPT}\nQuality suite outcome (authoritative): {header}\n"
        f"Failed checks:\n{json.dumps(failures, indent=2)}\n"
        f"Errored checks:\n{json.dumps(errors, indent=2)}"
    )


def stub_proposal(report: QualitySuiteReport) -> Proposal:
    """Return the deterministic rule baseline: each failed check's first declared policy.

    Abstains on an incomplete or green report. It makes no model call and never
    reads samples, so it is the floor any learned proposer has to beat.
    """
    if report.incomplete:
        return Proposal(
            summary=report.outcome_summary(),
            root_cause_hypothesis="The quality suite did not complete every required check.",
            candidate_actions=[],
            do_not_apply_reasons=["incomplete quality suite"],
            confidence=1.0,
        )
    failures = report.failed_checks
    if not failures:
        return Proposal(
            summary="All declared quality checks passed; no remediation is proposed.",
            root_cause_hypothesis="No failed check evidence was provided.",
            candidate_actions=[],
            do_not_apply_reasons=["all checks passed"],
            confidence=1.0,
        )
    return Proposal(
        summary=f"{len(failures)} failed checks have deterministic, allow-listed proposals.",
        root_cause_hypothesis="Seeded or observed rows violate declared table contracts.",
        candidate_actions=[_candidate_action_for_failure(check) for check in failures],
        do_not_apply_reasons=["requires evaluation and, for mutations, proposal-level HITL"],
        confidence=0.9,
    )


def _load_replay(path: Path) -> Proposal:
    """Load a Proposal or a trace envelope from JSON or JSONL and validate it again."""
    if not path.is_file():
        raise RuntimeError(f"Replay trace does not exist: {path}")
    raw = path.read_text(encoding="utf-8").strip()
    if not raw:
        raise RuntimeError(f"Replay trace is empty: {path}")
    try:
        record: Any = json.loads(raw)
    except json.JSONDecodeError:
        records = [json.loads(line) for line in raw.splitlines() if line.strip()]
        matching = [item for item in records if isinstance(item, dict) and item.get("proposal")]
        if not matching:
            raise RuntimeError(f"Replay JSONL has no proposal envelope: {path}") from None
        record = matching[-1]
    if isinstance(record, dict) and "proposal" in record:
        record = record["proposal"]
    return Proposal.model_validate(record)


def sample_failing_rows(
    check_id: str,
    limit: int = 20,
    *,
    dsn: str | None = None,
    engine: Engine | None = None,
) -> list[dict[str, Any]]:
    """Run one check registry sample query, never caller-provided SQL."""
    if dsn is not None and engine is not None:
        raise ValueError("sample_failing_rows accepts one of dsn or engine, not both")
    if check_id not in CHECK_SPECS:
        raise KeyError(f"Unknown allow-listed check_id {check_id!r}")
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    spec = CHECK_SPECS[check_id]
    if not spec.sample_sql:
        return []
    try:
        read_engine = engine if engine is not None else make_engine(resolve_read_dsn(dsn))
        with read_engine.connect() as connection:
            result = connection.execute(text(spec.sample_sql), {"limit": limit})
            return [dict(row) for row in result.mappings()]
    except (SQLAlchemyError, ValueError):
        raise_read_connection_failed()


def get_observed_schema(
    table: str, *, dsn: str | None = None, engine: Engine | None = None
) -> dict[str, str]:
    """Return observed column names/types for a contracted table."""
    if dsn is not None and engine is not None:
        raise ValueError("get_observed_schema accepts one of dsn or engine, not both")
    contract = get_table_contract(table)
    try:
        read_engine = engine if engine is not None else make_engine(resolve_read_dsn(dsn))
        inspector = inspect(read_engine)
        return {
            str(column["name"]): str(column["type"])
            for column in inspector.get_columns(contract.table, schema=contract.schema_name)
        }
    except (SQLAlchemyError, ValueError):
        raise_read_connection_failed()


def _sample_failing_rows_tool(check_id: str, limit: int = 20) -> list[dict[str, Any]]:
    """Read rows from a declared failing-check sample using configured read credentials."""
    return sample_failing_rows(check_id, limit)


def _get_observed_schema_tool(table: str) -> dict[str, str]:
    """Read observed schema for one contracted table using configured read credentials."""
    return get_observed_schema(table)


def _sample_failing_rows_for_engine(
    engine: Engine | None, check_id: str, limit: int = 20
) -> list[dict[str, Any]]:
    """Read rows from a declared failing-check sample using the bound read engine."""
    return sample_failing_rows(check_id, limit, engine=engine)


def _get_observed_schema_for_engine(engine: Engine | None, table: str) -> dict[str, str]:
    """Read observed schema for one contracted table using the bound read engine."""
    return get_observed_schema(table, engine=engine)


def _bind_read_tool(
    function: Callable[..., Any], read_engine: Engine | None, *, name: str
) -> Callable[..., Any]:
    """Bind the read engine positionally without exposing it in the tool schema.

    functools.update_wrapper is deliberately avoided: pydantic-ai unwraps
    __wrapped__ when generating JSON schemas and would reject the Engine
    parameter, while FunctionToolset requires __name__ on added functions.
    """
    bound = functools.partial(function, read_engine)
    bound.__name__ = name  # type: ignore[attr-defined]
    bound.__qualname__ = name  # type: ignore[attr-defined]
    bound.__doc__ = function.__doc__
    return bound


def _tool_functions(read_engine: Engine | None = None) -> list[tuple[Callable[..., Any], str]]:
    functions: list[tuple[Callable[..., Any], str]] = [
        (catalog.list_tables, "list_tables"),
        (catalog.get_table_contract, "get_table_contract"),
        (catalog.list_checks, "list_checks"),
        (catalog.get_check, "get_check"),
        (catalog.get_lineage, "get_lineage"),
        (catalog.list_remediations, "list_remediations"),
        (catalog.get_remediation, "get_remediation"),
    ]
    if read_engine is None:
        functions.append((_sample_failing_rows_tool, "sample_failing_rows"))
        functions.append((_get_observed_schema_tool, "get_observed_schema"))
    else:
        functions.append(
            (
                _bind_read_tool(
                    _sample_failing_rows_for_engine, read_engine, name="sample_failing_rows"
                ),
                "sample_failing_rows",
            )
        )
        functions.append(
            (
                _bind_read_tool(
                    _get_observed_schema_for_engine, read_engine, name="get_observed_schema"
                ),
                "get_observed_schema",
            )
        )
    return functions


def build_read_only_toolset(read_engine: Engine | None = None) -> Any:
    """Create PydanticAI's FunctionToolset using only deterministic read functions."""
    try:
        from pydantic_ai.toolsets import FunctionToolset
    except ImportError as exc:  # pragma: no cover - exercised only by live deployments
        raise RuntimeError("Live mode requires pydantic-ai") from exc

    toolset = FunctionToolset()
    for function, tool_name in _tool_functions(read_engine):
        toolset.add_function(function, name=tool_name)
    return toolset


def _run_live(report: QualitySuiteReport, settings: Settings) -> AgentRun:
    """Run the optional live model; every setup, transport, and output error is fatal."""
    if not settings.openai_api_key:
        raise RuntimeError("LLM_MODE=live requires OPENAI_API_KEY; refusing to fall back")
    try:
        from pydantic_ai import Agent
        from pydantic_ai.models.openai import OpenAIChatModel
        from pydantic_ai.providers.openai import OpenAIProvider
    except ImportError as exc:  # pragma: no cover - requires optional live dependencies
        raise RuntimeError("LLM_MODE=live requires pydantic-ai OpenAI dependencies") from exc

    model_name = settings.llm_model.removeprefix("openai:")
    provider = OpenAIProvider(api_key=settings.openai_api_key, base_url=settings.openai_base_url)
    model = OpenAIChatModel(model_name, provider=provider)
    prompt = build_prompt(report)
    try:
        read_engine = make_engine(settings.read_dsn or settings.warehouse_dsn)
    except (SQLAlchemyError, ValueError):
        raise_read_connection_failed()
    try:
        agent = Agent(
            model,
            output_type=Proposal,
            system_prompt=SYSTEM_PROMPT,
            toolsets=[build_read_only_toolset(read_engine=read_engine)],
        )
        result = agent.run_sync(prompt)
        proposal = Proposal.model_validate(result.output)
    except Exception as exc:  # pragma: no cover - network/model behavior is deployment-specific
        raise RuntimeError("Live proposal failed closed; no proposal was produced") from exc
    finally:
        read_engine.dispose()
    return AgentRun(proposal=proposal, prompt=prompt, tool_calls=[], llm_mode="live")


def run_proposal_agent(report: QualitySuiteReport) -> AgentRun:
    """Create one structured proposal in the configured mode."""
    settings = get_settings()
    prompt = build_prompt(report)
    if settings.llm_mode == "stub":
        return AgentRun(
            proposal=stub_proposal(report), prompt=prompt, tool_calls=[], llm_mode="stub"
        )
    if settings.llm_mode == "replay":
        if settings.replay_trace_path is None:
            raise RuntimeError("LLM_MODE=replay requires REPLAY_TRACE_PATH")
        return AgentRun(
            proposal=_load_replay(settings.replay_trace_path),
            prompt=prompt,
            tool_calls=[
                ToolCallRecord(name="load_replay", args={"path": str(settings.replay_trace_path)})
            ],
            llm_mode="replay",
        )
    return _run_live(report, settings)
