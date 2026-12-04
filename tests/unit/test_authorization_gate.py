"""The authorization gate, called directly (issue #57).

test_authorization_matrix.py pins what the three public entry points refuse and in what
order. These tests pin what only the gate itself can show: it is called with the payload and
nothing else, the approval lookup is injected, and that lookup runs at one fixed point in
admission's order.
"""

from __future__ import annotations

import ast
import inspect
from datetime import timedelta

import pytest
from tests.settings_isolation import use_settings_without_dotenv
from tests.unit.test_authorization_matrix import (
    NOW,
    drift_check_policy,
    honest_case,
    materialize,
)

from airflow_dq_agent.planning import authorization
from airflow_dq_agent.planning.authorization import (
    AdmissionGrant,
    authorize_admission,
    authorize_apply,
    authorize_dry_run,
)

TTL = timedelta(hours=24)
LOOKUP_EVENT_ID = "decision-event-from-lookup"


@pytest.fixture(autouse=True)
def _settings_ignore_developer_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    use_settings_without_dotenv(monkeypatch)


class _Lookup:
    """A stand in for the audit repository lookup that records how often it was asked."""

    def __init__(self, *, refuse_with: str | None = None) -> None:
        self.calls = 0
        self._refuse_with = refuse_with

    def __call__(self) -> str:
        self.calls += 1
        if self._refuse_with is not None:
            raise PermissionError(self._refuse_with)
        return LOOKUP_EVENT_ID


def _admit(fault: str, lookup: _Lookup, monkeypatch: pytest.MonkeyPatch) -> AdmissionGrant:
    case = materialize({fault})
    if case.drift:
        drift_check_policy(monkeypatch)
    return authorize_admission(
        case.plan,
        case.evaluation,
        case.decision,
        report=case.report,
        issued_at=case.now,
        ttl=TTL,
        verify_approval=lookup,
    )


def test_admission_grants_what_the_caller_needs_to_build_the_admission() -> None:
    case = honest_case()
    lookup = _Lookup()

    grant = authorize_admission(
        case.plan,
        case.evaluation,
        case.decision,
        report=case.report,
        issued_at=NOW,
        ttl=TTL,
        verify_approval=lookup,
    )

    assert lookup.calls == 1
    assert grant.decision_event_id == LOOKUP_EVENT_ID
    assert grant.evaluation_fingerprint == case.evaluation.fingerprint
    assert grant.expires_at == NOW + TTL


@pytest.mark.parametrize(
    "fault",
    [
        "report",
        "plan",
        "blocked",
        "policy",
        "params",
        "eval_passed",
        "eval_integrity",
        "not_approve",
    ],
)
def test_admission_refuses_before_it_asks_the_audit_lookup_anything(
    fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup = _Lookup()
    with pytest.raises(PermissionError, match="Refusing admission"):
        _admit(fault, lookup, monkeypatch)
    assert lookup.calls == 0


@pytest.mark.parametrize("fault", ["future_decision", "expired", "conflict"])
def test_admission_asks_the_audit_lookup_before_the_time_and_conflict_checks(
    fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup = _Lookup()
    with pytest.raises(PermissionError, match="Refusing admission"):
        _admit(fault, lookup, monkeypatch)
    assert lookup.calls == 1


@pytest.mark.parametrize("fault", ["future_decision", "expired", "conflict"])
def test_a_refusal_from_the_audit_lookup_wins_over_the_checks_that_follow_it(
    fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup = _Lookup(refuse_with="Refusing admission: human decision does not bind the plan")
    with pytest.raises(PermissionError, match="does not bind the plan"):
        _admit(fault, lookup, monkeypatch)
    assert lookup.calls == 1


def test_apply_needs_only_the_payload() -> None:
    case = honest_case()

    assert authorize_apply(case.plan, case.evaluation, case.admission, report=case.report) is None


def test_dry_run_needs_only_the_payload_and_a_predecessor_event_id() -> None:
    case = honest_case()

    assert (
        authorize_dry_run(
            case.plan,
            case.evaluation,
            report=case.report,
            predecessor_event_id="evaluation-event-1",
        )
        is None
    )


@pytest.mark.parametrize("predecessor", [None, "", "   "])
def test_dry_run_refuses_a_missing_predecessor_last(predecessor: str | None) -> None:
    case = honest_case()
    with pytest.raises(ValueError, match="dry run requires a persisted predecessor"):
        authorize_dry_run(
            case.plan, case.evaluation, report=case.report, predecessor_event_id=predecessor
        )

    broken = materialize({"report"})
    with pytest.raises(PermissionError, match="Refusing dry run: quality report"):
        authorize_dry_run(
            broken.plan, broken.evaluation, report=broken.report, predecessor_event_id=predecessor
        )


def test_the_gate_module_itself_imports_no_database_layer() -> None:
    """Direct imports only: sqlalchemy still loads transitively, through the contracts."""
    tree = ast.parse(inspect.getsource(authorization))
    imported = {
        alias.name if isinstance(node, ast.Import) else (node.module or "")
        for node in ast.walk(tree)
        if isinstance(node, ast.Import | ast.ImportFrom)
        for alias in (node.names if isinstance(node, ast.Import) else [None])
    }
    database_layers = {
        name
        for name in imported
        if name.split(".")[0] == "sqlalchemy"
        or name.startswith("airflow_dq_agent.warehouse")
        or name.startswith("airflow_dq_agent.apply")
        or name.startswith("airflow_dq_agent.traces")
    }
    assert database_layers == set()
