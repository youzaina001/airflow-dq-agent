"""Shared test helper for explicit, monkeypatch-scoped null_fill opt-ins."""

from __future__ import annotations

import pytest

from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS


def opt_in_null_fill(monkeypatch: pytest.MonkeyPatch, *tables: str) -> None:
    """Opt the named registered tables into null_fill for the current test."""
    for table in tables:
        monkeypatch.setitem(
            TABLE_CONTRACTS,
            table,
            TABLE_CONTRACTS[table].model_copy(update={"allow_null_fill": True}),
        )
