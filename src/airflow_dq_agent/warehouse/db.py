from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import NoReturn

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Connection, Engine, make_url

from airflow_dq_agent.config import get_settings

READ_CONNECTION_FAILED = "Read connection failed"


def _query_param(url: URL, name: str) -> str | None:
    """Read one case-insensitive query parameter, ignoring empty values."""
    for key, value in url.query.items():
        if key.lower() != name:
            continue
        values = (value,) if isinstance(value, str) else tuple(value)
        for candidate in reversed(values):
            stripped = candidate.strip()
            if stripped:
                return stripped
    return None


def warehouse_environment_id(dsn: str | URL) -> str:
    """Stable non-secret warehouse identity: host:port/database."""
    url = dsn if isinstance(dsn, URL) else make_url(dsn)
    host = _query_param(url, "host") or url.host or ""
    query_port = _query_param(url, "port")
    database = url.database or ""
    if query_port is not None:
        port = query_port
    elif url.port is not None:
        port = str(url.port)
    elif url.get_backend_name() == "postgresql" and (host or database):
        port = "5432"
    else:
        port = ""
    return f"{host}:{port}/{database}"


@dataclass(frozen=True)
class WarehouseBinding:
    """Engine-only binding to one warehouse environment (ADR-0002/ADR-0003)."""

    engine: Engine

    @property
    def environment_id(self) -> str:
        return warehouse_environment_id(self.engine.url)


def resolve_read_dsn(override: str | None = None) -> str:
    """Select the read DSN: explicit override, then READ_DSN, then warehouse."""
    if override:
        return override
    settings = get_settings()
    if settings.read_dsn:
        return settings.read_dsn
    return settings.warehouse_dsn


def raise_read_connection_failed() -> NoReturn:
    raise RuntimeError(READ_CONNECTION_FAILED) from None


def make_engine(dsn: str | None = None) -> Engine:
    url = dsn or get_settings().warehouse_dsn
    return create_engine(url, future=True, pool_pre_ping=True)


@contextmanager
def connect(engine: Engine | None = None) -> Iterator[Connection]:
    eng = engine or make_engine()
    with eng.begin() as conn:
        yield conn


def apply_ddl(engine: Engine, sql: str) -> None:
    with engine.begin() as conn:
        conn.execute(text(sql))
