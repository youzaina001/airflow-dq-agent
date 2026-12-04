from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import NoReturn

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Connection, Engine, make_url

from airflow_dq_agent.config import get_settings

READ_CONNECTION_FAILED = "Read connection failed"


_UNSUPPORTED_PG_ROUTING_PARAMS = frozenset({"service", "hostaddr"})


def _pg_query_value(url: URL, name: str) -> str | None:
    """Read one exact-case libpq query parameter, refusing ambiguous or blank values."""
    if name not in url.query:
        return None
    raw = url.query[name]
    if isinstance(raw, str):
        value = raw
    else:
        if len(raw) != 1:
            raise ValueError(f"warehouse_environment_id refuses multi-valued {name!r} parameter")
        value = raw[0]
    if not value or value != value.strip():
        raise ValueError(f"warehouse_environment_id refuses blank {name!r} parameter")
    return value


def _split_pg_query_host(
    raw_host: str, *, explicit_query_port: str | None
) -> tuple[str, str | None]:
    if "," in raw_host:
        raise ValueError("warehouse_environment_id refuses multi-host PostgreSQL URLs")
    if ":" not in raw_host:
        return raw_host, explicit_query_port
    if explicit_query_port is not None:
        raise ValueError(
            "warehouse_environment_id refuses ambiguous host:port alongside port parameter"
        )
    host_part, port_part = raw_host.rsplit(":", 1)
    if (
        not host_part
        or not port_part.isdigit()
        or ":" in host_part
        or "[" in host_part
        or "]" in host_part
    ):
        raise ValueError(f"warehouse_environment_id refuses ambiguous PostgreSQL host {raw_host!r}")
    return host_part, port_part


def warehouse_environment_id(dsn: str | URL) -> str:
    """Stable non-secret warehouse identity: host:port/database."""
    url = dsn if isinstance(dsn, URL) else make_url(dsn)
    if url.get_backend_name() != "postgresql":
        port = str(url.port) if url.port is not None else ""
        return f"{url.host or ''}:{port}/{url.database or ''}"

    for unsupported in _UNSUPPORTED_PG_ROUTING_PARAMS:
        if unsupported in url.query:
            raise ValueError(
                f"warehouse_environment_id refuses unsupported routing parameter {unsupported!r}"
            )
    query_host = _pg_query_value(url, "host")
    query_port = _pg_query_value(url, "port")
    query_dbname = _pg_query_value(url, "dbname")
    if query_port is not None and not query_port.isdigit():
        raise ValueError(f"warehouse_environment_id refuses invalid port {query_port!r}")

    if query_host is not None:
        host, effective_query_port = _split_pg_query_host(
            query_host, explicit_query_port=query_port
        )
    else:
        host = url.host or ""
        effective_query_port = query_port
        if "," in host:
            raise ValueError("warehouse_environment_id refuses multi-host PostgreSQL URLs")

    database = query_dbname if query_dbname is not None else (url.database or "")
    if not host or not database:
        raise ValueError("warehouse_environment_id requires host and database for PostgreSQL URLs")
    port = (
        effective_query_port
        if effective_query_port is not None
        else (str(url.port) if url.port is not None else "5432")
    )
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
