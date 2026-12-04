"""Measure the demo quality suite and governed targets on disposable local PostgreSQL."""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from psycopg.errors import LockNotAvailable
from sqlalchemy import Integer, bindparam, create_engine, text
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.exc import ArgumentError, DBAPIError

from airflow_dq_agent.contracts.models import CheckStatus, TargetSet
from airflow_dq_agent.demo import register_demo
from airflow_dq_agent.planning.targets import (
    DEFAULT_MAX_TARGET_ROWS,
    PostgresTargetSetResolver,
    TargetSetLimitExceededError,
)
from airflow_dq_agent.quality import run_quality_suite
from airflow_dq_agent.warehouse.db import make_engine

TABLE = "fact_orders"
CHECK_ID = "fact_orders.total_amount.completeness"
LOCK_TIMEOUT_MS = 250
FIXTURE_SELECTS = {
    "dim_customer": """SELECT 1::bigint AS customer_sk, 'C1'::text AS customer_nk,
        'c1@example.test'::text AS email, 'US'::text AS country,
        DATE '2025-01-01' AS signup_date, true AS is_active""",
    "dim_product": """SELECT 1::bigint AS product_sk, 'P1'::text AS sku,
        'devices'::text AS category, 10::double precision AS unit_price, true AS active_flag""",
    "fact_orders": """SELECT id AS order_id, 1::bigint AS customer_sk,
        TIMESTAMPTZ '2025-01-01 00:00:00+00' + id * INTERVAL '1 second' AS order_ts,
        'placed'::text AS status, NULL::double precision AS total_amount, 'USD'::text AS currency
        FROM generate_series(1::bigint, :rows) AS orders(id)""",
    "fact_order_items": """SELECT 1::bigint AS order_item_id, 1::bigint AS order_id,
        1::bigint AS product_sk, 1::integer AS qty, 10::double precision AS unit_price""",
    "dim_site": """SELECT 1::bigint AS site_sk, 'S1'::text AS site_id,
        'US'::text AS country, 'north'::text AS region""",
    "dim_patient": """SELECT 1::bigint AS patient_sk, 'SUBJ1'::text AS subject_id,
        1::bigint AS site_sk, 'U'::text AS sex, 1980::integer AS birth_year,
        DATE '2025-01-01' AS enrolled_on""",
    "fact_visits": """SELECT 1::bigint AS visit_id, 1::bigint AS patient_sk,
        'SCR'::text AS visit_code, DATE '2025-01-01' AS window_start,
        DATE '2025-01-06' AS window_end, DATE '2025-01-02' AS visit_date,
        'completed'::text AS status""",
    "fact_adverse_events": """SELECT 1::bigint AS ae_id, 1::bigint AS patient_sk,
        'AE-HEADACHE'::text AS term_code, 'mild'::text AS severity,
        DATE '2025-01-01' AS onset_date, false AS related_flag""",
}


class BenchmarkError(RuntimeError):
    """An error safe to print without connection or filesystem details."""


def local_dsn() -> str:
    dsn = os.environ.get("DQ_BENCHMARK_DSN", "")
    message = "a local PostgreSQL DSN is required in DQ_BENCHMARK_DSN"
    try:
        url = make_url(dsn)
    except (ArgumentError, ValueError):
        raise BenchmarkError(message) from None
    socket = url.query.get("host")
    socket_port = url.query.get("port", "5432")
    local_socket = (
        url.host is None
        and isinstance(socket, str)
        and socket.startswith("/")
        and "," not in socket
        and isinstance(socket_port, str)
        and socket_port.isascii()
        and socket_port.isdecimal()
        and set(url.query) <= {"host", "port"}
    )
    local_tcp = url.host in {"localhost", "127.0.0.1", "::1"} and not url.query
    if (
        url.drivername != "postgresql+psycopg"
        or not url.database
        or not (local_tcp or local_socket)
    ):
        raise BenchmarkError(message)
    return dsn


def setup(engine: Engine, rows: int) -> int:
    with engine.begin() as connection:
        # CREATE without IF NOT EXISTS refuses to touch a pre-existing warehouse.
        connection.execute(text("CREATE SCHEMA warehouse"))
        for table, select in FIXTURE_SELECTS.items():
            statement = text(f"CREATE UNLOGGED TABLE warehouse.{table} AS {select}")
            if table == TABLE:
                statement = statement.bindparams(
                    bindparam("rows", rows, type_=Integer, literal_execute=True)
                )
            connection.execute(statement)
        connection.execute(text("ALTER TABLE warehouse.fact_orders ADD PRIMARY KEY (order_id)"))
        connection.execute(text("ANALYZE warehouse.fact_orders"))
        return int(connection.execute(text("SHOW server_version_num")).scalar_one())


def cleanup(engine: Engine) -> None:
    with engine.begin() as connection:
        for table in FIXTURE_SELECTS:
            connection.execute(text(f"DROP TABLE warehouse.{table}"))
        connection.execute(text("DROP SCHEMA warehouse"))


def resolve_targets(resolver: PostgresTargetSetResolver) -> TargetSet:
    return resolver.resolve(
        report_run_id="scale-benchmark",
        check_id=CHECK_ID,
        action_id="quarantine_nulls",
        table=TABLE,
        params={"column": "total_amount", "pk_column": "order_id"},
    )


def measure[T](operation: Callable[[], T]) -> tuple[T, dict[str, float]]:
    start = perf_counter()
    result = operation()
    elapsed = perf_counter() - start
    # VmHWM comes from the worker's current address space after exec.
    status = Path("/proc/self/status").read_text(encoding="utf-8", errors="replace")
    for line in status.splitlines():
        if line.startswith("VmHWM:"):
            return result, {
                "elapsed_seconds": elapsed,
                "peak_rss_mib": int(line.split()[1]) / 1024,
            }
    raise BenchmarkError("Linux process status does not report peak RSS")


def worker(dsn: str, phase: str, rows: int) -> dict[str, object]:
    register_demo()
    if phase == "suite":
        report, measurement = measure(lambda: run_quality_suite(dsn))
        check = report.get(CHECK_ID)
        if (
            check is None
            or check.status is not CheckStatus.FAIL
            or check.n_total != rows
            or check.n_failed != rows
            or any(
                other.status is not CheckStatus.PASS
                for other in report.checks
                if other.check_id != CHECK_ID
            )
            or not report.fingerprint
        ):
            raise BenchmarkError("quality suite did not report the expected fixture results")
        return {
            **measurement,
            "observed_fact_rows": check.n_total,
            "observed_failed_rows": check.n_failed,
            "report_fingerprint": report.fingerprint,
        }

    engine = make_engine(dsn)
    try:
        if phase == "default-cap":
            try:
                resolve_targets(PostgresTargetSetResolver(engine=engine))
            except TargetSetLimitExceededError:
                return {"outcome": "refused", "limit": DEFAULT_MAX_TARGET_ROWS}
            raise BenchmarkError("target resolver accepted a fixture above its default cap")

        override = rows if rows > DEFAULT_MAX_TARGET_ROWS else None
        resolver = PostgresTargetSetResolver(engine=engine, max_target_rows=override)
        targets, measurement = measure(lambda: resolve_targets(resolver))
        if targets.count != rows or not targets.fingerprint.startswith("sha256:"):
            raise BenchmarkError("target resolver did not report the expected fixture results")
        return {
            **measurement,
            "observed_target_rows": targets.count,
            "target_fingerprint": targets.fingerprint,
        }
    finally:
        engine.dispose()


def _worker_main(phase: str, rows: int) -> None:
    settings = {
        "APPLY_MODE": "off",
        "TRACE_POSTGRES": "false",
        "TRACES_DIR": "traces",
        "LLM_MODE": "stub",
    }
    for key in tuple(os.environ):
        if key.upper() in settings or key.upper() in {
            "AUDIT_DSN",
            "MAX_TARGET_ROWS",
            "PGHOSTADDR",
            "PGSERVICE",
        }:
            del os.environ[key]
    os.environ.update(settings)
    print(json.dumps(worker(local_dsn(), phase, rows)))


def run_worker(phase: str, rows: int, directory: str) -> dict[str, object]:
    script = Path(__file__).resolve()
    entry = (
        "from runpy import run_path\n"
        "from sys import argv\n"
        "run_path(argv[1])['_worker_main'](argv[2], int(argv[3]))"
    )
    completed = subprocess.run(
        [sys.executable, "-c", entry, str(script), phase, str(rows)],
        cwd=directory,
        env={**os.environ, "PYTHONPATH": str(script.parents[1] / "src")},
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode:
        raise BenchmarkError(f"{phase} worker failed with exit status {completed.returncode}")
    result: dict[str, object] = json.loads(completed.stdout)
    return result


def lock_probe(engine: Engine, dsn: str, rows: int, fingerprint: object) -> dict[str, object]:
    register_demo()
    reader = create_engine(
        dsn,
        connect_args={"options": f"-c lock_timeout={LOCK_TIMEOUT_MS}ms -c statement_timeout=5s"},
    )
    resolver = PostgresTargetSetResolver(
        engine=reader, max_target_rows=max(rows, DEFAULT_MAX_TARGET_ROWS)
    )
    try:
        with engine.begin() as blocker:
            blocker.execute(text("LOCK TABLE warehouse.fact_orders IN ACCESS EXCLUSIVE MODE"))
            start = perf_counter()
            try:
                resolve_targets(resolver)
            except DBAPIError as exc:
                if not isinstance(exc.orig, LockNotAvailable):
                    raise
                elapsed = perf_counter() - start
            else:
                raise BenchmarkError("target read did not time out under the conflicting lock")

        recovered = resolve_targets(resolver)
        if recovered.count != rows or recovered.fingerprint != fingerprint:
            raise BenchmarkError("target read after lock release returned unexpected results")
        return {
            "lock_mode": "ACCESS EXCLUSIVE",
            "lock_timeout_ms": LOCK_TIMEOUT_MS,
            "elapsed_seconds": elapsed,
            "outcome": "lock_timeout",
            "after_release": "matching_target_count_and_fingerprint",
            "fact_rows": rows,
        }
    finally:
        reader.dispose()


def benchmark(dsn: str, sizes: list[int]) -> dict[str, object]:
    engine = make_engine(dsn)
    results = []
    probe = None
    try:
        with TemporaryDirectory(prefix="dq-benchmark-") as directory:
            for rows in sizes:
                postgres_version = setup(engine, rows)
                try:
                    suite = run_worker("suite", rows, directory)
                    targets = run_worker("targets", rows, directory)
                    result: dict[str, object] = {
                        "expected_fact_rows": rows,
                        "expected_target_rows": rows,
                        "quality_suite": suite,
                        "target_fingerprint": targets,
                    }
                    if rows > DEFAULT_MAX_TARGET_ROWS:
                        result["default_target_cap"] = run_worker("default-cap", rows, directory)
                    if probe is None:
                        probe = lock_probe(engine, dsn, rows, targets["target_fingerprint"])
                    results.append(result)
                finally:
                    cleanup(engine)
    finally:
        engine.dispose()
    return {
        "environment": {
            "platform": f"Linux {platform.machine()}",
            "python": platform.python_version(),
            "postgres_version_num": postgres_version,
        },
        "sizes": results,
        "controlled_lock_probe": probe,
    }


def positive_rows(value: str) -> int:
    rows = int(value)
    if rows < 1:
        raise argparse.ArgumentTypeError("row count must be positive")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rows",
        type=positive_rows,
        nargs="+",
        default=[100_000, 1_000_000],
        help="one or more fact table sizes (default: 100000 1000000)",
    )
    args = parser.parse_args()
    try:
        dsn = local_dsn()
    except BenchmarkError as exc:
        parser.error(str(exc))
    if sys.platform != "linux":
        parser.error("Linux is required to measure peak RSS in KiB")

    # libpq hostaddr and service defaults can redirect an otherwise local URL.
    os.environ.pop("PGHOSTADDR", None)
    os.environ.pop("PGSERVICE", None)
    try:
        result = benchmark(dsn, args.rows)
    except BenchmarkError as exc:
        parser.exit(1, f"Benchmark failed: {exc}\n")
    except Exception as exc:
        parser.exit(1, f"Benchmark failed: {type(exc).__name__}\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
