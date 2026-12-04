"""The opt-in benchmark must reject a nonlocal database without exposing its URL."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from scripts import benchmark_postgres_scale as benchmark


def test_benchmark_refuses_a_nonlocal_database_without_disclosing_the_dsn() -> None:
    root = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [sys.executable, str(root / "scripts" / "benchmark_postgres_scale.py"), "--rows", "10"],
        cwd=root,
        env={
            **os.environ,
            "DQ_BENCHMARK_DSN": "postgresql+psycopg://fixture:private@example.com/database",
            "PYTHONPATH": str(root / "src"),
        },
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )

    assert result.returncode == 2
    assert "a local PostgreSQL DSN is required" in result.stderr
    assert not result.stdout
    assert "private" not in result.stderr
    assert "example.com" not in result.stderr


def test_benchmark_reports_the_worker_rss_high_water_mark(monkeypatch: pytest.MonkeyPatch) -> None:
    def read_process_status(path: Path, **_kwargs: object) -> str:
        assert path == Path("/proc/self/status")
        return "Name:\tpython\nVmHWM:\t    2560 kB\nVmRSS:\t    1024 kB\n"

    monkeypatch.setattr(Path, "read_text", read_process_status)

    result, measurement = benchmark.measure(lambda: "operation result")

    assert result == "operation result"
    assert measurement["elapsed_seconds"] >= 0
    assert measurement["peak_rss_mib"] == 2.5


def test_nonlocal_dsn_diagnostic_is_portable(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["benchmark_postgres_scale.py"])
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setenv("DQ_BENCHMARK_DSN", "postgresql+psycopg://example.com/warehouse")

    with pytest.raises(SystemExit) as exit_info:
        benchmark.main()

    assert exit_info.value.code == 2
    assert "a local PostgreSQL DSN is required" in capsys.readouterr().err


def test_public_command_cannot_dispatch_a_quality_worker(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["benchmark_postgres_scale.py", "--worker", "suite"])
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setenv("DQ_BENCHMARK_DSN", "postgresql+psycopg://localhost/warehouse")
    monkeypatch.setenv("APPLY_MODE", "hitl")
    monkeypatch.setenv("AUDIT_DSN", "postgresql+psycopg://example.com/audit")
    monkeypatch.setattr(
        benchmark,
        "run_quality_suite",
        lambda _dsn: pytest.fail("worker bypassed the benchmark CLI"),
    )

    with pytest.raises(SystemExit) as exit_info:
        benchmark.main()

    assert exit_info.value.code == 2
    assert "unrecognized arguments: --worker suite" in capsys.readouterr().err
