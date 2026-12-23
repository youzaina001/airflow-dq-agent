"""The stack is a local demo, so its services are reachable on loopback only."""

from pathlib import Path
from typing import Any

import pytest
import yaml

from airflow_dq_agent.config import Settings

REPO = Path(__file__).resolve().parents[2]
COMPOSE_FILE = REPO / "docker-compose.yaml"
EXAMPLE_SETTINGS = REPO / ".env.example"


def _services() -> dict[str, dict[str, Any]]:
    services: dict[str, dict[str, Any]] = yaml.safe_load(COMPOSE_FILE.read_text(encoding="utf-8"))[
        "services"
    ]
    return services


def test_no_service_uses_the_host_network() -> None:
    assert [name for name, service in _services().items() if service.get("network_mode")] == []


def test_every_published_port_is_bound_to_loopback() -> None:
    published = [
        (name, str(port))
        for name, service in _services().items()
        for port in service.get("ports", [])
    ]
    assert published, "no published port found, so this test checks nothing"
    assert [entry for entry in published if not entry[1].startswith("127.0.0.1:")] == []


def test_example_settings_keep_the_catalog_on_loopback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CATALOG_MCP_HOST", raising=False)
    assert EXAMPLE_SETTINGS.exists()
    assert Settings(_env_file=EXAMPLE_SETTINGS).catalog_mcp_host == "127.0.0.1"
