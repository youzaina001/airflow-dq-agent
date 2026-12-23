"""The Compose stack is a local demo, so its ports are published on loopback only."""

from pathlib import Path

import yaml

COMPOSE_FILE = Path(__file__).resolve().parents[2] / "docker-compose.yaml"


def test_every_published_port_is_bound_to_loopback() -> None:
    services = yaml.safe_load(COMPOSE_FILE.read_text(encoding="utf-8"))["services"]
    published = [
        (name, str(port)) for name, service in services.items() for port in service.get("ports", [])
    ]
    assert published, "no published port found, so this test checks nothing"
    assert [entry for entry in published if not entry[1].startswith("127.0.0.1:")] == []
