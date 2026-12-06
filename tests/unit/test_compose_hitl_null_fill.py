"""The null_fill Compose proof must only touch the disposable project it creates."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SCRIPT = "scripts/compose-hitl-null-fill.sh"
_FAKE_DOCKER = (
    f"#!{sys.executable}\n"
    "import json, os, sys\n"
    "from pathlib import Path\n"
    "args = sys.argv[1:]\n"
    "with Path(os.environ['PROOF_COMMANDS']).open('a') as log:\n"
    "    log.write(json.dumps(args) + '\\n')\n"
    "if args[:1] == ['compose']:\n"
    "    names = ('AIRFLOW_UID', 'COMPOSE_FILE', 'AIRFLOW_PROJ_DIR')\n"
    "    with Path(os.environ['PROOF_COMMANDS'] + '.env').open('a') as log:\n"
    "        log.write(json.dumps({name: os.environ.get(name) for name in names}) + '\\n')\n"
    "listing = args[:1] in (['ps'], ['volume'], ['network'])\n"
    "if listing and os.environ.get('PROOF_DOCKER_DOWN') == '1':\n"
    "    sys.exit(1)\n"
    "if listing and args[0] in os.environ.get('PROOF_EXISTING', '').split(','):\n"
    "    print('leftover')\n"
    "if args[:1] == ['compose'] and 'up' in args:\n"
    "    sys.exit(1)\n"
)


def _copy_proof(tmp_path: Path) -> Path:
    for relative in (
        SCRIPT,
        "scripts/compose-hitl-crash/crash_once.py",
        "examples/dq_null_fill_patient_sex.py",
        "dags/dq_daily.py",
    ):
        target = tmp_path / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO / relative, target)
    docker = tmp_path / "bin" / "docker"
    docker.parent.mkdir()
    docker.write_text(_FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)
    return tmp_path / SCRIPT


def _run(tmp_path: Path, **env: str) -> tuple[subprocess.CompletedProcess[str], list[list[str]]]:
    script = _copy_proof(tmp_path)
    commands = tmp_path / "commands.jsonl"
    base_env = {
        key: value
        for key, value in os.environ.items()
        if key
        not in {
            "COMPOSE_PROJECT_NAME",
            "DQ_NULL_FILL_PROOF_PROJECT",
            "AIRFLOW_UID",
            "COMPOSE_FILE",
            "AIRFLOW_PROJ_DIR",
        }
    }
    completed = subprocess.run(
        ["bash", str(script)],
        env={
            **base_env,
            "PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}",
            "PROOF_COMMANDS": str(commands),
            "COMPOSE_PROJECT_NAME": "airflow-dq-agent",
            **env,
        },
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    calls = (
        [json.loads(line) for line in commands.read_text().splitlines()]
        if commands.exists()
        else []
    )
    return completed, calls


def _project(call: list[str]) -> str:
    assert call[:2] == ["compose", "--project-name"], call
    return call[2]


def _compose_env(tmp_path: Path) -> list[dict[str, str | None]]:
    log = tmp_path / "commands.jsonl.env"
    return [json.loads(line) for line in log.read_text().splitlines()]


def test_failed_proof_tears_down_only_its_own_disposable_project(tmp_path: Path) -> None:
    completed, calls = _run(tmp_path)

    assert completed.returncode != 0
    compose_calls = [call for call in calls if call[:1] == ["compose"]]
    projects = {_project(call) for call in compose_calls}
    assert len(projects) == 1
    (project,) = projects
    assert re.fullmatch(r"dq-null-fill-proof-[0-9]+-[0-9]+", project)
    assert "airflow-dq-agent" not in project
    downs = [call for call in compose_calls if "down" in call]
    assert downs == [
        [
            "compose",
            "--project-name",
            project,
            "--env-file",
            "/dev/null",
            "--file",
            str(tmp_path / "docker-compose.yaml"),
            "down",
            "-v",
            "--remove-orphans",
        ]
    ]
    assert (tmp_path / "dags/dq_daily.py").exists()
    assert not (tmp_path / "dags/dq_null_fill_patient_sex.py").exists()


def test_proof_keeps_its_project_when_asked(tmp_path: Path) -> None:
    completed, calls = _run(tmp_path, DQ_NULL_FILL_PROOF_KEEP="1")

    assert completed.returncode != 0
    assert not any("down" in call for call in calls)
    assert "kept Compose project dq-null-fill-proof-" in completed.stderr


@pytest.mark.parametrize("project", ["airflow-dq-agent", "governed-null-fill-20261206", "x"])
def test_proof_refuses_a_project_name_it_does_not_own(tmp_path: Path, project: str) -> None:
    completed, calls = _run(tmp_path, DQ_NULL_FILL_PROOF_PROJECT=project)

    assert completed.returncode != 0
    assert calls == []
    assert "dq-null-fill-proof-" in completed.stderr


@pytest.mark.parametrize("leftover", ["ps", "volume", "network"])
def test_proof_refuses_to_reuse_a_project_with_leftover_resources(
    tmp_path: Path, leftover: str
) -> None:
    completed, calls = _run(
        tmp_path,
        DQ_NULL_FILL_PROOF_PROJECT="dq-null-fill-proof-reused",
        PROOF_EXISTING=leftover,
    )

    assert completed.returncode != 0
    assert not any(call[:1] == ["compose"] for call in calls)
    assert "already has containers, volumes or networks" in completed.stderr


def test_proof_pins_its_compose_file_and_runs_containers_as_the_caller(tmp_path: Path) -> None:
    """Run outside make, the proof must not chown the checkout to the image's default user."""
    completed, _calls = _run(
        tmp_path,
        COMPOSE_FILE=str(tmp_path / "elsewhere.yaml"),
        AIRFLOW_PROJ_DIR=str(tmp_path / "elsewhere"),
    )

    assert completed.returncode != 0
    environments = _compose_env(tmp_path)
    assert environments
    for environment in environments:
        assert environment == {
            "AIRFLOW_UID": str(os.getuid()),
            "COMPOSE_FILE": None,
            "AIRFLOW_PROJ_DIR": None,
        }


def test_proof_refuses_to_start_when_docker_cannot_list_the_project(tmp_path: Path) -> None:
    completed, calls = _run(tmp_path, PROOF_DOCKER_DOWN="1")

    assert completed.returncode != 0
    assert not any(call[:1] == ["compose"] for call in calls)
    assert "cannot list" in completed.stderr


def test_proof_passes_database_credentials_by_environment_name_only() -> None:
    source = (REPO / SCRIPT).read_text(encoding="utf-8")
    assert "docker compose" not in source.replace("docker compose --project-name", "")
    assert not re.search(r"-e\s+\"?[A-Z_]+=\$", source)
