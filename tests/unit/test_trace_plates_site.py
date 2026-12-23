from __future__ import annotations

import inspect
import json
import re
from pathlib import Path

from airflow_dq_agent.contracts.models import AuditEvent

REPO = Path(__file__).resolve().parents[2]
SAMPLE = REPO / "evals/fixtures/traces/demo-stub-trace.jsonl"
INDEX = REPO / "site/index.html"
README = REPO / "README.md"
EVIDENCE = REPO / "docs/release-evidence.md"

HOSTED_WALKTHROUGH = "https://airflow-dq-agent.pages.dev/walkthrough"
SKIP_CAUSE_APPLY_OFF = "APPLY_MODE=off does not request human approval"
SKIP_CAUSE_NO_PLAN = "No passing executable remediation plan requires approval"

OBSERVED_RUN_ID = "10d68b40e1fd4d8d88260786d8f48d7f"
OBSERVED_REPORT_EVENT = "9edb693b51f840fb8bd516a6235043ba"
OBSERVED_CANDIDATE_EVENT = "4ee58210d3a34aa8bdb81872160665fd"


def _sample_events() -> list[dict[str, object]]:
    assert SAMPLE.is_file(), f"trace sample missing: {SAMPLE}"
    lines = [line for line in SAMPLE.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [json.loads(line) for line in lines]


def test_trace_sample_has_observed_markers_only() -> None:
    events = _sample_events()
    text = SAMPLE.read_text(encoding="utf-8")
    parsed = [AuditEvent.model_validate(event) for event in events]
    assert [event.event_id for event in parsed] == [OBSERVED_REPORT_EVENT, OBSERVED_CANDIDATE_EVENT]
    assert [event["kind"] for event in events] == [
        "quality_report",
        "candidate_proposal",
    ]
    assert all(event["quality_run_id"] == OBSERVED_RUN_ID for event in events)
    assert events[0]["event_id"] == OBSERVED_REPORT_EVENT
    assert events[1]["event_id"] == OBSERVED_CANDIDATE_EVENT
    assert events[1]["predecessor_ids"] == [OBSERVED_REPORT_EVENT]
    assert events[0]["predecessor_ids"] == []
    assert events[0]["proposal_id"] is None
    assert events[1]["proposal_id"]
    assert str(events[0]["occurred_at"]).startswith("2026-12-10T08:33:58")
    assert str(events[1]["occurred_at"]).startswith("2026-12-10T08:33:58")
    for forbidden in ("/home/", "/tmp/", "postgresql://", "password", "secret"):
        assert forbidden not in text.lower(), f"sample leaks {forbidden!r}"


def test_site_plates_are_drawn_labelled_and_script_free() -> None:
    html = INDEX.read_text(encoding="utf-8")
    assert "<script" not in html.lower()
    assert "<img" not in html.lower()
    plates = re.findall(r"<svg\b[^>]*>", html)
    assert len(plates) >= 3, "expected at least three drawn plates"
    labels = []
    for plate in plates:
        match = re.search(r'aria-label="([^"]+)"', plate)
        assert match is not None and match.group(1).strip(), f"plate lacks label: {plate}"
        assert 'role="img"' in plate
        labels.append(match.group(1))
    assert len(set(labels)) == len(labels), "plate labels must be distinct"
    # Facts from the observed run, present in static text without JavaScript.
    plates_html = html[html.index('id="trace"') :]
    for marker in (
        "quality_report",
        "candidate_proposal",
        "11 passed, 12 failed, 0 errors",
        "12 action request(s)",
        "mode=stub",
        "apply skipped (APPLY_MODE=off)",
        OBSERVED_RUN_ID,
    ):
        assert marker in plates_html, f"timeline facts missing {marker!r}"


def test_site_names_both_dq_daily_skip_causes() -> None:
    dag = (REPO / "dags/dq_daily.py").read_text(encoding="utf-8")
    assert SKIP_CAUSE_APPLY_OFF in dag
    assert SKIP_CAUSE_NO_PLAN in dag
    html = INDEX.read_text(encoding="utf-8")
    assert SKIP_CAUSE_APPLY_OFF in html
    assert SKIP_CAUSE_NO_PLAN in html
    assert "Reject or Timeout skips it" in html
    assert "airflow-timeout" in html


def test_hosted_walkthrough_url_published_and_receipted() -> None:
    assert HOSTED_WALKTHROUGH in README.read_text(encoding="utf-8")
    assert HOSTED_WALKTHROUGH in INDEX.read_text(encoding="utf-8")
    evidence = EVIDENCE.read_text(encoding="utf-8")
    assert HOSTED_WALKTHROUGH in evidence
    assert "verified live 2026-12-10" in evidence


def test_guides_warn_about_the_public_demo_login_before_real_databases() -> None:
    guide = " ".join((INDEX.parent / "walkthrough.html").read_text(encoding="utf-8").split())
    readme = " ".join(README.read_text(encoding="utf-8").split())
    assert "This login is public" in readme
    warning = guide.index("The demo login of Airflow is public")
    assert warning < guide.index("docker compose up -d airflow-apiserver")


def test_walkthrough_explains_neon_cost_limits_before_setup() -> None:
    guide = (INDEX.parent / "walkthrough.html").read_text(encoding="utf-8")
    before_setup = guide.split("dq-agent setup --dsn", 1)[0]
    assert "free plan" in before_setup
    assert "do not add a payment method" in before_setup
    assert "monthly compute quota" in before_setup
    assert "suspends compute without charging you" in before_setup


def test_saved_trace_and_separate_invoice_example_are_reachable_before_setup() -> None:
    landing = INDEX.read_text(encoding="utf-8")
    guide = (INDEX.parent / "walkthrough.html").read_text(encoding="utf-8")
    assert landing.count('id="trace"') == 1
    assert 'href="index.html#trace"' in guide.split("<pre>", 1)[0]
    for page in (landing, guide):
        assert 'href="https://youzaina.fr/#run-airflow"' in page
        assert "102" in page and "104" in page
    assert "CLI output" in landing and "two audit events" in landing
    assert "ordered primary keys" in landing


def test_same_count_scenario_points_to_the_restricted_postgres_test() -> None:
    landing = INDEX.read_text(encoding="utf-8")
    guide = (INDEX.parent / "walkthrough.html").read_text(encoding="utf-8")
    readme = README.read_text(encoding="utf-8")
    for page in (landing, guide, readme):
        assert "102 and 103" in page
        assert "test_restricted_airflow_quarantine.py" in page
    assert 'href="#invoice"' in landing.split('id="trace"', 1)[0]
    assert "apply_failed" in landing
    assert "same_count" in guide
    assert (
        "TEST_WAREHOUSE_DSN= .venv/bin/python -m pytest -q "
        "tests/integration/test_restricted_airflow_quarantine.py "
        "-k 'approved_external or same_count'"
    ) in readme.splitlines()


def test_documented_invoice_cases_require_postgres() -> None:
    from tests.integration import test_restricted_airflow_quarantine as quarantine

    selected = {
        name: inspect.signature(test).parameters
        for name, test in vars(quarantine).items()
        if name.startswith("test_") and ("approved_external" in name or "same_count" in name)
    }
    assert len(selected) == 2
    for name, fixtures in selected.items():
        assert "required_warehouse_dsn" in fixtures, name
        assert "warehouse_dsn" not in fixtures, name
