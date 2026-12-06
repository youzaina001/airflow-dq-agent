"""Configured Shadow Review wording shared by the CLI and the bundled DAG."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sqlalchemy.engine import make_url

from airflow_dq_agent.action_definitions import get_governed_action
from airflow_dq_agent.config import Settings
from airflow_dq_agent.contracts.models import ApprovalReview, NonExecutablePlanItem, RemediationPlan
from airflow_dq_agent.contracts.tables import get_table_contract
from airflow_dq_agent.planning.review import target_membership_label
from airflow_dq_agent.quality.registry import get_check_spec

EMPTY_SUITE = (
    "suite: incomplete: 0 passed, 0 failed, 0 errors; no checks ran\n"
    "next: correct check execution or configuration; do not review a remediation plan"
)


def configuration_error(settings: Settings) -> str | None:
    """Return the reason a configured Shadow Review must not start."""
    if not settings.trace_postgres:
        return (
            "Shadow Review requires PostgreSQL Audit Lineage; "
            "set TRACE_POSTGRES=true. JSONL-only is not a completed Shadow Review."
        )
    if not settings.read_dsn or not settings.audit_dsn:
        return "Shadow Review requires READ_DSN and AUDIT_DSN"
    try:
        read_user = make_url(settings.read_dsn).username
        audit_user = make_url(settings.audit_dsn).username
    except Exception:
        return "Shadow Review requires READ_DSN and AUDIT_DSN"
    if not read_user or not audit_user or read_user == audit_user:
        return "Shadow Review requires distinct read and audit logins"
    return None


def render_shadow_review(prepared: Mapping[str, Any]) -> str:
    """Lead with the adopter effect; keep fingerprints as audit details."""
    review = ApprovalReview.model_validate(prepared["approval_review"])
    plan = RemediationPlan.model_validate(prepared["plan"])
    reasons = plan.blocked_reasons
    lines = ["Shadow Review"]
    if review.items:
        for item in review.items:
            action = get_governed_action(item.action_id)
            lines.append(f"Table: {get_table_contract(item.table).qualified}")
            lines.append(f"Failed checks: {', '.join(item.evidence_check_ids)}")
            lines.append(f"Proposed effect: {item.effect or action.metadata.description}")
            lines.append(f"Exact target count: {item.target_count}")
            if item.target_membership == "duplicate_extras_keep_min_pk":
                lines.append(
                    f"Target membership: {target_membership_label(item.target_membership)}"
                )
            lines.append(f"Risk: {action.metadata.destructive_rank.value}")
            if item.reversible:
                lines.append("Reversibility: reversible")
            elif item.reversibility:
                lines.append(f"Reversibility: not reversible ({item.reversibility})")
            else:
                lines.append("Reversibility: not reversible")
    for blocked_item in plan.items:
        if not isinstance(blocked_item, NonExecutablePlanItem):
            continue
        tables = sorted(
            {
                get_table_contract(get_check_spec(e.check_id).table).qualified
                for e in blocked_item.evidence
            }
        )
        lines.extend(
            [
                f"Table: {', '.join(tables)}",
                f"Failed checks: {', '.join(e.check_id for e in blocked_item.evidence)}",
                "Proposed effect: unavailable (blocked)",
                "Exact target count: unavailable (blocked)",
                "Risk: unavailable (blocked)",
                "Reversibility: unavailable (blocked)",
            ]
        )
    if not plan.items:
        lines.extend(
            [
                "Table: none",
                "Failed checks: none",
                "Proposed effect: none",
                "Exact target count: 0",
                "Risk: none",
                "Reversibility: not applicable",
            ]
        )
    if reasons:
        lines.append("Blocked: " + "; ".join(str(reason) for reason in reasons))
    lines.append(f"Expiry guidance: {review.expiry_guidance}")
    if review.evaluation_passed and review.items:
        has_source_update = any(item.effect_kind == "source_update" for item in review.items)
        has_quarantine_copy = any(item.effect_kind == "quarantine_copy" for item in review.items)
        if has_source_update and not has_quarantine_copy:
            lines.append(
                "Next: the Shadow Review was recorded. No Human Decision or Apply Admission "
                "was created. This plan proposes an in-place source UPDATE; no source rows "
                "were changed."
            )
        elif has_source_update and has_quarantine_copy:
            lines.append(
                "Next: the Shadow Review was recorded. No Human Decision or Apply Admission "
                "was created. This plan proposes both an in-place source UPDATE and quarantine "
                "copies; no warehouse rows were changed."
            )
        else:
            lines.append(
                "Next: the Shadow Review was recorded. No Human Decision or Apply Admission "
                "was created. Quarantine copies rows into dq.quarantine_rows and does not "
                "repair source data."
            )
    elif review.evaluation_passed:
        lines.append(
            "Next: no remediation is required. No Human Decision or Apply Admission was created."
        )
    else:
        lines.append("Next: do not request a Human Decision.")
    lines.extend(
        [
            "Audit details:",
            f"Plan id: {review.plan_id}",
            f"Plan fingerprint: {review.plan_fingerprint}",
            f"Review fingerprint: {review.fingerprint}",
            f"Quality run: {review.quality_run_id}",
            f"Evaluation id: {review.evaluation_id}",
            f"Evaluation fingerprint: {review.evaluation_fingerprint}",
        ]
    )
    return "\n".join(lines)
