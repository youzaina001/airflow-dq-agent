"""The Verifier interface, exercised only through ``airflow_dq_agent.verifier``."""

from __future__ import annotations

from typing import Any

from airflow_dq_agent.config import Settings
from airflow_dq_agent.contracts import Proposal, QualitySuiteReport, TargetSet
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS
from airflow_dq_agent.demo import green_report, seeded_failure_report
from airflow_dq_agent.lineage.graph import LINEAGE
from airflow_dq_agent.quality.registry import CHECK_SPECS
from airflow_dq_agent.verifier import (
    KeyAwareTargetSetResolver,
    clear_registry,
    fingerprint_target_rows,
    preserved_registry,
    stub_proposal,
    verify_proposal,
)

_SETTINGS = Settings(_env_file=None)


class _DistinctTargets:
    """One distinct target set per failed check, like disjoint warehouse rows."""

    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, *, check_id: str, **_: object) -> TargetSet:
        return TargetSet(count=1, fingerprint=f"targets:{check_id}")


class _SharedKeyTargets(_DistinctTargets):
    """Every check resolves to the same primary key, so mutating steps overlap."""

    def resolve_with_keys(
        self, *, check_id: str, **_: object
    ) -> tuple[TargetSet, frozenset[tuple[Any, ...]]]:
        return TargetSet(count=1, fingerprint=f"targets:{check_id}"), frozenset({(1,)})


def _drop_table(report: QualitySuiteReport) -> Proposal:
    check = report.failed_checks[0]
    return Proposal.model_validate(
        {
            "summary": "Remove the table.",
            "root_cause_hypothesis": "Duplicates.",
            "candidate_actions": [
                {
                    "action_id": "DROP TABLE fact_orders",
                    "evidence": [{"check_id": check.check_id, "contract_id": check.contract_id}],
                    "rationale": "Destructive fixture.",
                }
            ],
            "confidence": 0.5,
        }
    )


def test_rule_baseline_is_authorized_against_disjoint_targets() -> None:
    report = seeded_failure_report()

    verdict = verify_proposal(
        report, stub_proposal(report), target_sets=_DistinctTargets(), settings=_SETTINGS
    )

    assert verdict.authorized is True
    assert verdict.refusal_reasons == ()
    assert verdict.plan is not None
    assert {item.evidence[0].check_id for item in verdict.plan.items} == set(
        report.failing_check_ids
    )


def test_refused_candidate_is_never_compiled() -> None:
    report = seeded_failure_report()

    verdict = verify_proposal(
        report, _drop_table(report), target_sets=_DistinctTargets(), settings=_SETTINGS
    )

    assert verdict.authorized is False
    assert verdict.plan is None
    assert verdict.plan_evaluation is None
    assert verdict.refusal_reasons == tuple(verdict.candidate_evaluation.blocked_reasons)
    assert any("destructive_risk" in reason for reason in verdict.refusal_reasons)


def test_overlapping_targets_block_the_plan_and_name_the_reason() -> None:
    report = seeded_failure_report()
    resolver = _SharedKeyTargets()
    assert isinstance(resolver, KeyAwareTargetSetResolver)

    verdict = verify_proposal(
        report, stub_proposal(report), target_sets=resolver, settings=_SETTINGS
    )

    assert verdict.candidate_evaluation.passed is True
    assert verdict.authorized is False
    assert "overlapping remediation target sets share primary keys" in verdict.refusal_reasons


def test_a_proposal_payload_gets_the_same_verdict_as_the_model() -> None:
    report = seeded_failure_report()
    proposal = stub_proposal(report)

    as_model = verify_proposal(
        report, proposal, target_sets=_SharedKeyTargets(), settings=_SETTINGS
    )
    as_payload = verify_proposal(
        report,
        proposal.model_dump(mode="json"),
        target_sets=_SharedKeyTargets(),
        settings=_SETTINGS,
    )

    assert as_payload.refusal_reasons == as_model.refusal_reasons


def test_rule_baseline_abstains_on_a_green_report() -> None:
    proposal = stub_proposal(green_report())

    assert proposal.candidate_actions == []
    assert proposal.do_not_apply_reasons == ["all checks passed"]


def test_target_fingerprint_depends_on_table_and_rows() -> None:
    rows = [(1,), (2,)]

    assert fingerprint_target_rows("fact_orders", rows) == fingerprint_target_rows(
        "fact_orders", list(rows)
    )
    assert fingerprint_target_rows("fact_orders", rows) != fingerprint_target_rows(
        "dim_customer", rows
    )
    assert fingerprint_target_rows("fact_orders", rows) != fingerprint_target_rows(
        "fact_orders", rows[:1]
    )


def test_preserved_registry_restores_every_catalog() -> None:
    contracts, checks, edges = dict(TABLE_CONTRACTS), dict(CHECK_SPECS), list(LINEAGE.edges)
    assert contracts and checks and edges

    with preserved_registry():
        clear_registry()
        assert not TABLE_CONTRACTS
        assert not CHECK_SPECS
        assert not LINEAGE.edges

    assert dict(TABLE_CONTRACTS) == contracts
    assert dict(CHECK_SPECS) == checks
    assert list(LINEAGE.edges) == edges
