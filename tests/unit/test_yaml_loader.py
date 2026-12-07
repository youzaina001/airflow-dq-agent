"""YAML registry loader: pydantic models validate adopter files without a fork."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
import yaml

from airflow_dq_agent import load_registry
from airflow_dq_agent.contracts import CandidateAction, Proposal, QualityEvidence, TargetSet
from airflow_dq_agent.contracts.tables import TABLE_CONTRACTS, get_table_contract
from airflow_dq_agent.evals import evaluate_plan, evaluate_proposal
from airflow_dq_agent.lineage.graph import LINEAGE, get_lineage
from airflow_dq_agent.load import use_registry
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.quality import run_suite_on_frames
from airflow_dq_agent.quality.registry import CHECK_SPECS, get_check_spec

_INVOICE_YAML = """\
tables:
  - table: ext_invoice
    grain: one row per invoice_id
    description: Adopter-owned invoice header.
    primary_key: [invoice_id]
    columns:
      - name: invoice_id
        dtype: int64
        unique: true
      - name: amount
        dtype: float64
        nullable: true
checks:
  - check_id: ext_invoice.amount.completeness
    table: ext_invoice
    column: amount
    dimension: completeness
    description: amount must be present
    policies:
      - action_id: quarantine_nulls
"""


_FK_YAML = """\
tables:
  - table: parent
    grain: one row per parent_id
    description: Adopter parent.
    primary_key: [parent_id]
    columns:
      - name: parent_id
        dtype: int64
        unique: true
  - table: child
    grain: one row per child_id
    description: Adopter child linked by FK.
    primary_key: [child_id]
    columns:
      - name: child_id
        dtype: int64
        unique: true
      - name: parent_id
        dtype: int64
    foreign_keys:
      - [parent_id, parent, parent_id]
"""


@pytest.fixture(autouse=True)
def restore_registries() -> None:
    contracts = dict(TABLE_CONTRACTS)
    checks = dict(CHECK_SPECS)
    lineage_edges = list(LINEAGE.edges)
    yield
    TABLE_CONTRACTS.clear()
    TABLE_CONTRACTS.update(contracts)
    CHECK_SPECS.clear()
    CHECK_SPECS.update(checks)
    LINEAGE.edges[:] = lineage_edges


def test_examples_warehouse_yaml_loads() -> None:
    load_registry(Path(__file__).resolve().parents[2] / "examples" / "my_warehouse.yaml")
    assert get_table_contract("ext_invoice").primary_key == ["invoice_id"]
    assert get_check_spec("ext_invoice.amount.completeness").rule_for("quarantine_nulls")


def test_load_registry_registers_tables_and_checks(tmp_path: Path) -> None:
    path = tmp_path / "registry.yaml"
    path.write_text(_INVOICE_YAML)

    load_registry(path)

    contract = get_table_contract("ext_invoice")
    assert contract.primary_key == ["invoice_id"]
    assert contract.column("amount").nullable is True
    spec = get_check_spec("ext_invoice.amount.completeness")
    assert spec.table == "ext_invoice"
    assert spec.rule_for("quarantine_nulls") is not None


def test_load_registry_names_the_offending_field(tmp_path: Path) -> None:
    path = tmp_path / "bad.yaml"
    path.write_text(
        """\
tables:
  - table: ext_invoice
    grain: one row per invoice_id
    description: broken dtype
    primary_key: [invoice_id]
    columns:
      - name: invoice_id
        dtype: not_a_type
"""
    )

    with pytest.raises(ValueError, match=r"bad\.yaml: tables\.0\.columns\.0\.dtype:") as caught:
        load_registry(path)
    assert "not_a_type" in str(caught.value) or "dtype" in str(caught.value)


def test_load_registry_names_a_missing_check_field(tmp_path: Path) -> None:
    path = tmp_path / "bad-check.yaml"
    path.write_text(
        """\
tables:
  - table: ext_invoice
    grain: one row per invoice_id
    description: invoice
    primary_key: [invoice_id]
    columns:
      - name: invoice_id
        dtype: int64
checks:
  - table: ext_invoice
    column: invoice_id
    dimension: completeness
    description: missing check_id
"""
    )

    with pytest.raises(ValueError, match=r"bad-check\.yaml: checks\.0\.check_id:"):
        load_registry(path)


@pytest.mark.parametrize(("section", "field"), [("tables", "table"), ("checks", "check_id")])
def test_load_registry_names_duplicate_registration_field(
    tmp_path: Path, section: str, field: str
) -> None:
    path = tmp_path / "duplicate.yaml"
    document = yaml.safe_load(_INVOICE_YAML)
    document[section].append(document[section][0])
    path.write_text(yaml.safe_dump(document))

    with pytest.raises(ValueError, match=rf"duplicate\.yaml: {section}\.1\.{field}:"):
        load_registry(path)


def test_load_registry_names_unknown_action_field(tmp_path: Path) -> None:
    path = tmp_path / "unknown-action.yaml"
    document = yaml.safe_load(_INVOICE_YAML)
    document["checks"][0]["policies"].append({"action_id": "unknown_action"})
    path.write_text(yaml.safe_dump(document))

    with pytest.raises(
        ValueError, match=r"unknown-action\.yaml: checks\.0\.policies\.1\.action_id:"
    ):
        load_registry(path)


def test_load_registry_names_unknown_table_field(tmp_path: Path) -> None:
    path = tmp_path / "unknown-table.yaml"
    document = yaml.safe_load(_INVOICE_YAML)
    document["checks"][0]["table"] = "missing_table"
    path.write_text(yaml.safe_dump(document))

    with pytest.raises(ValueError, match=r"unknown-table\.yaml: checks\.0\.table:"):
        load_registry(path)


@pytest.mark.parametrize("failure", ["duplicate_table", "missing_check_id", "unknown_action"])
def test_failed_load_preserves_registries_and_allows_corrected_retry(
    tmp_path: Path, failure: str
) -> None:
    path = tmp_path / "retry.yaml"
    contracts = dict(TABLE_CONTRACTS)
    checks = dict(CHECK_SPECS)
    document = yaml.safe_load(_INVOICE_YAML)
    if failure == "duplicate_table":
        document["tables"].append(document["tables"][0])
    else:
        broken_check = dict(document["checks"][0])
        if failure == "missing_check_id":
            del broken_check["check_id"]
        else:
            broken_check["check_id"] = "ext_invoice.amount.invalid_action"
            broken_check["policies"] = [{"action_id": "unknown_action"}]
        document["checks"].append(broken_check)
    path.write_text(yaml.safe_dump(document))

    with pytest.raises(ValueError):
        load_registry(path)

    assert contracts == TABLE_CONTRACTS
    assert checks == CHECK_SPECS
    path.write_text(_INVOICE_YAML)
    load_registry(path)
    assert get_table_contract("ext_invoice").primary_key == ["invoice_id"]
    assert get_check_spec("ext_invoice.amount.completeness").table == "ext_invoice"


class _TargetSets:
    warehouse_environment_id = "localhost:5433/warehouse"

    def resolve(self, **_: object) -> TargetSet:
        return TargetSet(count=1, fingerprint="targets:ext-invoice-yaml-v1")


def test_yaml_registry_compiles_and_evaluates(tmp_path: Path) -> None:
    path = tmp_path / "registry.yaml"
    path.write_text(_INVOICE_YAML)
    load_registry(path)

    frames = {"ext_invoice": pl.DataFrame({"invoice_id": [1, 2], "amount": [10.0, None]})}
    report = run_suite_on_frames(frames)
    failed = report.get("ext_invoice.amount.completeness")
    assert failed is not None
    scoped = report.model_copy(update={"checks": [failed]})
    candidate = Proposal(
        summary="Quarantine invoices with a missing amount.",
        root_cause_hypothesis="The source omitted a required amount.",
        candidate_actions=[
            CandidateAction(
                action_id="quarantine_nulls",
                evidence=[
                    QualityEvidence(check_id=failed.check_id, contract_id=failed.contract_id)
                ],
                rationale="Preserve source rows while routing the failed target set for review.",
            )
        ],
        confidence=0.8,
    )

    assert evaluate_proposal(scoped, candidate).passed
    plan = compile_remediation_plan(scoped, candidate, target_sets=_TargetSets())
    assert plan.blocked is False
    assert plan.items[0].kind == "executable"
    assert plan.items[0].table == "ext_invoice"
    assert evaluate_plan(plan).passed


def test_yaml_registry_derives_fk_lineage_at_read_time(tmp_path: Path) -> None:
    path = tmp_path / "fk-registry.yaml"
    path.write_text(_FK_YAML)
    load_registry(path)

    child = get_lineage("child")
    assert child["upstream"] == ["parent"]
    assert child["downstream"] == []
    parent = get_lineage("parent")
    assert parent["downstream"] == ["child"]
    assert parent["upstream"] == []


def test_use_registry_clears_prior_demo_pipeline_edges(tmp_path: Path) -> None:
    assert any(edge.kind == "pipeline" for edge in LINEAGE.edges)

    path = tmp_path / "fk-registry.yaml"
    path.write_text(_FK_YAML)
    use_registry(path)

    assert LINEAGE.edges == []
    assert get_lineage("child")["upstream"] == ["parent"]
    assert not any(edge.source.startswith("stg_") for edge in LINEAGE.edges)


def test_yaml_loader_supports_custom_orphans_dedupe_and_opt_in_null_fill(
    tmp_path: Path,
) -> None:
    good_path = tmp_path / "custom-domains.yaml"
    good_path.write_text(
        """\
tables:
  - table: ext_parent
    grain: one row per parent_sk
    description: Custom parent dimension.
    primary_key: [parent_sk]
    columns:
      - name: parent_sk
        dtype: int64
        unique: true
  - table: ext_child
    grain: one row per child_sk
    description: Custom child table with opt-in null_fill.
    primary_key: [child_sk]
    allow_null_fill: true
    foreign_keys:
      - [parent_sk, ext_parent, parent_sk]
    columns:
      - name: child_sk
        dtype: int64
        unique: true
      - name: parent_sk
        dtype: int64
      - name: biz_ref
        dtype: utf8
      - name: category
        dtype: utf8
        nullable: true
        allowed_values: [A, B, unknown]
checks:
  - check_id: ext_child.parent_sk.referential_integrity
    table: ext_child
    column: parent_sk
    dimension: referential_integrity
    description: parent_sk must exist in ext_parent
    policies:
      - action_id: quarantine_orphans
  - check_id: ext_child.biz_ref.uniqueness
    table: ext_child
    column: biz_ref
    dimension: uniqueness
    description: biz_ref must be unique
    business_key: [biz_ref]
    policies:
      - action_id: dedupe_keep_min_pk
        parameters:
          business_key: [biz_ref]
  - check_id: ext_child.category.completeness
    table: ext_child
    column: category
    dimension: completeness
    description: category must be present
    policies:
      - action_id: null_fill
        parameters:
          fill_value: unknown
"""
    )
    use_registry(good_path)

    report = run_suite_on_frames(
        {
            "ext_parent": pl.DataFrame({"parent_sk": [1]}),
            "ext_child": pl.DataFrame(
                {
                    "child_sk": [10, 11, 12, 13],
                    "parent_sk": [1, 99, 1, 1],
                    "biz_ref": ["R1", "R2", "R1", "R3"],
                    "category": pl.Series("category", ["A", "B", "C", None], dtype=pl.String),
                }
            ),
        }
    )
    assert len(report.failed_checks) == 3

    class _KeyAwareTargetSets:
        warehouse_environment_id = "localhost:5433/warehouse"

        def __init__(self, keys_by_action: dict[str, frozenset[tuple[int, ...]]]) -> None:
            self._keys_by_action = keys_by_action

        def resolve(self, *, action_id: str, **_: object) -> TargetSet:
            keys = self._keys_by_action[action_id]
            return TargetSet(count=len(keys), fingerprint=f"targets:{action_id}:{len(keys)}")

        def resolve_with_keys(
            self, *, action_id: str, **_: object
        ) -> tuple[TargetSet, frozenset[tuple[int, ...]]]:
            return self.resolve(action_id=action_id), self._keys_by_action[action_id]

    proposal = Proposal(
        summary="Remediate custom orphan, duplicate, and null category checks.",
        root_cause_hypothesis="Synthetic test failures across all three checks.",
        candidate_actions=[
            CandidateAction(
                action_id="quarantine_orphans",
                evidence=[
                    QualityEvidence(
                        check_id="ext_child.parent_sk.referential_integrity",
                        contract_id="warehouse.ext_child",
                    )
                ],
                rationale="Quarantine orphan parent_sk rows.",
            ),
            CandidateAction(
                action_id="dedupe_keep_min_pk",
                evidence=[
                    QualityEvidence(
                        check_id="ext_child.biz_ref.uniqueness",
                        contract_id="warehouse.ext_child",
                    )
                ],
                rationale="Quarantine duplicate biz_ref rows.",
            ),
            CandidateAction(
                action_id="null_fill",
                evidence=[
                    QualityEvidence(
                        check_id="ext_child.category.completeness",
                        contract_id="warehouse.ext_child",
                    )
                ],
                rationale="Fill missing category under opt-in contract.",
            ),
        ],
        confidence=0.9,
    )
    assert evaluate_proposal(report, proposal).passed is True
    disjoint_targets = _KeyAwareTargetSets(
        {
            "quarantine_orphans": frozenset({(11,)}),
            "dedupe_keep_min_pk": frozenset({(12,)}),
            "null_fill": frozenset({(13,)}),
        }
    )
    plan = compile_remediation_plan(report, proposal, target_sets=disjoint_targets)
    assert plan.blocked is False
    assert len(plan.items) == 3

    colliding_targets = _KeyAwareTargetSets(
        {
            "quarantine_orphans": frozenset({(11,)}),
            "dedupe_keep_min_pk": frozenset({(11,)}),
            "null_fill": frozenset({(13,)}),
        }
    )
    colliding_plan = compile_remediation_plan(report, proposal, target_sets=colliding_targets)
    assert colliding_plan.blocked is True

    saved_contracts = dict(TABLE_CONTRACTS)
    saved_checks = dict(CHECK_SPECS)
    closed_path = tmp_path / "closed-null-fill.yaml"
    closed_path.write_text(
        """\
tables:
  - table: ext_child_closed
    grain: one row per child_sk
    description: Custom table without allow_null_fill opt-in.
    primary_key: [child_sk]
    columns:
      - name: child_sk
        dtype: int64
        unique: true
      - name: category
        dtype: utf8
        nullable: true
checks:
  - check_id: ext_child_closed.category.completeness
    table: ext_child_closed
    column: category
    dimension: completeness
    description: category must be present
    policies:
      - action_id: null_fill
        parameters:
          fill_value: unknown
"""
    )
    with pytest.raises(ValueError, match="not allowed on ext_child_closed"):
        load_registry(closed_path)
    assert saved_contracts == TABLE_CONTRACTS
    assert saved_checks == CHECK_SPECS
