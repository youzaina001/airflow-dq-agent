import pytest
from tests.null_fill_helpers import opt_in_null_fill

from airflow_dq_agent.action_definitions import (
    get_governed_action,
    list_remediation_actions,
)
from airflow_dq_agent.catalog import (
    get_check,
    get_lineage,
    get_remediation,
    get_table_contract,
    list_remediations,
    list_tables,
)
from airflow_dq_agent.contracts.models import Dimension
from airflow_dq_agent.contracts.tables import (
    TABLE_CONTRACTS,
    ColumnContract,
    TableContract,
    register_contract,
)
from airflow_dq_agent.quality.registry import (
    CHECK_SPECS,
    CheckPolicy,
    CheckSpec,
    get_check_spec,
    register_check,
)


def test_catalog_reads_are_contract_backed() -> None:
    assert len(list_tables()) == 8
    assert get_table_contract("warehouse.fact_orders")["primary_key"] == ["order_id"]
    assert get_check("fact_orders.status.validity")["table"] == "fact_orders"
    assert get_lineage("fact_orders")["upstream"]
    assert get_remediation("quarantine_invalids")["mutates"] is True


def test_governed_action_registry_is_the_single_source_of_catalogued_metadata() -> None:
    actions = list_remediation_actions()

    assert {action.action_id for action in actions} == {
        "dedupe_keep_min_pk",
        "no_op_alert",
        "null_fill",
        "quarantine_invalids",
        "quarantine_nulls",
        "quarantine_orphans",
        "schema_drift_ticket",
    }
    assert get_governed_action("quarantine_nulls").metadata in actions


def test_governed_action_validates_controlled_params() -> None:
    action = get_governed_action("quarantine_invalids")

    assert not action.validate_params(
        "fact_orders",
        {
            "check_id": "fact_orders.status.validity",
            "column": "status",
            "pk_column": "order_id",
        },
    )
    assert action.validate_params(
        "fact_orders",
        {
            "check_id": "fact_orders.status.validity",
            "column": "currency",
            "pk_column": "order_id",
        },
    )


_ACTION_CASES = {
    "no_op_alert": ("fact_orders", {"check_id": "fact_orders.total_amount.completeness"}),
    "quarantine_nulls": (
        "fact_orders",
        {"column": "total_amount", "pk_column": "order_id"},
    ),
    "quarantine_invalids": (
        "fact_orders",
        {
            "check_id": "fact_orders.status.validity",
            "column": "status",
            "pk_column": "order_id",
        },
    ),
    "null_fill": ("fact_orders", {"column": "total_amount", "fill_value": 0.0}),
    "quarantine_orphans": (
        "fact_orders",
        {
            "fk_column": "customer_sk",
            "ref_table": "dim_customer",
            "ref_column": "customer_sk",
            "pk_column": "order_id",
        },
    ),
    "dedupe_keep_min_pk": (
        "fact_orders",
        {"business_key": ["customer_sk", "order_ts"], "pk_column": "order_id"},
    ),
    "schema_drift_ticket": ("fact_orders", {"check_id": "fact_orders.schema_drift"}),
}


_DERIVATION_CASES = {
    "no_op_alert": (
        CheckSpec(
            check_id="fact_orders.total_amount.alert",
            table="fact_orders",
            column="total_amount",
            dimension=Dimension.COMPLETENESS,
            description="A reviewed alert policy records the failure.",
            policies=[CheckPolicy(action_id="no_op_alert")],
        ),
        {"check_id": "fact_orders.total_amount.alert"},
    ),
    "quarantine_nulls": (
        get_check_spec("fact_orders.total_amount.completeness"),
        {"column": "total_amount", "pk_column": "order_id"},
    ),
    "quarantine_invalids": (
        get_check_spec("fact_orders.status.validity"),
        {
            "check_id": "fact_orders.status.validity",
            "column": "status",
            "pk_column": "order_id",
        },
    ),
    "null_fill": (
        CheckSpec(
            check_id="fact_orders.total_amount.null_fill",
            table="fact_orders",
            column="total_amount",
            dimension=Dimension.COMPLETENESS,
            description="A reviewed fill policy supplies the controlled value.",
            policies=[CheckPolicy(action_id="null_fill", parameters={"fill_value": 0.0})],
        ),
        {"column": "total_amount", "fill_value": 0.0},
    ),
    "quarantine_orphans": (
        get_check_spec("fact_orders.customer_sk.referential_integrity"),
        {
            "fk_column": "customer_sk",
            "ref_table": "dim_customer",
            "ref_column": "customer_sk",
            "pk_column": "order_id",
        },
    ),
    "dedupe_keep_min_pk": (
        get_check_spec("fact_orders.order_nk.uniqueness"),
        {"business_key": ["customer_sk", "order_ts"], "pk_column": "order_id"},
    ),
    "schema_drift_ticket": (
        get_check_spec("fact_orders.schema_drift"),
        {"check_id": "fact_orders.schema_drift"},
    ),
}


@pytest.mark.parametrize(
    ("action_id", "spec", "expected_params"),
    [
        (action_id, spec, expected_params)
        for action_id, (spec, expected_params) in _DERIVATION_CASES.items()
    ],
)
def test_every_governed_action_derives_its_controlled_params(
    action_id: str,
    spec: CheckSpec,
    expected_params: dict[str, object],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if action_id == "null_fill":
        opt_in_null_fill(monkeypatch, spec.table)
    governed = get_governed_action(action_id)
    assert governed.derive_params(spec) == expected_params
    expected_refs = ("dim_customer",) if action_id == "quarantine_orphans" else ()
    assert governed.referenced_tables(spec) == expected_refs


def test_quarantine_orphans_referenced_tables_fails_closed_without_fk() -> None:
    non_fk_spec = get_check_spec("fact_orders.total_amount.completeness")
    with pytest.raises(ValueError, match="not a contracted foreign key"):
        get_governed_action("quarantine_orphans").referenced_tables(non_fk_spec)


@pytest.mark.parametrize(
    ("action_id", "table", "params"),
    [(action_id, table, params) for action_id, (table, params) in _ACTION_CASES.items()],
)
def test_every_catalogued_action_owns_validation_and_rendering(
    action_id: str, table: str, params: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    if action_id == "null_fill":
        opt_in_null_fill(monkeypatch, table)
    action = get_governed_action(action_id)

    assert not action.validate_params(table, params)
    rendered = action.render(table=table, params=params, run_id="action-coverage")

    assert rendered.action_id == action_id
    assert rendered.table == table
    assert action.mutates == (action_id not in {"no_op_alert", "schema_drift_ticket"})


def test_action_coverage_cases_match_the_governed_action_registry() -> None:
    assert set(_ACTION_CASES) == {action.action_id for action in list_remediation_actions()}
    assert set(_DERIVATION_CASES) == {action.action_id for action in list_remediation_actions()}


def test_every_shipped_check_policy_derives_bindable_params() -> None:
    for spec in CHECK_SPECS.values():
        for policy in spec.policies:
            get_governed_action(policy.action_id).derive_params(spec)


def test_custom_tables_can_register_quarantine_orphans_and_dedupe_keep_min_pk() -> None:
    saved_contracts = dict(TABLE_CONTRACTS)
    saved_checks = dict(CHECK_SPECS)
    try:
        register_contract(
            TableContract(
                table="ext_account",
                grain="one row per account_sk",
                description="Custom account dimension.",
                primary_key=["account_sk"],
                columns=[
                    ColumnContract(name="account_sk", dtype="int64", unique=True),
                    ColumnContract(name="account_code", dtype="utf8", unique=True),
                ],
            )
        )
        register_contract(
            TableContract(
                table="ext_ledger_entry",
                grain="one row per entry_sk",
                description="Custom ledger fact table.",
                primary_key=["entry_sk"],
                foreign_keys=[("account_sk", "ext_account", "account_sk")],
                columns=[
                    ColumnContract(name="entry_sk", dtype="int64", unique=True),
                    ColumnContract(name="account_sk", dtype="int64"),
                    ColumnContract(name="external_ref", dtype="utf8"),
                ],
            )
        )

        orphan_spec = CheckSpec(
            check_id="ext_ledger_entry.account_sk.referential_integrity",
            table="ext_ledger_entry",
            column="account_sk",
            dimension=Dimension.REFERENTIAL_INTEGRITY,
            description="account_sk must resolve to ext_account",
            policies=[CheckPolicy(action_id="quarantine_orphans")],
        )
        dedupe_spec = CheckSpec(
            check_id="ext_ledger_entry.external_ref.uniqueness",
            table="ext_ledger_entry",
            column="external_ref",
            dimension=Dimension.UNIQUENESS,
            description="external_ref must be unique",
            business_key=["external_ref"],
            policies=[
                CheckPolicy(
                    action_id="dedupe_keep_min_pk",
                    parameters={"business_key": ["external_ref"]},
                )
            ],
        )
        register_check(orphan_spec)
        register_check(dedupe_spec)

        orphan_action = get_governed_action("quarantine_orphans")
        orphan_params = orphan_action.derive_params(orphan_spec)
        assert orphan_params == {
            "fk_column": "account_sk",
            "ref_table": "ext_account",
            "ref_column": "account_sk",
            "pk_column": "entry_sk",
        }
        assert orphan_action.validate_params("ext_ledger_entry", orphan_params) == []
        orphan_step = orphan_action.render(
            table="ext_ledger_entry", params=orphan_params, run_id="custom-orphan"
        )
        assert '"warehouse"."ext_account"' in orphan_step.sql

        dedupe_action = get_governed_action("dedupe_keep_min_pk")
        dedupe_params = dedupe_action.derive_params(dedupe_spec)
        assert dedupe_params == {
            "business_key": ["external_ref"],
            "pk_column": "entry_sk",
        }
        assert dedupe_action.validate_params("ext_ledger_entry", dedupe_params) == []
        dedupe_step = dedupe_action.render(
            table="ext_ledger_entry", params=dedupe_params, run_id="custom-dedupe"
        )
        assert '"warehouse"."ext_ledger_entry"' in dedupe_step.sql

        # Negative safety checks remain enforced on custom tables.
        assert orphan_action.validate_params(
            "ext_ledger_entry",
            {
                "fk_column": "external_ref",
                "ref_table": "ext_account",
                "ref_column": "account_sk",
                "pk_column": "entry_sk",
            },
        )
        assert dedupe_action.validate_params(
            "ext_ledger_entry",
            {"business_key": ["missing_col"], "pk_column": "entry_sk"},
        )
        register_contract(
            TableContract(
                table="ext_composite_pk",
                grain="composite PK table",
                description="Custom composite-PK table.",
                primary_key=["part_a", "part_b"],
                columns=[
                    ColumnContract(name="part_a", dtype="int64"),
                    ColumnContract(name="part_b", dtype="int64"),
                    ColumnContract(name="biz_key", dtype="utf8"),
                ],
            )
        )
        with pytest.raises(ValueError, match="single-column primary key"):
            CheckSpec(
                check_id="ext_composite_pk.biz_key.uniqueness",
                table="ext_composite_pk",
                column="biz_key",
                dimension=Dimension.UNIQUENESS,
                description="biz_key must be unique",
                business_key=["biz_key"],
                policies=[
                    CheckPolicy(
                        action_id="dedupe_keep_min_pk",
                        parameters={"business_key": ["biz_key"]},
                    )
                ],
            )
        assert "ext_composite_pk.biz_key.uniqueness" not in CHECK_SPECS
    finally:
        TABLE_CONTRACTS.clear()
        TABLE_CONTRACTS.update(saved_contracts)
        CHECK_SPECS.clear()
        CHECK_SPECS.update(saved_checks)


def test_catalog_remediation_metadata_pins_null_fill_opt_in_and_open_reversible_tables() -> None:
    null_fill_meta = get_remediation("null_fill")
    assert null_fill_meta["allowed_tables"] is None
    assert "TableContract.allow_null_fill=True" in str(null_fill_meta["notes"])
    assert get_remediation("quarantine_orphans")["allowed_tables"] is None
    assert get_remediation("dedupe_keep_min_pk")["allowed_tables"] is None

    by_id = {item["action_id"]: item["allowed_tables"] for item in list_remediations()}
    assert by_id["null_fill"] is None
    assert by_id["quarantine_orphans"] is None
    assert by_id["dedupe_keep_min_pk"] is None


def test_dedupe_and_orphan_derivation_require_matching_check_spec() -> None:
    saved_contracts = dict(TABLE_CONTRACTS)
    saved_checks = dict(CHECK_SPECS)
    try:
        register_contract(
            TableContract(
                table="ext_site",
                grain="one row per site_sk",
                description="Custom site dimension.",
                primary_key=["site_sk"],
                columns=[ColumnContract(name="site_sk", dtype="int64", unique=True)],
            )
        )
        register_contract(
            TableContract(
                table="ext_subject",
                grain="one row per subject_sk",
                description="Custom subject table.",
                primary_key=["subject_sk"],
                foreign_keys=[("site_sk", "ext_site", "site_sk")],
                columns=[
                    ColumnContract(name="subject_sk", dtype="int64", unique=True),
                    ColumnContract(name="subject_id", dtype="utf8"),
                    ColumnContract(name="site_sk", dtype="int64"),
                ],
            )
        )

        mismatched_dedupe = CheckSpec(
            check_id="ext_subject.subject_id.mismatched_dedupe",
            table="ext_subject",
            column="subject_id",
            dimension=Dimension.UNIQUENESS,
            description="subject_id must be unique",
            business_key=["subject_id"],
            policies=[
                CheckPolicy(
                    action_id="dedupe_keep_min_pk",
                    parameters={"business_key": ["site_sk"]},
                )
            ],
        )
        with pytest.raises(ValueError, match="must match"):
            register_check(mismatched_dedupe)
        assert mismatched_dedupe.check_id not in CHECK_SPECS

        wrong_dim_dedupe = CheckSpec(
            check_id="ext_subject.subject_id.wrong_dim_dedupe",
            table="ext_subject",
            column="subject_id",
            dimension=Dimension.COMPLETENESS,
            description="subject_id must be present",
            policies=[
                CheckPolicy(
                    action_id="dedupe_keep_min_pk",
                    parameters={"business_key": ["subject_id"]},
                )
            ],
        )
        with pytest.raises(ValueError, match="uniqueness"):
            register_check(wrong_dim_dedupe)
        assert wrong_dim_dedupe.check_id not in CHECK_SPECS

        omitted_param_dedupe = CheckSpec(
            check_id="ext_subject.subject_id.uniqueness",
            table="ext_subject",
            column="subject_id",
            dimension=Dimension.UNIQUENESS,
            description="subject_id must be unique",
            business_key=["subject_id"],
            policies=[CheckPolicy(action_id="dedupe_keep_min_pk")],
        )
        register_check(omitted_param_dedupe)
        assert get_governed_action("dedupe_keep_min_pk").derive_params(omitted_param_dedupe) == {
            "business_key": ["subject_id"],
            "pk_column": "subject_sk",
        }

        wrong_dim_orphan = CheckSpec(
            check_id="ext_subject.site_sk.wrong_dim_orphan",
            table="ext_subject",
            column="site_sk",
            dimension=Dimension.COMPLETENESS,
            description="site_sk must be present",
            policies=[CheckPolicy(action_id="quarantine_orphans")],
        )
        with pytest.raises(ValueError, match="referential_integrity"):
            register_check(wrong_dim_orphan)
        assert wrong_dim_orphan.check_id not in CHECK_SPECS
    finally:
        TABLE_CONTRACTS.clear()
        TABLE_CONTRACTS.update(saved_contracts)
        CHECK_SPECS.clear()
        CHECK_SPECS.update(saved_checks)
