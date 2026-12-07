"""The governed remediation-action module.

Each registered action owns its metadata, policy parameter derivation, controlled
SQL rendering, validation, and mutation capability.  Compiler, renderer, target
resolution, and execution cross this one seam instead of switching on action IDs.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

from pydantic import BaseModel, Field

from airflow_dq_agent.config import DEFAULT_MAX_TARGET_ROWS
from airflow_dq_agent.contracts.models import (
    ActionEffectKind,
    DestructiveRank,
    Dimension,
    TargetMembership,
)
from airflow_dq_agent.contracts.remediations import (
    RemediationAction,
    validate_common_params,
)
from airflow_dq_agent.contracts.tables import TableContract, get_table_contract, quote_ident
from airflow_dq_agent.quality.registry import CheckSpec, get_check_spec


class RenderedStep(BaseModel):
    """A bindable statement and controlled target query derived from one allowed action."""

    action_id: str
    table: str
    sql: str
    params: dict[str, Any] = Field(default_factory=dict)
    target_sql: str | None = None
    target_params: dict[str, Any] = Field(default_factory=dict)


@dataclass(frozen=True)
class ActionReviewDetails:
    """Sample-free human review details derived from one governed action and its params."""

    column: str | None
    fill_value: str | bool | int | float | None
    effect_kind: ActionEffectKind
    effect: str
    reversibility: str


DerivedParams = Callable[[CheckSpec, TableContract, dict[str, Any]], dict[str, Any]]
RenderAction = Callable[[RemediationAction, TableContract, dict[str, Any], str], RenderedStep]
ValidateAction = Callable[[TableContract, dict[str, Any]], list[str]]
ReferencedTables = Callable[[CheckSpec, TableContract], tuple[str, ...]]
DescribeEffect = Callable[
    [str, Mapping[str, Any]], tuple[str | None, str | bool | int | float | None, str]
]


def _no_referenced_tables(_: CheckSpec, __: TableContract) -> tuple[str, ...]:
    return ()


def _param_name(params: Mapping[str, Any], key: str) -> str | None:
    value = params.get(key)
    return value if isinstance(value, str) and value else None


def _review_scalar(value: Any) -> str | bool | int | float | None:
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (str, bool, int, float)):
        return value
    return None


def _describe_no_op_alert(
    qualified: str, _: Mapping[str, Any]
) -> tuple[str | None, str | bool | int | float | None, str]:
    return (
        None,
        None,
        f"Alert only: records the failure on {qualified}; makes no warehouse changes.",
    )


def _describe_schema_drift_ticket(
    qualified: str, _: Mapping[str, Any]
) -> tuple[str | None, str | bool | int | float | None, str]:
    return (
        None,
        None,
        f"Contract review only: records schema drift on {qualified}; makes no warehouse changes.",
    )


def _describe_quarantine_nulls(
    qualified: str, params: Mapping[str, Any]
) -> tuple[str | None, str | bool | int | float | None, str]:
    column = _param_name(params, "column")
    predicate = f" where {column} IS NULL" if column else ""
    return (
        column,
        None,
        f"Quarantine copy: copies rows from {qualified}{predicate} into dq.quarantine_rows; "
        "source rows stay unchanged.",
    )


def _describe_quarantine_invalids(
    qualified: str, params: Mapping[str, Any]
) -> tuple[str | None, str | bool | int | float | None, str]:
    column = _param_name(params, "column")
    detail = f" on {column}" if column else ""
    return (
        column,
        None,
        f"Quarantine copy: copies rows from {qualified} failing the controlled validity rule"
        f"{detail} into dq.quarantine_rows; source rows stay unchanged.",
    )


def _describe_quarantine_orphans(
    qualified: str, params: Mapping[str, Any]
) -> tuple[str | None, str | bool | int | float | None, str]:
    column = _param_name(params, "fk_column")
    detail = f" where {column} has no parent row" if column else ""
    return (
        column,
        None,
        f"Quarantine copy: copies orphan rows from {qualified}{detail} into dq.quarantine_rows; "
        "source rows stay unchanged.",
    )


def _describe_dedupe(
    qualified: str, _: Mapping[str, Any]
) -> tuple[str | None, str | bool | int | float | None, str]:
    return (
        None,
        None,
        f"Quarantine copy: copies duplicate business-key rows from {qualified} (keeping MIN(pk)) "
        "into dq.quarantine_rows; source rows stay unchanged.",
    )


def _describe_null_fill(
    qualified: str, params: Mapping[str, Any]
) -> tuple[str | None, str | bool | int | float | None, str]:
    column = _param_name(params, "column")
    raw_value = params.get("fill_value")
    # Show the approver the typed value the UPDATE binds, not the policy literal.
    try:
        bound_value = (
            get_table_contract(qualified).coerce_column_value(column, raw_value)
            if column
            else raw_value
        )
    except (KeyError, ValueError):
        bound_value = raw_value
    fill_value = _review_scalar(bound_value)
    target = f"{qualified}.{column}" if column else qualified
    return (
        column,
        fill_value,
        f"Source UPDATE: sets {target} from NULL to {fill_value!r} in place.",
    )


def _require_positive_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


@dataclass(frozen=True)
class GovernedAction:
    """The complete controlled behavior for one allow-listed remediation action."""

    metadata: RemediationAction
    _derive_params: DerivedParams
    _render: RenderAction
    _validate: ValidateAction
    _referenced_tables: ReferencedTables = _no_referenced_tables
    _describe_effect: DescribeEffect = _describe_no_op_alert
    target_membership: TargetMembership = "all_failed_rows"
    mutates_source: bool = False

    def __post_init__(self) -> None:
        if self.mutates_source and not self.mutates:
            raise ValueError("GovernedAction.mutates_source requires metadata.mutates=True")

    @property
    def action_id(self) -> str:
        return self.metadata.action_id

    @property
    def mutates(self) -> bool:
        return self.metadata.mutates

    def referenced_tables(self, spec: CheckSpec) -> tuple[str, ...]:
        """Return companion tables consumed when rendering this action for ``spec``."""
        return self._referenced_tables(spec, get_table_contract(spec.table))

    def derive_params(self, spec: CheckSpec) -> dict[str, Any]:
        rule = spec.rule_for(self.action_id)
        if rule is None:
            raise ValueError("requested action is not declared by the check policy")
        contract = get_table_contract(spec.table)
        params = self._derive_params(spec, contract, dict(rule.parameters))
        errors = self.validate_params(contract.table, params)
        if errors:
            raise ValueError(
                f"check policy does not produce a bindable controlled action: {errors}"
            )
        return params

    def validate_params(self, table: str, params: dict[str, Any]) -> list[str]:
        errors = validate_common_params(self.metadata, table, params)
        if errors:
            return errors
        return self._validate(get_table_contract(table), params)

    def render(
        self,
        *,
        table: str,
        params: dict[str, Any],
        run_id: str,
        target_row_limit: int | None = None,
    ) -> RenderedStep:
        resolved_limit = (
            DEFAULT_MAX_TARGET_ROWS + 1
            if target_row_limit is None
            else _require_positive_int("target_row_limit", target_row_limit)
        )
        errors = self.validate_params(table, params)
        if errors:
            raise ValueError(f"Unrenderable remediation step: {errors}")
        step = self._render(self.metadata, get_table_contract(table), params, run_id)
        if step.target_sql is not None:
            return step.model_copy(
                update={"target_params": {**step.target_params, "row_limit": resolved_limit}}
            )
        return step

    def describe_review(self, table: str, params: Mapping[str, Any]) -> ActionReviewDetails:
        """Return sample-free effect and reversibility details for human review."""
        try:
            qualified = get_table_contract(table).qualified
        except KeyError:
            qualified = table
        column, fill_value, effect = self._describe_effect(qualified, params)
        effect_kind: ActionEffectKind
        if not self.mutates:
            effect_kind = "none"
        elif self.mutates_source:
            effect_kind = "source_update"
        else:
            effect_kind = "quarantine_copy"
        if not self.metadata.reversible:
            if self.mutates_source:
                reversibility = (
                    "Not reversible: modifies source rows in place with no automatic undo."
                )
            else:
                reversibility = "Not reversible: no automatic undo."
        elif not self.mutates:
            reversibility = "No warehouse mutation; nothing to reverse."
        elif self.mutates_source:
            reversibility = "Reversible: source updates can be undone."
        else:
            reversibility = (
                "Reversible: copies rows into dq.quarantine_rows without modifying source rows."
            )
        return ActionReviewDetails(
            column=column,
            fill_value=fill_value,
            effect_kind=effect_kind,
            effect=effect,
            reversibility=reversibility,
        )


def _require_column(spec: CheckSpec, message: str) -> str:
    if spec.column is None:
        raise ValueError(message)
    return spec.column


def _single_pk(contract: TableContract) -> str:
    if len(contract.primary_key) != 1:
        raise ValueError("controlled renderer does not support a composite primary key yet")
    return contract.primary_key[0]


def _validate_no_additional_rules(_: TableContract, __: dict[str, Any]) -> list[str]:
    return []


def _validate_primary_key(contract: TableContract, params: dict[str, Any]) -> list[str]:
    if params.get("pk_column") not in contract.primary_key:
        return ["pk_column must be a contracted primary-key column"]
    return []


def _validate_invalids(contract: TableContract, params: dict[str, Any]) -> list[str]:
    errors = _validate_primary_key(contract, params)
    check_id = params.get("check_id")
    if not isinstance(check_id, str):
        return [*errors, "check_id must name a declared check"]
    try:
        spec = get_check_spec(check_id)
    except KeyError:
        return [*errors, "check_id must name a declared check"]
    if spec.table != contract.table:
        errors.append(f"check_id {check_id!r} is not defined for {contract.table}")
    if spec.dimension is not Dimension.VALIDITY:
        errors.append(f"check_id {check_id!r} is not a validity check")
    if params.get("column") != spec.column:
        errors.append(f"column must match the declared check column {spec.column!r}")
    return errors


def _validate_orphans(contract: TableContract, params: dict[str, Any]) -> list[str]:
    errors = _validate_primary_key(contract, params)
    foreign_key = (params.get("fk_column"), params.get("ref_table"), params.get("ref_column"))
    if foreign_key not in contract.foreign_keys:
        errors.append("fk_column/ref_table/ref_column must match a contracted foreign key")
    return errors


_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def _validate_null_fill(contract: TableContract, params: dict[str, Any]) -> list[str]:
    if contract.allow_null_fill is not True:
        return [
            f"null_fill is not allowed on {contract.table}: "
            "set TableContract.allow_null_fill=True to opt in"
        ]
    errors: list[str] = []
    if len(contract.primary_key) != 1:
        errors.append("null_fill requires a single-column primary key")
    column_name = str(params["column"])
    if column_name in contract.primary_key:
        errors.append(f"null_fill cannot target primary-key column {column_name!r}")
    raw_value = params["fill_value"]
    if raw_value is None:
        errors.append(f"{contract.table}.{column_name} fill_value cannot be null")
        return errors
    try:
        coerced = contract.coerce_column_value(column_name, raw_value)
    except ValueError as exc:
        errors.append(str(exc))
        return errors
    dtype = contract.column(column_name).dtype
    if dtype == "int64" and not _INT64_MIN <= coerced <= _INT64_MAX:
        errors.append(f"{contract.table}.{column_name} fill_value is outside the int64 range")
        return errors
    if (
        dtype == "float64"
        and isinstance(raw_value, int)
        and math.isfinite(coerced)
        and int(coerced) != raw_value
    ):
        errors.append(
            f"{contract.table}.{column_name} fill_value cannot be represented exactly as float64"
        )
        return errors
    if isinstance(coerced, float) and not math.isfinite(coerced):
        errors.append(f"{contract.table}.{column_name} fill_value must be finite")
        return errors
    allowed_values = contract.column(column_name).allowed_values
    if allowed_values is not None and coerced not in allowed_values:
        errors.append(
            f"{contract.table}.{column_name} fill_value {coerced!r} is not in allowed_values"
        )
    return errors


def _derive_no_op(spec: CheckSpec, _: TableContract, params: dict[str, Any]) -> dict[str, Any]:
    return {**params, "check_id": spec.check_id}


def _derive_nulls(
    spec: CheckSpec, contract: TableContract, params: dict[str, Any]
) -> dict[str, Any]:
    return {
        **params,
        "column": _require_column(spec, "completeness policy does not name a target column"),
        "pk_column": _single_pk(contract),
    }


def _derive_invalids(
    spec: CheckSpec, contract: TableContract, params: dict[str, Any]
) -> dict[str, Any]:
    return {
        **params,
        "check_id": spec.check_id,
        "column": _require_column(spec, "validity policy does not name a target column"),
        "pk_column": _single_pk(contract),
    }


def _require_foreign_key(spec: CheckSpec, contract: TableContract) -> tuple[str, str, str]:
    column = _require_column(spec, "referential policy does not name a foreign key")
    foreign_key = next((fk for fk in contract.foreign_keys if fk[0] == column), None)
    if foreign_key is None:
        raise ValueError("check column is not a contracted foreign key")
    return foreign_key


def _referenced_tables_orphans(spec: CheckSpec, contract: TableContract) -> tuple[str, ...]:
    return (_require_foreign_key(spec, contract)[1],)


def _derive_orphans(
    spec: CheckSpec, contract: TableContract, params: dict[str, Any]
) -> dict[str, Any]:
    if spec.dimension is not Dimension.REFERENTIAL_INTEGRITY:
        raise ValueError("quarantine_orphans policy requires a referential_integrity check")
    foreign_key = _require_foreign_key(spec, contract)
    return {
        **params,
        "fk_column": foreign_key[0],
        "ref_table": foreign_key[1],
        "ref_column": foreign_key[2],
        "pk_column": _single_pk(contract),
    }


def _derive_dedupe(
    spec: CheckSpec, contract: TableContract, params: dict[str, Any]
) -> dict[str, Any]:
    if spec.dimension is not Dimension.UNIQUENESS:
        raise ValueError("dedupe_keep_min_pk policy requires a uniqueness check")
    if not spec.business_key:
        raise ValueError("dedupe_keep_min_pk policy requires a check business_key")
    expected_key = list(spec.business_key)
    if "business_key" in params:
        raw_key = params["business_key"]
        if isinstance(raw_key, str):
            supplied_key: list[Any] | None = [raw_key]
        elif isinstance(raw_key, (list, tuple)):
            supplied_key = list(raw_key)
        else:
            supplied_key = None
        if supplied_key != expected_key:
            raise ValueError(
                f"dedupe_keep_min_pk policy business_key {raw_key!r} must match "
                f"check business_key {expected_key!r}"
            )
    return {**params, "business_key": expected_key, "pk_column": _single_pk(contract)}


def _derive_null_fill(
    spec: CheckSpec, contract: TableContract, params: dict[str, Any]
) -> dict[str, Any]:
    if spec.dimension is not Dimension.COMPLETENESS:
        raise ValueError("null_fill policy requires a completeness check")
    _single_pk(contract)
    column = _require_column(spec, "null-fill policy does not name a target column")
    derived = {**params, "column": column}
    raw_value = derived.get("fill_value")
    if isinstance(raw_value, date):
        contract.coerce_column_value(column, raw_value)
        derived["fill_value"] = raw_value.isoformat()
    return derived


def _quarantine_queries(
    contract: TableContract, pk_column: str, where_clause: str, *, join_clause: str = ""
) -> tuple[str, str]:
    table = contract.quoted_qualified
    pk = quote_ident(pk_column)
    return (
        "INSERT INTO dq.quarantine_rows (run_id, table_name, pk_json, reason, payload)\n"
        "SELECT :run_id, :table_name, jsonb_build_object(CAST(:pk_key AS text), t."
        + pk
        + "), :reason, to_jsonb(t)\n"
        + f"FROM {table} t{join_clause}\nWHERE {where_clause}",
        (
            f"SELECT t.{pk} FROM {table} t{join_clause} WHERE {where_clause} "
            f"ORDER BY t.{pk} LIMIT :row_limit"
        ),
    )


def _quarantine_step(
    action: RemediationAction,
    contract: TableContract,
    where_clause: str,
    *,
    run_id: str,
    join_clause: str = "",
) -> RenderedStep:
    pk_column = _single_pk(contract)
    sql, target_sql = _quarantine_queries(
        contract, pk_column, where_clause, join_clause=join_clause
    )
    common = {
        "run_id": run_id,
        "table_name": contract.qualified,
        "pk_key": pk_column,
        "reason": action.action_id,
    }
    return RenderedStep(
        action_id=action.action_id,
        table=contract.table,
        sql=sql,
        params=common,
        target_sql=target_sql,
    )


def _render_no_op(
    action: RemediationAction, contract: TableContract, _: dict[str, Any], __: str
) -> RenderedStep:
    return RenderedStep(
        action_id=action.action_id,
        table=contract.table,
        sql=f"-- {action.action_id}: no source mutation for {quote_ident(contract.table)}",
    )


def _render_nulls(
    action: RemediationAction, contract: TableContract, params: dict[str, Any], run_id: str
) -> RenderedStep:
    return _quarantine_step(
        action, contract, f"t.{quote_ident(str(params['column']))} IS NULL", run_id=run_id
    )


def _render_invalids(
    action: RemediationAction, contract: TableContract, params: dict[str, Any], run_id: str
) -> RenderedStep:
    spec = get_check_spec(str(params["check_id"]))
    if spec.quarantine_predicate is None:
        raise ValueError(f"No controlled quarantine predicate exists for {spec.check_id!r}")
    return _quarantine_step(action, contract, spec.quarantine_predicate, run_id=run_id)


def _render_orphans(
    action: RemediationAction, contract: TableContract, params: dict[str, Any], run_id: str
) -> RenderedStep:
    ref = get_table_contract(str(params["ref_table"]))
    fk = quote_ident(str(params["fk_column"]))
    ref_column = quote_ident(str(params["ref_column"]))
    join = f" LEFT JOIN {ref.quoted_qualified} r ON r.{ref_column} = t.{fk}"
    return _quarantine_step(
        action, contract, f"r.{ref_column} IS NULL", run_id=run_id, join_clause=join
    )


def _render_dedupe(
    action: RemediationAction, contract: TableContract, params: dict[str, Any], run_id: str
) -> RenderedStep:
    business_key = params["business_key"]
    keys = business_key if isinstance(business_key, (list, tuple)) else [business_key]
    quoted_keys = ", ".join(f"s.{quote_ident(str(column))}" for column in keys)
    pk = quote_ident(str(params["pk_column"]))
    table = contract.quoted_qualified
    where = f"t.{pk} NOT IN (SELECT MIN(s.{pk}) FROM {table} s GROUP BY {quoted_keys})"
    return _quarantine_step(action, contract, where, run_id=run_id)


def _render_null_fill(
    action: RemediationAction, contract: TableContract, params: dict[str, Any], _: str
) -> RenderedStep:
    column_name = str(params["column"])
    column = quote_ident(column_name)
    fill_value = contract.coerce_column_value(column_name, params["fill_value"])
    table = contract.quoted_qualified
    pk = quote_ident(_single_pk(contract))
    return RenderedStep(
        action_id=action.action_id,
        table=contract.table,
        sql=f"UPDATE {table} SET {column} = :fill_value WHERE {column} IS NULL",
        params={"fill_value": fill_value},
        target_sql=(
            f"SELECT t.{pk} FROM {table} t WHERE t.{column} IS NULL ORDER BY t.{pk} LIMIT :row_limit"
        ),
    )


def _register_governed_action(
    action_id: str,
    description: str,
    *,
    mutates: bool,
    destructive_rank: DestructiveRank,
    reversible: bool,
    required_params: list[str],
    allowed_tables: frozenset[str] | None,
    preview_sql: str,
    derive: DerivedParams,
    render: RenderAction,
    validate: ValidateAction = _validate_no_additional_rules,
    referenced_tables: ReferencedTables = _no_referenced_tables,
    describe_effect: DescribeEffect = _describe_no_op_alert,
    target_membership: TargetMembership = "all_failed_rows",
    mutates_source: bool = False,
    optional_params: list[str] | None = None,
    notes: str = "",
) -> GovernedAction:
    return GovernedAction(
        RemediationAction(
            action_id=action_id,
            description=description,
            mutates=mutates,
            destructive_rank=destructive_rank,
            reversible=reversible,
            required_params=required_params,
            optional_params=optional_params or [],
            allowed_tables=allowed_tables,
            preview_sql=preview_sql,
            notes=notes,
        ),
        derive,
        render,
        validate,
        referenced_tables,
        describe_effect,
        target_membership=target_membership,
        mutates_source=mutates_source,
    )


_GOVERNED_ACTIONS: dict[str, GovernedAction] = {
    action.action_id: action
    for action in (
        _register_governed_action(
            "no_op_alert",
            "Record the failure. Do not mutate.",
            mutates=False,
            destructive_rank=DestructiveRank.NONE,
            reversible=True,
            required_params=["check_id"],
            allowed_tables=None,
            preview_sql="-- no-op: alert only for {check_id} on {table}",
            derive=_derive_no_op,
            render=_render_no_op,
            describe_effect=_describe_no_op_alert,
            target_membership="no_row_targets",
        ),
        _register_governed_action(
            "quarantine_nulls",
            "Copy rows where {column} IS NULL into dq.quarantine_rows; leave source intact until HITL.",
            mutates=True,
            destructive_rank=DestructiveRank.MEDIUM,
            reversible=True,
            required_params=["column", "pk_column"],
            allowed_tables=None,
            preview_sql=(
                "INSERT INTO dq.quarantine_rows (run_id, table_name, pk_json, reason, payload)\n"
                "SELECT :run_id, :table, jsonb_build_object(:pk_column, t.{pk_column}), :reason, to_jsonb(t)\n"
                "FROM warehouse.{table} t WHERE t.{column} IS NULL"
            ),
            derive=_derive_nulls,
            render=_render_nulls,
            validate=_validate_primary_key,
            describe_effect=_describe_quarantine_nulls,
            notes="Apply never DELETEs from the source in v1; quarantine is copy-only.",
        ),
        _register_governed_action(
            "quarantine_invalids",
            "Copy rows failing the controlled validity predicate into dq.quarantine_rows; leave source intact until HITL.",
            mutates=True,
            destructive_rank=DestructiveRank.MEDIUM,
            reversible=True,
            required_params=["check_id", "column", "pk_column"],
            allowed_tables=None,
            preview_sql=(
                "INSERT INTO dq.quarantine_rows (...) SELECT ... FROM warehouse.{table} "
                "WHERE <controlled validity predicate for {check_id}>"
            ),
            derive=_derive_invalids,
            render=_render_invalids,
            validate=_validate_invalids,
            describe_effect=_describe_quarantine_invalids,
            notes="The predicate is looked up from CHECK_SPECS by check_id. It is never supplied by an agent.",
        ),
        _register_governed_action(
            "null_fill",
            "UPDATE {table} SET {column} = :fill_value WHERE {column} IS NULL.",
            mutates=True,
            destructive_rank=DestructiveRank.LOW,
            reversible=False,
            required_params=["column", "fill_value"],
            allowed_tables=None,
            preview_sql="UPDATE warehouse.{table} SET {column} = :fill_value WHERE {column} IS NULL",
            derive=_derive_null_fill,
            render=_render_null_fill,
            validate=_validate_null_fill,
            describe_effect=_describe_null_fill,
            mutates_source=True,
            notes=(
                "Requires explicit TableContract.allow_null_fill=True opt-in. "
                "fill_value is a bound parameter. Column must be in the table contract."
            ),
        ),
        _register_governed_action(
            "quarantine_orphans",
            "Copy rows whose FK does not resolve into dq.quarantine_rows.",
            mutates=True,
            destructive_rank=DestructiveRank.MEDIUM,
            reversible=True,
            required_params=["fk_column", "ref_table", "ref_column", "pk_column"],
            allowed_tables=None,
            preview_sql=(
                "INSERT INTO dq.quarantine_rows (run_id, table_name, pk_json, reason, payload)\n"
                "SELECT :run_id, :table, jsonb_build_object(:pk_column, t.{pk_column}), :reason, to_jsonb(t)\n"
                "FROM warehouse.{table} t\n"
                "LEFT JOIN warehouse.{ref_table} r ON r.{ref_column} = t.{fk_column}\n"
                "WHERE r.{ref_column} IS NULL"
            ),
            derive=_derive_orphans,
            render=_render_orphans,
            validate=_validate_orphans,
            referenced_tables=_referenced_tables_orphans,
            describe_effect=_describe_quarantine_orphans,
        ),
        _register_governed_action(
            "dedupe_keep_min_pk",
            "Copy duplicate business-key rows (keep min pk) into quarantine. Source is not deleted in v1.",
            mutates=True,
            destructive_rank=DestructiveRank.HIGH,
            reversible=True,
            required_params=["business_key", "pk_column"],
            allowed_tables=None,
            preview_sql=(
                "INSERT INTO dq.quarantine_rows (run_id, table_name, pk_json, reason, payload)\n"
                "SELECT :run_id, :table, jsonb_build_object(:pk_column, t.{pk_column}), :reason, to_jsonb(t)\n"
                "FROM warehouse.{table} t\n"
                "WHERE t.{pk_column} NOT IN (\n"
                "  SELECT MIN(s.{pk_column}) FROM warehouse.{table} s GROUP BY s.{business_key}\n"
                ")"
            ),
            derive=_derive_dedupe,
            render=_render_dedupe,
            validate=_validate_primary_key,
            describe_effect=_describe_dedupe,
            target_membership="duplicate_extras_keep_min_pk",
            notes="HIGH rank: HITL must approve. v1 copies dupes; it does not DELETE.",
        ),
        _register_governed_action(
            "schema_drift_ticket",
            "Do not auto-migrate. Open a contract change; humans update TABLE_CONTRACTS.",
            mutates=False,
            destructive_rank=DestructiveRank.NONE,
            reversible=True,
            required_params=["check_id"],
            allowed_tables=None,
            preview_sql="-- schema drift is a contract change, not a DML step",
            derive=_derive_no_op,
            render=_render_no_op,
            describe_effect=_describe_schema_drift_ticket,
            target_membership="no_row_targets",
        ),
    )
}


def get_governed_action(action_id: str) -> GovernedAction:
    if action_id not in _GOVERNED_ACTIONS:
        raise KeyError(f"Unknown action_id {action_id!r}. Allow-list: {sorted(_GOVERNED_ACTIONS)}")
    return _GOVERNED_ACTIONS[action_id]


def _assert_check_policies_are_bindable() -> None:
    from airflow_dq_agent.quality import registry as quality_registry

    check_specs = getattr(quality_registry, "CHECK_SPECS", None)
    if not check_specs:
        return
    for spec in check_specs.values():
        for policy in spec.policies:
            get_governed_action(policy.action_id).derive_params(spec)


_assert_check_policies_are_bindable()


def list_remediation_actions() -> tuple[RemediationAction, ...]:
    """Return the metadata for every governed remediation action."""
    return tuple(action.metadata for action in _GOVERNED_ACTIONS.values())


def is_governed_action(action_id: str) -> bool:
    """Return whether an action ID is registered for governed execution."""
    return action_id in _GOVERNED_ACTIONS
