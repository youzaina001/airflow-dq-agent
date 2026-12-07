"""Table contracts are the schema source of truth. Drift is measured against these, not the LLM."""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator

DType = Literal["int64", "float64", "utf8", "date", "datetime", "bool"]
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def require_ident(value: str) -> str:
    if not _IDENT.fullmatch(value):
        raise ValueError(f"invalid identifier {value!r}")
    return value


def quote_ident(name: str) -> str:
    return f'"{require_ident(name)}"'


class ColumnContract(BaseModel):
    name: str
    dtype: DType
    nullable: bool = False
    unique: bool = False
    allowed_values: list[str] | None = None
    description: str = ""

    @field_validator("name")
    @classmethod
    def name_must_be_identifier(cls, value: str) -> str:
        return require_ident(value)

    def coerce_value(self, value: Any, *, field_label: str | None = None) -> Any:
        """Coerce ``value`` to this column's declared dtype or raise ValueError."""
        label = field_label if field_label is not None else self.name
        dtype = self.dtype
        if dtype == "int64":
            if not isinstance(value, int) or isinstance(value, bool):
                raise ValueError(f"{label} requires an int64 value")
            return value
        if dtype == "float64":
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                raise ValueError(f"{label} requires a float64 value")
            try:
                return float(value)
            except OverflowError as exc:
                raise ValueError(f"{label} is outside the float64 range") from exc
        if dtype == "utf8":
            if not isinstance(value, str):
                raise ValueError(f"{label} requires a utf8 value")
            return value
        if dtype == "bool":
            if not isinstance(value, bool):
                raise ValueError(f"{label} requires a bool value")
            return value
        if dtype == "date":
            if isinstance(value, datetime):
                raise ValueError(f"{label} requires a date value, not a datetime")
            if isinstance(value, date):
                return value
            if isinstance(value, str):
                try:
                    return date.fromisoformat(value)
                except ValueError as exc:
                    raise ValueError(f"{label} requires an ISO date value") from exc
            raise ValueError(f"{label} requires a date value")
        if dtype == "datetime":
            if isinstance(value, datetime):
                return value
            if isinstance(value, str):
                try:
                    return datetime.fromisoformat(value)
                except ValueError as exc:
                    raise ValueError(f"{label} requires an ISO datetime value") from exc
            raise ValueError(f"{label} requires a datetime value")
        raise ValueError(f"Unsupported contract dtype {dtype!r}")


class TableContract(BaseModel):
    model_config = ConfigDict(extra="forbid")

    table: str
    schema_name: str = "warehouse"
    grain: str
    description: str
    columns: list[ColumnContract]
    primary_key: list[str]
    foreign_keys: list[tuple[str, str, str]] = Field(
        default_factory=list,
        description="(column, ref_table, ref_column)",
    )
    allow_null_fill: StrictBool = False

    @field_validator("table", "schema_name")
    @classmethod
    def names_must_be_identifiers(cls, value: str) -> str:
        return require_ident(value)

    @field_validator("primary_key")
    @classmethod
    def primary_key_must_be_identifiers(cls, value: list[str]) -> list[str]:
        return [require_ident(item) for item in value]

    @field_validator("foreign_keys")
    @classmethod
    def foreign_keys_must_be_identifiers(
        cls, value: list[tuple[str, str, str]]
    ) -> list[tuple[str, str, str]]:
        return [
            (require_ident(column), require_ident(ref_table), require_ident(ref_column))
            for column, ref_table, ref_column in value
        ]

    @property
    def contract_id(self) -> str:
        return f"{self.schema_name}.{self.table}"

    @property
    def qualified(self) -> str:
        return f"{self.schema_name}.{self.table}"

    @property
    def quoted_qualified(self) -> str:
        return f"{quote_ident(self.schema_name)}.{quote_ident(self.table)}"

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def column(self, name: str) -> ColumnContract:
        for col in self.columns:
            if col.name == name:
                return col
        raise KeyError(f"{self.table}.{name} is not in the contract")

    def has_column(self, name: str) -> bool:
        return any(c.name == name for c in self.columns)

    def coerce_column_value(self, column: str, value: Any) -> Any:
        """Coerce ``value`` to the declared dtype of ``column`` or raise ValueError."""
        return self.column(column).coerce_value(value, field_label=f"{self.table}.{column}")


TABLE_CONTRACTS: dict[str, TableContract] = {}


def register_contract(contract: TableContract) -> None:
    """Add one table contract to the process-wide catalog."""
    key = contract.table.split(".")[-1]
    if key in TABLE_CONTRACTS:
        raise ValueError(f"table {key!r} is already registered")
    TABLE_CONTRACTS[key] = contract


def get_table_contract(table: str) -> TableContract:
    key = table.split(".")[-1]
    if key not in TABLE_CONTRACTS:
        raise KeyError(f"Unknown table {table!r}. Contracts: {sorted(TABLE_CONTRACTS)}")
    return TABLE_CONTRACTS[key]


def all_qualified_tables() -> list[str]:
    return [c.qualified for c in TABLE_CONTRACTS.values()]
