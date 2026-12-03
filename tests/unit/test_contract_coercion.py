"""Contract-owned value coercion for all six declared dtypes."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from airflow_dq_agent.contracts.tables import ColumnContract, TableContract


def _contract() -> TableContract:
    return TableContract(
        table="sample",
        grain="one row per id",
        description="coercion coverage",
        primary_key=["id"],
        columns=[
            ColumnContract(name="id", dtype="int64", unique=True),
            ColumnContract(name="amount", dtype="float64"),
            ColumnContract(name="label", dtype="utf8"),
            ColumnContract(name="flag", dtype="bool"),
            ColumnContract(name="on_date", dtype="date"),
            ColumnContract(name="at_ts", dtype="datetime"),
        ],
    )


@pytest.mark.parametrize(
    ("column", "value", "expected"),
    [
        ("id", 7, 7),
        ("amount", 3, 3.0),
        ("amount", 2.5, 2.5),
        ("label", "ok", "ok"),
        ("flag", True, True),
        ("flag", False, False),
        ("on_date", date(2026, 1, 2), date(2026, 1, 2)),
        ("on_date", "2026-01-02", date(2026, 1, 2)),
        ("at_ts", datetime(2026, 1, 2, 3, 4, 5), datetime(2026, 1, 2, 3, 4, 5)),
        ("at_ts", "2026-01-02T03:04:05", datetime(2026, 1, 2, 3, 4, 5)),
    ],
)
def test_table_contract_coerce_column_value_accepts_declared_dtypes(
    column: str, value: object, expected: object
) -> None:
    assert _contract().coerce_column_value(column, value) == expected


@pytest.mark.parametrize(
    ("column", "value", "dtype"),
    [
        ("id", True, "int64"),
        ("id", 1.5, "int64"),
        ("id", "7", "int64"),
        ("amount", False, "float64"),
        ("amount", "1.5", "float64"),
        ("label", 42, "utf8"),
        ("flag", 1, "bool"),
        ("flag", "true", "bool"),
        ("on_date", datetime(2026, 1, 2, 3, 4, 5), "date"),
        ("on_date", "not-a-date", "date"),
        ("on_date", 20260102, "date"),
        ("at_ts", "not-a-datetime", "datetime"),
        ("at_ts", 20260102, "datetime"),
        ("at_ts", date(2026, 1, 2), "datetime"),
    ],
)
def test_table_contract_coerce_column_value_rejects_invalid_values(
    column: str, value: object, dtype: str
) -> None:
    with pytest.raises(ValueError, match=dtype):
        _contract().coerce_column_value(column, value)


def test_column_contract_coerce_value_uses_field_label_in_errors() -> None:
    column = ColumnContract(name="amount", dtype="float64")
    assert column.coerce_value(4) == 4.0
    assert column.coerce_value(4, field_label="tbl.amount") == 4.0
    with pytest.raises(ValueError, match=r"tbl\.amount"):
        column.coerce_value("nope", field_label="tbl.amount")
    with pytest.raises(ValueError, match="float64"):
        column.coerce_value(None)


def test_column_contract_coerce_value_covers_all_six_dtypes() -> None:
    assert ColumnContract(name="c", dtype="int64").coerce_value(1) == 1
    assert ColumnContract(name="c", dtype="float64").coerce_value(1) == 1.0
    assert ColumnContract(name="c", dtype="utf8").coerce_value("x") == "x"
    assert ColumnContract(name="c", dtype="bool").coerce_value(False) is False
    assert ColumnContract(name="c", dtype="date").coerce_value("2026-02-03") == date(2026, 2, 3)
    assert ColumnContract(name="c", dtype="datetime").coerce_value(
        "2026-02-03T04:05:06"
    ) == datetime(2026, 2, 3, 4, 5, 6)


def test_table_contract_coerce_column_value_unknown_column_raises_key_error() -> None:
    with pytest.raises(KeyError, match="missing"):
        _contract().coerce_column_value("missing", 1)
