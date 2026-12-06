"""Packaged adopter example: one external invoice table and restricted logins."""

from __future__ import annotations

import secrets
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError

from airflow_dq_agent.contracts.models import Dimension
from airflow_dq_agent.contracts.tables import (
    TABLE_CONTRACTS,
    ColumnContract,
    TableContract,
    register_contract,
)
from airflow_dq_agent.quality.registry import CHECK_SPECS, CheckPolicy, CheckSpec, register_check
from airflow_dq_agent.warehouse.db import apply_ddl, make_engine

EXTERNAL_INVOICE_TABLE = "ext_invoice"
EXTERNAL_INVOICE_CHECK_ID = "ext_invoice.amount.completeness"
COMPLETE_INVOICE_IDS = (101, 103)
MISSING_INVOICE_IDS = (102, 104)

_DDL_PATH = Path(__file__).with_name("demo") / "ddl.sql"

READ_LOGIN = "dq_read_login"
AUDIT_LOGIN = "dq_audit_login"
APPLY_LOGIN = "dq_apply_login"

NULL_FILL_PATIENT_TABLE = "dim_patient"
NULL_FILL_PATIENT_CHECK_ID = "dim_patient.sex.completeness"
NULL_FILL_PATIENT_COLUMN = "sex"
NULL_FILL_PATIENT_VALUE = "U"
NULL_FILL_TARGET_PATIENT_SKS = (501, 504)
NULL_FILL_UNCHANGED_PATIENT_SKS = (500, 502, 503)
NULL_FILL_ROLE = "dq_null_fill_apply"
NULL_FILL_APPLY_LOGIN = "dq_null_fill_apply_login"


@dataclass(frozen=True)
class RestrictedCredentials:
    owner_dsn: str
    read_dsn: str
    audit_dsn: str
    apply_dsn: str


def login_dsn(admin_dsn: str, *, user: str, password: str) -> str:
    """Rewrite a DSN to a login role without changing host/database identity.

    Any ``user``/``password`` query parameters on the admin DSN are stripped so
    credentials in the query string never leak into the restricted login DSN.
    """
    url = make_url(admin_dsn)
    cleaned_query = {
        key: value for key, value in url.query.items() if key.lower() not in {"user", "password"}
    }
    return url.set(username=user, password=password, query=cleaned_query).render_as_string(
        hide_password=False
    )


def register_external_invoice() -> None:
    """Register the example invoice contract and completeness Check Policy."""
    if EXTERNAL_INVOICE_TABLE not in TABLE_CONTRACTS:
        register_contract(
            TableContract(
                table=EXTERNAL_INVOICE_TABLE,
                grain="one row per invoice_id",
                description="Adopter-owned invoice header.",
                primary_key=["invoice_id"],
                columns=[
                    ColumnContract(name="invoice_id", dtype="int64", unique=True),
                    ColumnContract(name="amount", dtype="float64", nullable=True),
                ],
            )
        )
    if EXTERNAL_INVOICE_CHECK_ID not in CHECK_SPECS:
        register_check(
            CheckSpec(
                check_id=EXTERNAL_INVOICE_CHECK_ID,
                table=EXTERNAL_INVOICE_TABLE,
                column="amount",
                dimension=Dimension.COMPLETENESS,
                description="amount must be present",
                policies=[CheckPolicy(action_id="quarantine_nulls")],
            )
        )


def apply_governance_schema(dsn: str) -> None:
    """Install dq schema, quarantine storage, and capability roles from the packaged DDL."""
    apply_ddl(make_engine(dsn), _DDL_PATH.read_text(encoding="utf-8"))


def seed_external_invoice(dsn: str) -> None:
    """Create the example table with complete and missing amounts; source stays as seeded."""
    engine = make_engine(dsn)
    rows: list[dict[str, Any]] = [
        {"invoice_id": 101, "amount": 10.0},
        {"invoice_id": 102, "amount": None},
        {"invoice_id": 103, "amount": 20.0},
        {"invoice_id": 104, "amount": None},
    ]
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS warehouse.ext_invoice (
                    invoice_id BIGINT PRIMARY KEY,
                    amount DOUBLE PRECISION
                )
                """
            )
        )
        connection.execute(text("TRUNCATE warehouse.ext_invoice"))
        connection.execute(
            text(
                "INSERT INTO warehouse.ext_invoice (invoice_id, amount) "
                "VALUES (:invoice_id, :amount)"
            ),
            rows,
        )
        connection.execute(text("GRANT SELECT ON warehouse.ext_invoice TO dq_read, dq_apply"))
        connection.execute(
            text("REVOKE INSERT, UPDATE, DELETE ON warehouse.ext_invoice FROM dq_read, dq_apply")
        )


def provision_restricted_logins(admin_dsn: str) -> RestrictedCredentials:
    """Create LOGIN roles that inherit the packaged read, audit, and apply grants."""
    engine = make_engine(admin_dsn)
    database = make_url(admin_dsn).database or "warehouse"
    passwords = {
        READ_LOGIN: secrets.token_hex(8),
        AUDIT_LOGIN: secrets.token_hex(8),
        APPLY_LOGIN: secrets.token_hex(8),
    }
    memberships = {
        READ_LOGIN: "dq_read",
        AUDIT_LOGIN: "dq_audit",
        APPLY_LOGIN: "dq_apply",
    }
    with engine.begin() as connection:
        for login, capability in memberships.items():
            password = passwords[login]
            connection.execute(
                text(
                    f"""
                    DO $login$
                    BEGIN
                      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{login}') THEN
                        CREATE ROLE {login} LOGIN PASSWORD '{password}' INHERIT;
                      ELSE
                        ALTER ROLE {login} WITH LOGIN PASSWORD '{password}';
                      END IF;
                    END
                    $login$;
                    """
                )
            )
            connection.execute(text(f"GRANT {capability} TO {login}"))
            connection.execute(text(f'GRANT CONNECT ON DATABASE "{database}" TO {login}'))
    return RestrictedCredentials(
        owner_dsn=admin_dsn,
        read_dsn=login_dsn(admin_dsn, user=READ_LOGIN, password=passwords[READ_LOGIN]),
        audit_dsn=login_dsn(admin_dsn, user=AUDIT_LOGIN, password=passwords[AUDIT_LOGIN]),
        apply_dsn=login_dsn(admin_dsn, user=APPLY_LOGIN, password=passwords[APPLY_LOGIN]),
    )


def register_null_fill_patient_sex() -> None:
    """Register the opted-in dim_patient.sex completeness null_fill Check Policy."""
    expected_policy = CheckPolicy(
        action_id="null_fill",
        parameters={"fill_value": NULL_FILL_PATIENT_VALUE},
    )
    if NULL_FILL_PATIENT_TABLE not in TABLE_CONTRACTS:
        register_contract(
            TableContract(
                table=NULL_FILL_PATIENT_TABLE,
                grain="one row per patient_sk",
                description="Synthetic subjects for opted-in governed null_fill remediation. No real PII.",
                primary_key=["patient_sk"],
                columns=[
                    ColumnContract(name="patient_sk", dtype="int64", unique=True),
                    ColumnContract(name="subject_id", dtype="utf8", unique=True),
                    ColumnContract(name="site_sk", dtype="int64"),
                    ColumnContract(
                        name="sex",
                        dtype="utf8",
                        nullable=True,
                        allowed_values=["M", "F", "U"],
                    ),
                    ColumnContract(name="birth_year", dtype="int64"),
                    ColumnContract(name="enrolled_on", dtype="date"),
                ],
            )
        )
    existing = CHECK_SPECS.get(NULL_FILL_PATIENT_CHECK_ID)
    if existing is None:
        register_check(
            CheckSpec(
                check_id=NULL_FILL_PATIENT_CHECK_ID,
                table=NULL_FILL_PATIENT_TABLE,
                column=NULL_FILL_PATIENT_COLUMN,
                dimension=Dimension.COMPLETENESS,
                description="sex must be present",
                policies=[expected_policy],
            )
        )
    elif existing.policies != [expected_policy]:
        raise ValueError(
            f"{NULL_FILL_PATIENT_CHECK_ID!r} is already registered with a different Check Policy"
        )


def seed_null_fill_patient_sex(dsn: str) -> None:
    """Seed disposable warehouse.dim_patient and warehouse.dim_site rows for null_fill proofs."""
    engine = make_engine(dsn)
    site_rows: list[dict[str, Any]] = [
        {"site_sk": 1, "site_id": "SITE-001", "country": "US", "region": "Northeast"},
        {"site_sk": 2, "site_id": "SITE-002", "country": "DE", "region": "Bavaria"},
    ]
    patient_rows: list[dict[str, Any]] = [
        {
            "patient_sk": 500,
            "subject_id": "SUBJ-0500",
            "site_sk": 1,
            "sex": "M",
            "birth_year": 1982,
            "enrolled_on": date(2025, 1, 10),
        },
        {
            "patient_sk": 501,
            "subject_id": "SUBJ-0501",
            "site_sk": 1,
            "sex": None,
            "birth_year": 1985,
            "enrolled_on": date(2025, 1, 11),
        },
        {
            "patient_sk": 502,
            "subject_id": "SUBJ-0502",
            "site_sk": 2,
            "sex": "F",
            "birth_year": 1979,
            "enrolled_on": date(2025, 1, 12),
        },
        {
            "patient_sk": 503,
            "subject_id": "SUBJ-0503",
            "site_sk": 2,
            "sex": "U",
            "birth_year": 1991,
            "enrolled_on": date(2025, 1, 13),
        },
        {
            "patient_sk": 504,
            "subject_id": "SUBJ-0504",
            "site_sk": 1,
            "sex": None,
            "birth_year": 1988,
            "enrolled_on": date(2025, 1, 14),
        },
    ]
    try:
        with engine.begin() as connection:
            connection.execute(text("CREATE SCHEMA IF NOT EXISTS warehouse"))
            connection.execute(
                text(
                    """
                    CREATE TABLE IF NOT EXISTS warehouse.dim_site (
                        site_sk         BIGINT PRIMARY KEY,
                        site_id         TEXT NOT NULL,
                        country         TEXT NOT NULL,
                        region          TEXT NOT NULL
                    )
                    """
                )
            )
            connection.execute(
                text(
                    """
                    CREATE TABLE IF NOT EXISTS warehouse.dim_patient (
                        patient_sk      BIGINT PRIMARY KEY,
                        subject_id      TEXT NOT NULL,
                        site_sk         BIGINT NOT NULL,
                        sex             TEXT,
                        birth_year      INTEGER NOT NULL,
                        enrolled_on     DATE NOT NULL
                    )
                    """
                )
            )
            connection.execute(text("TRUNCATE warehouse.dim_patient, warehouse.dim_site"))
            connection.execute(
                text(
                    "INSERT INTO warehouse.dim_site (site_sk, site_id, country, region) "
                    "VALUES (:site_sk, :site_id, :country, :region)"
                ),
                site_rows,
            )
            connection.execute(
                text(
                    "INSERT INTO warehouse.dim_patient "
                    "(patient_sk, subject_id, site_sk, sex, birth_year, enrolled_on) "
                    "VALUES (:patient_sk, :subject_id, :site_sk, :sex, :birth_year, :enrolled_on)"
                ),
                patient_rows,
            )
            connection.execute(
                text(
                    "GRANT SELECT ON warehouse.dim_patient, warehouse.dim_site TO dq_read, dq_apply"
                )
            )
            connection.execute(
                text(
                    "REVOKE INSERT, UPDATE, DELETE ON warehouse.dim_patient, warehouse.dim_site "
                    "FROM dq_read, dq_apply"
                )
            )
    finally:
        engine.dispose()


def provision_null_fill_apply_login(admin_dsn: str) -> str:
    """Create a separate least-privilege login for opted-in dim_patient.sex null_fill.

    Default dq_apply remains quarantine-only. This login is non-superuser, is not a
    member of dq_apply, and receives only column-level SELECT (patient_sk, sex) and
    UPDATE (sex) on warehouse.dim_patient plus EXECUTE on the SECURITY DEFINER
    apply-audit functions.
    """
    engine = make_engine(admin_dsn)
    password = secrets.token_hex(16)
    try:
        with engine.begin() as connection:
            current_db = str(connection.execute(text("SELECT current_database()")).scalar_one())
            database = current_db.replace('"', '""')
            connection.execute(
                text("SELECT set_config('dq.null_fill_pw', :password, true)"),
                {"password": password},
            )
            connection.execute(
                text(
                    f"""
                    DO $null_fill_roles$
                    DECLARE
                      v_pw TEXT := current_setting('dq.null_fill_pw');
                    BEGIN
                      PERFORM set_config('dq.null_fill_pw', '', true);
                      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{NULL_FILL_ROLE}') THEN
                        CREATE ROLE {NULL_FILL_ROLE} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
                      ELSE
                        ALTER ROLE {NULL_FILL_ROLE}
                          WITH NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
                      END IF;
                      IF NOT EXISTS (
                        SELECT 1 FROM pg_roles WHERE rolname = '{NULL_FILL_APPLY_LOGIN}'
                      ) THEN
                        EXECUTE format(
                          'CREATE ROLE %I LOGIN PASSWORD %L INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE',
                          '{NULL_FILL_APPLY_LOGIN}',
                          v_pw
                        );
                      ELSE
                        EXECUTE format(
                          'ALTER ROLE %I WITH LOGIN PASSWORD %L INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE',
                          '{NULL_FILL_APPLY_LOGIN}',
                          v_pw
                        );
                      END IF;
                    END
                    $null_fill_roles$;
                    """
                )
            )
            connection.execute(
                text(
                    f"REVOKE dq_read, dq_audit, dq_apply FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN}"
                )
            )
            connection.execute(
                text(
                    f"REVOKE CREATE ON SCHEMA warehouse, dq "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN}"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL TABLES IN SCHEMA warehouse "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN}"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL TABLES IN SCHEMA dq "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN}"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA dq "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN}"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL FUNCTIONS IN SCHEMA dq "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN}"
                )
            )
            connection.execute(
                text(f'GRANT CONNECT ON DATABASE "{database}" TO {NULL_FILL_APPLY_LOGIN}')
            )
            connection.execute(text(f"GRANT USAGE ON SCHEMA warehouse, dq TO {NULL_FILL_ROLE}"))
            connection.execute(
                text(
                    f"GRANT SELECT (patient_sk, sex), UPDATE (sex) "
                    f"ON TABLE warehouse.dim_patient TO {NULL_FILL_ROLE}"
                )
            )
            connection.execute(
                text(
                    "GRANT EXECUTE ON FUNCTION dq.record_apply_result("
                    "TEXT, TEXT, JSONB, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, INTEGER, TEXT, INTEGER"
                    f") TO {NULL_FILL_ROLE}"
                )
            )
            connection.execute(
                text(f"GRANT EXECUTE ON FUNCTION dq.admission_consumed(TEXT) TO {NULL_FILL_ROLE}")
            )
            connection.execute(
                text(
                    f"GRANT EXECUTE ON FUNCTION dq.committed_apply_result(TEXT) TO {NULL_FILL_ROLE}"
                )
            )
            connection.execute(text(f"GRANT {NULL_FILL_ROLE} TO {NULL_FILL_APPLY_LOGIN}"))
    except SQLAlchemyError:
        raise RuntimeError("Failed to provision null_fill apply login") from None
    finally:
        engine.dispose()
    return login_dsn(admin_dsn, user=NULL_FILL_APPLY_LOGIN, password=password)
