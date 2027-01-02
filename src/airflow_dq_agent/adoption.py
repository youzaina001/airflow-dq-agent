"""Packaged adopter example: one external invoice table and restricted logins."""

from __future__ import annotations

import secrets
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine, make_url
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

_USER_SCHEMA_FILTER = (
    "n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\\_%'"
)
# Everything that would let the null_fill login change data beyond UPDATE (sex) on
# warehouse.dim_patient: role attributes of the login or its role, any other role it
# belongs to, ADMIN or SET on its role membership, owned databases, schemas or relations,
# CREATE on the current database or any schema, SECURITY DEFINER functions other than the
# three apply-audit ones, table, sequence, or column write privileges, any grant option on
# a table, column, sequence, function, schema, or database, and default privileges that
# would grant writes on future objects, including PUBLIC grants.
_NULL_FILL_ALLOWED_DEFINER_FUNCTIONS = (
    "dq.admission_consumed(text)",
    "dq.committed_apply_result(text)",
    "dq.record_apply_result(text, text, jsonb, text, text, text, text, text, text, integer, "
    "text, integer)",
)
_NULL_FILL_PRIVILEGE_VIOLATIONS_SQL = f"""
SELECT 'role attribute ' || flag.attr || ' on ' || r.rolname AS violation
FROM pg_roles AS r
CROSS JOIN LATERAL (
  VALUES ('SUPERUSER', r.rolsuper), ('CREATEDB', r.rolcreatedb),
         ('CREATEROLE', r.rolcreaterole), ('REPLICATION', r.rolreplication),
         ('BYPASSRLS', r.rolbypassrls)
) AS flag(attr, enabled)
WHERE r.rolname IN (CAST(:login AS name), CAST(:role AS name)) AND flag.enabled
UNION ALL
SELECT DISTINCT 'membership option ' || flag.option || ' on ' || granted.rolname
FROM pg_auth_members AS am
JOIN pg_roles AS granted ON granted.oid = am.roleid
JOIN pg_roles AS member ON member.oid = am.member
CROSS JOIN LATERAL (
  VALUES ('ADMIN', am.admin_option), ('SET', am.set_option)
) AS flag(option, enabled)
WHERE member.rolname = CAST(:login AS name) AND flag.enabled
UNION ALL
SELECT 'member of ' || other.rolname
FROM pg_roles AS other
WHERE other.rolname NOT IN (CAST(:login AS name), CAST(:role AS name))
  AND pg_has_role(CAST(:login AS name), other.oid, 'MEMBER')
UNION ALL
SELECT 'owns database ' || d.datname
FROM pg_database AS d
WHERE pg_has_role(CAST(:login AS name), d.datdba, 'MEMBER')
UNION ALL
SELECT 'create on database ' || current_database()
WHERE has_database_privilege(CAST(:login AS name), current_database(), 'CREATE')
UNION ALL
SELECT 'owns schema ' || n.nspname
FROM pg_namespace AS n
WHERE {_USER_SCHEMA_FILTER}
  AND pg_has_role(CAST(:login AS name), n.nspowner, 'MEMBER')
UNION ALL
SELECT 'create on schema ' || n.nspname
FROM pg_namespace AS n
WHERE {_USER_SCHEMA_FILTER}
  AND has_schema_privilege(CAST(:login AS name), n.oid, 'CREATE')
UNION ALL
SELECT 'security definer function ' || signature.sig
FROM pg_proc AS p
JOIN pg_namespace AS n ON n.oid = p.pronamespace
CROSS JOIN LATERAL (
  SELECT n.nspname || '.' || p.proname || '(' || oidvectortypes(p.proargtypes) || ')'
) AS signature(sig)
WHERE {_USER_SCHEMA_FILTER}
  AND p.prosecdef
  AND signature.sig NOT IN ({", ".join(f"'{sig}'" for sig in _NULL_FILL_ALLOWED_DEFINER_FUNCTIONS)})
  AND has_function_privilege(CAST(:login AS name), p.oid, 'EXECUTE')
UNION ALL
SELECT 'owns ' || n.nspname || '.' || c.relname
FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE {_USER_SCHEMA_FILTER}
  AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
  AND pg_has_role(CAST(:login AS name), c.relowner, 'MEMBER')
UNION ALL
SELECT 'table write on ' || n.nspname || '.' || c.relname
FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE {_USER_SCHEMA_FILTER}
  AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
  AND has_table_privilege(
    CAST(:login AS name), c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER'
  )
UNION ALL
SELECT 'sequence write on ' || n.nspname || '.' || c.relname
FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE {_USER_SCHEMA_FILTER}
  AND c.relkind = 'S'
  -- CASE keeps the planner from calling has_sequence_privilege on non-sequences.
  AND CASE
    -- USAGE alone allows nextval(), which advances the sequence.
    WHEN c.relkind = 'S'
      THEN has_sequence_privilege(CAST(:login AS name), c.oid, 'USAGE, UPDATE')
    ELSE false
  END
UNION ALL
SELECT 'column write on ' || n.nspname || '.' || c.relname || '.' || a.attname
FROM pg_attribute AS a
JOIN pg_class AS c ON c.oid = a.attrelid
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE {_USER_SCHEMA_FILTER}
  AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
  AND a.attnum > 0
  AND NOT a.attisdropped
  AND NOT has_table_privilege(CAST(:login AS name), c.oid, 'INSERT, UPDATE')
  AND (
    has_column_privilege(CAST(:login AS name), c.oid, a.attnum, 'INSERT')
    OR (
      has_column_privilege(CAST(:login AS name), c.oid, a.attnum, 'UPDATE')
      AND NOT (n.nspname = 'warehouse' AND c.relname = 'dim_patient' AND a.attname = 'sex')
    )
  )
UNION ALL
SELECT 'grant option on ' || n.nspname || '.' || c.relname
FROM pg_class AS c
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE {_USER_SCHEMA_FILTER}
  AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
  AND (
    has_table_privilege(
      CAST(:login AS name), c.oid,
      'SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION, UPDATE WITH GRANT OPTION, '
      'DELETE WITH GRANT OPTION, TRUNCATE WITH GRANT OPTION, '
      'REFERENCES WITH GRANT OPTION, TRIGGER WITH GRANT OPTION'
    )
    OR EXISTS (
      SELECT 1
      FROM pg_attribute AS a
      WHERE a.attrelid = c.oid
        AND a.attnum > 0
        AND NOT a.attisdropped
        AND has_column_privilege(
          CAST(:login AS name), c.oid, a.attnum,
          'SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION, UPDATE WITH GRANT OPTION, '
          'REFERENCES WITH GRANT OPTION'
        )
    )
  )
UNION ALL
SELECT 'grant option on ' || n.nspname || '.' || c.relname
FROM pg_class AS c
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE {_USER_SCHEMA_FILTER}
  AND c.relkind = 'S'
  -- The CASE keeps the planner from calling this on non-sequences before the filter.
  AND CASE WHEN c.relkind = 'S' THEN has_sequence_privilege(
    CAST(:login AS name), c.oid,
    'USAGE WITH GRANT OPTION, SELECT WITH GRANT OPTION, UPDATE WITH GRANT OPTION'
  ) END
UNION ALL
SELECT 'grant option on function ' || CAST(CAST(p.oid AS regprocedure) AS text)
FROM pg_proc AS p
JOIN pg_namespace AS n ON n.oid = p.pronamespace
WHERE {_USER_SCHEMA_FILTER}
  AND has_function_privilege(CAST(:login AS name), p.oid, 'EXECUTE WITH GRANT OPTION')
UNION ALL
SELECT 'grant option on schema ' || n.nspname
FROM pg_namespace AS n
WHERE {_USER_SCHEMA_FILTER}
  AND has_schema_privilege(
    CAST(:login AS name), n.oid, 'USAGE WITH GRANT OPTION, CREATE WITH GRANT OPTION'
  )
UNION ALL
SELECT 'grant option on database ' || d.datname
FROM pg_database AS d
WHERE has_database_privilege(
    CAST(:login AS name), d.oid,
    'CONNECT WITH GRANT OPTION, TEMPORARY WITH GRANT OPTION, CREATE WITH GRANT OPTION'
  )
UNION ALL
SELECT DISTINCT 'default privilege ' || acl.privilege_type || ' for '
  || CASE WHEN acl.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(acl.grantee) END
FROM pg_default_acl AS d
CROSS JOIN LATERAL aclexplode(d.defaclacl) AS acl
WHERE (
    (d.defaclobjtype = 'r'
      AND acl.privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'TRIGGER'))
    OR (d.defaclobjtype = 'S' AND acl.privilege_type IN ('USAGE', 'UPDATE'))
    OR (d.defaclobjtype = 'n' AND acl.privilege_type = 'CREATE')
  )
  AND (acl.grantee = 0 OR pg_has_role(CAST(:login AS name), acl.grantee, 'MEMBER'))
ORDER BY 1
"""


class NullFillCredentialError(RuntimeError):
    """The null_fill apply connection is not the dedicated least-privilege login."""


def _refuse_wider_null_fill_privileges(connection: Connection) -> None:
    rows = connection.execute(
        text(_NULL_FILL_PRIVILEGE_VIOLATIONS_SQL),
        {"login": NULL_FILL_APPLY_LOGIN, "role": NULL_FILL_ROLE},
    )
    violations = [str(row[0]) for row in rows]
    if violations:
        raise NullFillCredentialError(
            f"{NULL_FILL_APPLY_LOGIN} can change more than warehouse.dim_patient.sex: "
            + "; ".join(violations)
        )


def verify_null_fill_apply_identity(engine: Engine) -> None:
    """Refuse unless ``engine`` connects as the dedicated, least-privilege null_fill login.

    The check runs as the connected role, so it sees the privileges that role really has,
    whether granted directly, inherited through role membership, or granted to PUBLIC.
    """
    with engine.connect() as connection:
        session_user, current_user = connection.execute(
            text("SELECT session_user, current_user")
        ).one()
        if {str(session_user), str(current_user)} != {NULL_FILL_APPLY_LOGIN}:
            raise NullFillCredentialError(
                f"APPLY_DSN connects as {str(session_user)!r}, not {NULL_FILL_APPLY_LOGIN!r}; "
                "null_fill applies only through provision_null_fill_apply_login"
            )
        _refuse_wider_null_fill_privileges(connection)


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
    expected_contract = TableContract(
        table=NULL_FILL_PATIENT_TABLE,
        grain="one row per patient_sk",
        description="Synthetic subjects for opted-in governed null_fill remediation. No real PII.",
        primary_key=["patient_sk"],
        allow_null_fill=True,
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
    expected_policy = CheckPolicy(
        action_id="null_fill",
        parameters={"fill_value": NULL_FILL_PATIENT_VALUE},
    )
    existing = CHECK_SPECS.get(NULL_FILL_PATIENT_CHECK_ID)
    if existing is not None and existing.policies != [expected_policy]:
        raise ValueError(
            f"{NULL_FILL_PATIENT_CHECK_ID!r} is already registered with a different Check Policy"
        )
    live_contract = TABLE_CONTRACTS.get(NULL_FILL_PATIENT_TABLE)
    if live_contract is not None:
        if live_contract.allow_null_fill is not True:
            raise ValueError(
                f"{NULL_FILL_PATIENT_TABLE!r} is already registered with allow_null_fill=False"
            )
        if live_contract != expected_contract:
            differing = ", ".join(
                name
                for name in TableContract.model_fields
                if getattr(live_contract, name) != getattr(expected_contract, name)
            )
            detail = (
                f"got {live_contract.qualified!r}; differing fields: {differing}"
                if live_contract.qualified != expected_contract.qualified
                else f"differing fields: {differing}"
            )
            raise ValueError(
                f"{NULL_FILL_PATIENT_TABLE!r} is already registered with an incompatible "
                f"TableContract ({detail})"
            )
    if existing is not None and (
        existing.table,
        existing.column,
        existing.dimension,
        existing.contract_id,
    ) != (
        NULL_FILL_PATIENT_TABLE,
        NULL_FILL_PATIENT_COLUMN,
        Dimension.COMPLETENESS,
        expected_contract.contract_id,
    ):
        raise ValueError(
            f"{NULL_FILL_PATIENT_CHECK_ID!r} is already registered with an incompatible CheckSpec"
        )
    if live_contract is None:
        register_contract(expected_contract)
    if existing is not None:
        return
    try:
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
    except Exception:
        if live_contract is None:
            del TABLE_CONTRACTS[NULL_FILL_PATIENT_TABLE]
        raise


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

    Default dq_apply remains quarantine-only. The login and its role are reset to hold no
    role attributes (SUPERUSER, CREATEDB, CREATEROLE, REPLICATION, BYPASSRLS). The login
    belongs to no role but dq_null_fill_apply, regranted without ADMIN or SET, and
    receives only column-level SELECT (patient_sk, sex) and UPDATE (sex) on
    warehouse.dim_patient plus EXECUTE on the SECURITY DEFINER apply-audit functions.
    CREATE on the database and on the warehouse and dq schemas, and every table and
    sequence privilege in those schemas, is revoked. If any other write path remains, for
    example a grant to PUBLIC, an owned schema or database, a default privilege, or another
    SECURITY DEFINER function, it raises NullFillCredentialError and rolls back, so the
    previous password stays valid.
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
                        CREATE ROLE {NULL_FILL_ROLE}
                          NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
                      ELSE
                        ALTER ROLE {NULL_FILL_ROLE} WITH
                          NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
                      END IF;
                      IF NOT EXISTS (
                        SELECT 1 FROM pg_roles WHERE rolname = '{NULL_FILL_APPLY_LOGIN}'
                      ) THEN
                        EXECUTE format(
                          'CREATE ROLE %I LOGIN PASSWORD %L INHERIT NOSUPERUSER NOCREATEDB '
                          'NOCREATEROLE NOREPLICATION NOBYPASSRLS',
                          '{NULL_FILL_APPLY_LOGIN}',
                          v_pw
                        );
                      ELSE
                        EXECUTE format(
                          'ALTER ROLE %I WITH LOGIN PASSWORD %L INHERIT NOSUPERUSER NOCREATEDB '
                          'NOCREATEROLE NOREPLICATION NOBYPASSRLS',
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
                    f"""
                    DO $null_fill_memberships$
                    DECLARE
                      m RECORD;
                    BEGIN
                      FOR m IN
                        SELECT granted.rolname AS granted_role,
                               member.rolname AS member_role,
                               grantor.rolname AS grantor_role
                        FROM pg_auth_members AS am
                        JOIN pg_roles AS granted ON granted.oid = am.roleid
                        JOIN pg_roles AS member ON member.oid = am.member
                        LEFT JOIN pg_roles AS grantor ON grantor.oid = am.grantor
                        WHERE member.rolname IN ('{NULL_FILL_ROLE}', '{NULL_FILL_APPLY_LOGIN}')
                      LOOP
                        IF m.grantor_role IS NULL THEN
                          EXECUTE format(
                            'REVOKE %I FROM %I CASCADE', m.granted_role, m.member_role
                          );
                        ELSE
                          EXECUTE format(
                            'REVOKE %I FROM %I GRANTED BY %I CASCADE',
                            m.granted_role,
                            m.member_role,
                            m.grantor_role
                          );
                        END IF;
                      END LOOP;
                    END
                    $null_fill_memberships$;
                    """
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON SCHEMA warehouse, dq "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN} CASCADE"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL TABLES IN SCHEMA warehouse "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN} CASCADE"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA warehouse "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN} CASCADE"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL TABLES IN SCHEMA dq "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN} CASCADE"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA dq "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN} CASCADE"
                )
            )
            connection.execute(
                text(
                    f"REVOKE ALL ON ALL FUNCTIONS IN SCHEMA dq "
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN} CASCADE"
                )
            )
            connection.execute(
                text(
                    f'REVOKE ALL ON DATABASE "{database}" '
                    f"FROM {NULL_FILL_ROLE}, {NULL_FILL_APPLY_LOGIN} CASCADE"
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
            # Every membership was revoked above. Regrant the one allowed membership so it
            # cannot pass the role on (ADMIN) or switch into it (SET ROLE).
            connection.execute(
                text(
                    f"GRANT {NULL_FILL_ROLE} TO {NULL_FILL_APPLY_LOGIN} "
                    "WITH ADMIN FALSE, INHERIT TRUE, SET FALSE"
                )
            )
            # Grants this function does not own (PUBLIC, other schemas) cannot be revoked
            # safely here; refuse and roll back instead of returning a wider credential.
            _refuse_wider_null_fill_privileges(connection)
    except SQLAlchemyError:
        raise RuntimeError("Failed to provision null_fill apply login") from None
    finally:
        engine.dispose()
    return login_dsn(admin_dsn, user=NULL_FILL_APPLY_LOGIN, password=password)
