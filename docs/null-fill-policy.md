# Opted-in Governed `null_fill` Policy

The default demo, `dags/dq_daily.py`, `dags/dq_shadow.py`, and `dq-agent setup` stay quarantine-only and never grant source `UPDATE` privileges. To opt into an in-place source `UPDATE` on a single disposable column, load the explicit `null_fill` policy and provision a separate least-privilege PostgreSQL login.

## Policy Contract

The packaged example targets `warehouse.dim_patient.sex` (`patient_sk` single-column primary key, nullable `utf8` with `allowed_values: [M, F, U]`) and sets `sex = 'U'` only where `sex IS NULL`:

- YAML registry: `examples/null_fill_patient_sex.yaml`
- Airflow DAG: `examples/dq_null_fill_patient_sex.py` (`dag_id="dq_null_fill_patient_sex"`)
- Programmatic helpers in `airflow_dq_agent.adoption`:
  - `register_null_fill_patient_sex()`
  - `seed_null_fill_patient_sex(dsn)`
  - `provision_null_fill_apply_login(admin_dsn)`

Every `null_fill` Check Policy enforces:

1. `dimension` must be `completeness`.
2. Target table must explicitly opt in via `TableContract.allow_null_fill=True` (strict boolean `StrictBool`, default `False`; unknown `TableContract` fields are forbidden) and have a single-column primary key.
   Unquoted `true`, `yes`, and `on` enable `allow_null_fill` in YAML. Unquoted `false`, `no`, and `off` disable it. Quoted strings and integers are invalid.
3. Target column cannot be part of the primary key.
4. `fill_value` cannot be `NULL`, must coerce to the declared column `dtype`, and must belong to `allowed_values` when declared. An `int64` value must fit the 64-bit range, and an integer for a `float64` column must convert to a float exactly (for example, `9007199254740993` is refused). The review shows the same typed value the `UPDATE` binds.
5. Candidate proposals can only name `action_id: "null_fill"` and cite failed-check `QualityEvidence`; the compiler derives the target column and fixed fill value from the Check Policy and binds both into the `ApprovalReview` fingerprint.
6. Human approval review explicitly renders `Source UPDATE` in place, the target table and column, the fixed fill value, exact target count and `target_fingerprint`, and non-reversibility (`Not reversible: modifies source rows in place with no automatic undo.`). Shadow Review text renders the same `Source UPDATE` effect, exact target count, non-reversibility, and plan, review, and evaluation fingerprints (`target_fingerprint` is carried in the `ApprovalReview` JSON payload).

## Separate Least-Privilege Credential

`provision_null_fill_apply_login(admin_dsn)` creates a separate `NOLOGIN` role (`dq_null_fill_apply`) and `LOGIN` role (`dq_null_fill_apply_login`, `NOSUPERUSER NOCREATEDB NOCREATEROLE`, not a member of `dq_apply`, `dq_read`, or `dq_audit`). It grants only:

- `CONNECT` on the warehouse database
- `USAGE` on schemas `warehouse` and `dq`
- Column-level `SELECT (patient_sk, sex)` and `UPDATE (sex)` on `warehouse.dim_patient` (no table-level `UPDATE`, no other columns, no other tables, no `INSERT` or `DELETE`)
- `EXECUTE` on the `SECURITY DEFINER` apply-audit functions (`dq.record_apply_result`, `dq.admission_consumed`, `dq.committed_apply_result`) with no direct `dq` table or sequence grants

Provisioning resets both roles to hold no role attributes, revokes every role membership of both roles, including inherited ones such as `pg_write_all_data`, and grants the login its one role again without ADMIN or SET, so it can neither pass the role on nor switch into it. It also revokes every privilege on the database and on the `warehouse` and `dq` schemas, every table and sequence privilege in those schemas, and every function privilege in `dq`, from both roles. These revokes cascade, so any right the roles passed on to another role goes too. It then checks, inside the same transaction, that the login can change nothing but `warehouse.dim_patient.sex`. The check covers role attributes of the login and its role, other role memberships, ADMIN or SET on its membership, ownership of any database, a schema, or a relation, CREATE on the database or any schema, table writes including TRIGGER, sequence USAGE or UPDATE, column writes, a grant option on any table, column, sequence, function, schema, or database, default privileges that would grant writes on future tables, sequences, or schemas, and EXECUTE on any SECURITY DEFINER function other than the three apply-audit functions in `dq`. Grants to `PUBLIC` count. If any of these remains, it raises `NullFillCredentialError`, rolls back, and leaves the previous password in place. Remove that grant and run it again. The check reads `pg_auth_members.set_option` and provisioning grants the role `WITH ... SET FALSE`, so this needs PostgreSQL 16 or later; on an older server both fail with a database error instead of returning a credential.

Set `APPLY_DSN` to the DSN this function returns. The apply task in `examples/dq_null_fill_patient_sex.py` never falls back to `WAREHOUSE_DSN`. Before it reads the admission, it connects with `APPLY_DSN`, confirms the session is `dq_null_fill_apply_login`, and runs the same privilege check. A missing `APPLY_DSN`, any other login (the warehouse owner, `dq_apply_login`), or a widened login fails the task without retrying and without touching source rows. The stock `docker-compose.yaml` defaults `APPLY_DSN` to the warehouse owner, so that default is refused.

Default `dq_apply_login` remains quarantine-only and is denied `UPDATE` on `warehouse.dim_patient`.

## Disposable Seed Data

`seed_null_fill_patient_sex(dsn)` runs `TRUNCATE warehouse.dim_patient, warehouse.dim_site` before inserting its five patients and two sites. Point it only at a disposable database, never at a warehouse that holds real rows in those tables.

## Upgrading with approvals in progress

This release adds `column`, `fill_value`, `effect_kind`, `effect`, and `reversibility` to every `ApprovalReview` item, which changes the review fingerprint that apply admission recomputes. It also adds `TableContract.allow_null_fill` (default `False`) and sets `allowed_tables=None` on `null_fill`, `quarantine_orphans`, and `dedupe_keep_min_pk`, which changes the `Policy Snapshot` fingerprint for compiled plans. An approval recorded before the upgrade, for any action including quarantine, no longer matches and admission refuses it. Nothing is applied in that case.

1. Before deploying, let pending HITL approvals finish, or reject them in Airflow.
2. Deploy the upgrade.
3. Re-run each affected DAG so it prepares a fresh review with the new fields, then approve that review.

Approvals made after the upgrade are admitted normally.

## Verification

Preview without writing source rows or creating a Human Decision:

```bash
dq-agent shadow --registry examples/null_fill_patient_sex.yaml
```

Run the real PostgreSQL and Airflow 3.4.0 Compose proof (live privilege matrix, HITL review body privacy check, Reject, Timeout, and Approve plus post-commit SIGKILL crash and retry recovery):

```bash
make compose-hitl-null-fill
```

The proof always runs in its own Compose project named `dq-null-fill-proof-<time>-<pid>`, never in the checkout's standard project, because it truncates the seeded tables, the quarantine rows, and the Apply Log. It refuses a name without the `dq-null-fill-proof-` prefix or a project that already has containers, volumes, or networks. It always uses the checkout's `docker-compose.yaml`, ignores `COMPOSE_FILE` and `AIRFLOW_PROJ_DIR`, and runs the containers as your user unless `AIRFLOW_UID` is set, so it also works outside `make`. On exit it removes only that project and its volumes. Set `DQ_NULL_FILL_PROOF_KEEP=1` to stop the project and keep it for inspection instead. The proof still binds host ports `8080`, `8000`, and `5433`, and it stages files in the checkout's `dags/` and `traces/` folders, which every stack started from this checkout mounts. Stop any other stack from this checkout, or one that uses those ports, before you run it. It reads no `.env` file, so the stock Compose defaults apply.
