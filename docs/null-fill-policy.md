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
2. Target table must be in `null_fill.allowed_tables` and have a single-column primary key.
3. Target column cannot be part of the primary key.
4. `fill_value` cannot be `NULL`, must coerce to the declared column `dtype`, and must belong to `allowed_values` when declared.
5. Candidate proposals can only name `action_id: "null_fill"` and cite failed-check `QualityEvidence`; the compiler derives the target column and fixed fill value from the Check Policy and binds both into the `ApprovalReview` fingerprint.
6. Human approval review explicitly renders `Source UPDATE` in place, the target table and column, the fixed fill value, exact target count and `target_fingerprint`, and non-reversibility (`Not reversible: modifies source rows in place with no automatic undo.`). Shadow Review text renders the same `Source UPDATE` effect, exact target count, non-reversibility, and plan, review, and evaluation fingerprints (`target_fingerprint` is carried in the `ApprovalReview` JSON payload).

## Separate Least-Privilege Credential

`provision_null_fill_apply_login(admin_dsn)` creates a separate `NOLOGIN` role (`dq_null_fill_apply`) and `LOGIN` role (`dq_null_fill_apply_login`, `NOSUPERUSER NOCREATEDB NOCREATEROLE`, not a member of `dq_apply`, `dq_read`, or `dq_audit`). It grants only:

- `CONNECT` on the warehouse database
- `USAGE` on schemas `warehouse` and `dq`
- Column-level `SELECT (patient_sk, sex)` and `UPDATE (sex)` on `warehouse.dim_patient` (no table-level `UPDATE`, no other columns, no other tables, no `INSERT` or `DELETE`)
- `EXECUTE` on the `SECURITY DEFINER` apply-audit functions (`dq.record_apply_result`, `dq.admission_consumed`, `dq.committed_apply_result`) with no direct `dq` table or sequence grants

Default `dq_apply_login` remains quarantine-only and is denied `UPDATE` on `warehouse.dim_patient`.

## Verification

Preview without writing source rows or creating a Human Decision:

```bash
dq-agent shadow --registry examples/null_fill_patient_sex.yaml
```

Run the real PostgreSQL and Airflow 3.4.0 Compose proof (live privilege matrix, HITL review body privacy check, Reject, Timeout, and Approve plus post-commit SIGKILL crash and retry recovery):

```bash
make compose-hitl-null-fill
```
