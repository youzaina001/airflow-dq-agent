# Changelog

## Unreleased

### Added

- `airflow_dq_agent.verifier`, the supported interface for downstream
  consumers such as `dq-agent-rlvr` (ADR-0005). `verify_proposal(report,
  proposal, *, target_sets, settings=None)` returns a `Verdict` (candidate
  evaluation, compiled plan, plan evaluation, `authorized`,
  `refusal_reasons`) and persists nothing. The module also exports the
  target-set protocols, `fingerprint_target_rows`, `stub_proposal`,
  `use_registry`, `clear_registry` and `preserved_registry`.

### Changed

- Promoted three private names that `dq-agent-rlvr` already depended on:
  `agent.runner._stub_proposal` is now `stub_proposal`,
  `planning.targets._fingerprint_target_rows` is now
  `fingerprint_target_rows`, and `planning.compiler._KeyAwareTargetSetResolver`
  is now `KeyAwareTargetSetResolver`. The private spellings are removed.
- Renamed the domain glossary from `CONTEXT.md` to `GLOSSARY.md`.

- **Breaking (Policy Snapshot):** Added strict-boolean fail-closed
  `TableContract.allow_null_fill: StrictBool = False` opt-in enforcement on
  `null_fill` (with `extra="forbid"` on `TableContract`) and lifted hardcoded
  demo `allowed_tables` sets (`allowed_tables=None`) across `null_fill`,
  `quarantine_orphans`, and `dedupe_keep_min_pk`. Any contracted table may now
  register `quarantine_orphans` and `dedupe_keep_min_pk`, bound to `CheckSpec`
  foreign-key and `business_key` rules. Because `TableContract` and
  `RemediationAction.allowed_tables` enter canonical policy serialization, this
  release documents and versions an intentional `Policy Snapshot` fingerprint
  change while `RENDERER_VERSION` stays `controlled-renderer-v2` (rendered SQL
  templates did not change). Finish or reject pending Human Decisions and
  re-run DAGs for a fresh plan and Human Decision after upgrading.
- **Breaking:** Every `ApprovalReview` item now carries `column`,
  `fill_value`, `effect_kind`, `effect`, and `reversibility`, which changes the
  review fingerprint that apply admission recomputes. An approval recorded
  before the upgrade, for any action, is refused at admission and applies
  nothing. Finish or reject pending approvals before deploying, then re-run the
  DAGs for a fresh review (see `docs/null-fill-policy.md`) (#10).
- **Breaking:** Split `apply_plan` into `dry_run_plan` and `apply_plan` (both
  exported from `airflow_dq_agent.apply`). Removed the `dry_run: bool` flag,
  removed `now` in favor of `clock` on both `apply_plan` and
  `admitted_transaction`, and made `apply_admission: ApplyAdmission` required and
  keyword-only on `apply_plan`, so legacy PR3 positional
  `apply_plan(plan, evaluation, admission, ...)` and `admission=...` preview
  calls, omitted admissions, and static `now=...` timestamps now raise
  `TypeError` (and fail static type checking) before connecting instead of
  silently mutating under the removed `dry_run=True` default. `dry_run_plan`
  takes no `apply_admission`, `admission`, `now`, `clock`, or `audit_sink`,
  returns `ApplyResult` with `dry_run=True` and `admission_id=None`, always
  links its `dry_run` Audit Lineage event to `evaluation.audit_event_id`, and
  refuses a mismatched Warehouse Environment before connecting.
- **Breaking:** Replaced `PostgresTargetSetResolver.lock_and_resolve` and
  `PostgresTargetSetResolver.resolve_item` with one `recheck(connection, item)`
  method (#48).
- **Breaking:** Delegated `hitl.parse_approval_output` to
  `validate_human_decision` so allow-list and approval-note refusals now raise
  unified `Refusing Human Decision: ...` messages (replacing
  `ApprovalOperator ...`), and updated `record_human_decision` to validate each
  Human Decision once across both provider-output and `HumanDecision` inputs.
- OpenCodeReview CI disables background self-updates so the pinned CLI
  stays at 1.12.11, and reports installation or execution errors as failed
  checks instead of masking them as successful reviews.
- OpenCodeReview job timeout is 60 minutes and the per-group review
  deadline is 30 minutes, so grouped OpenRouter reviews are less likely
  to abort as `timeout`. The dispatch dropdown is `z-ai/glm-5.3-flash`,
  `z-ai/glm-5.3-flashx`, and `deepseek/deepseek-v4.1-flash`, with a
  `reasoning_effort` input (default `low`).

### Added

- Optional `settings: Settings | None = None` parameter on `evaluate_proposal`
  so callers and offline evaluators can pass deterministic thresholds without
  reading process `.env` state on each call.
- Governed, opted-in `null_fill` remediation for disposable
  `warehouse.dim_patient.sex` rows, with whole-plan human approval of the exact
  typed value and target set, and an example DAG
  (`examples/dq_null_fill_patient_sex.py`). The DAG applies only through
  `APPLY_DSN` connected as `dq_null_fill_apply_login`, with no fallback to
  `WAREHOUSE_DSN`. `provision_null_fill_apply_login` creates that login, holding
  its one role without ADMIN or SET, and `verify_null_fill_apply_identity` with
  `NullFillCredentialError` refuses any other identity or any wider write path,
  including role attributes on either role, any grant option, and default
  privileges. Requires PostgreSQL 16 or later. `make compose-hitl-null-fill`
  runs the Airflow proof in its own disposable Compose project. See
  `docs/null-fill-policy.md` (#10).
- Pure, connection-free `AuthorizationGate` in
  `airflow_dq_agent.planning.authorization` (`authorize_admission`,
  `authorize_apply`, `authorize_dry_run`, and `AdmissionGrant`) preserving
  per-mode multi-fault refusal precedence (#57).
- Apply Admission transaction lifecycle in `airflow_dq_agent.planning.admission`:
  `admitted_transaction`, `CommittedApplyRecord`, typed `AdmissionExpiredError`
  (replacing string-matched expiry checks), and typed `AdmissionConsumedError`
  (#49, #31).
- Optional dependency injection parameters `resolver: TargetSetRechecker | None`
  (`airflow_dq_agent.planning.targets`) and `audit_trail: LineageAppender | None`
  (`airflow_dq_agent.traces`, satisfied by `AuditTrail`) on `dry_run_plan` and
  `apply_plan`, keeping `audit_sink` on `apply_plan` for supplementary
  post-commit JSONL export (#58).
- OpenCodeReview (`ocr`) integration: project review rules in
  `.opencodereview/rule.json`, `make review*` targets, and an on-demand
  OpenRouter-backed PR workflow (manual `workflow_dispatch` with a model
  dropdown, or `/ocreview` on a pull request). See `docs/ocr-code-review.md`.
- Weekly Dependabot version updates for `uv` (`pyproject.toml` / `uv.lock`)
  and GitHub Actions. Minor and patch bumps are grouped per ecosystem;
  major updates stay in their own pull requests.
- Packaged external-invoice adopter example: `register_external_invoice`,
  restricted read/audit/apply login provisioning, and
  `examples/dq_external_invoice.py` for Airflow quarantine copies.
- Committed-result recovery (#29, PR #77): retrying a committed Apply Admission
  returns the original apply result with the same identity and counts through
  read-only recovery, without a second mutation.
- Compose HITL crash/retry proof (`scripts/compose-hitl-crash-retry.sh`): a lost
  apply-task success after PostgreSQL commit recovers the original quarantine
  copy of invoices 102 and 104 without a second mutation.

### Fixed

- Recheck the clock after `SET LOCAL statement_timeout` and
  `SET LOCAL lock_timeout` when arming admission deadlines before each mutation
  statement and `dq.record_apply_result` (with payload hashes and JSON
  serialized before arming), and accept `clock` rather than a static `now`
  timestamp on `apply_plan` and `admitted_transaction` so statements do not
  start on an expired Apply Admission (#31).
- Append the `dry_run` Audit Lineage event after commit and outside the
  transaction error handler in `dry_run_plan` so a post-commit append fault
  cannot emit a duplicate `apply_failed` event.

## 0.2.0 - 2026-09-06

### Added

- `register_contract`, `register_check`, and `load_registry` so a warehouse can
  declare table contracts and check specs without forking this repository.
- YAML loader validation errors name the file and the offending field.

### Changed

- The synthetic demo warehouse, fixtures, and seed live in
  `airflow_dq_agent.demo`. Importing the governance core no longer registers
  demo tables or checks.
- Compose and `make catalog` run `python -m airflow_dq_agent.demo.catalog`,
  which registers the synthetic warehouse before starting the generic MCP
  server. `airflow_dq_agent.catalog.mcp_server` still starts with empty
  catalogs.

## 0.1.0

Initial reference implementation.
