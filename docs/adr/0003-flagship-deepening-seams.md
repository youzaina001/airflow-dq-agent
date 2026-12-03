# Run the four-PR flagship deepening sprint ahead of deferred C3 and C4

The #111 dependency order placed the fingerprint and audit deepening chain (#55, #56, #59, #109, collected as deferred C4) and the global governance catalog (#110 with parked `db7b91d`, collected as deferred C3) ahead of the flagship architecture items. That order exists so deep modules are not rewritten twice, but each flagship PR adds a seam no deferred item owns, and none of them touches fingerprint serialization, canonical fingerprint payload ownership (#55, #56), durable projection privacy locks (#59), or global `_GOVERNED_ACTIONS` mutation. This ADR records the deviation: the flagship sprint runs now, PR1 through PR4, and C3/C4 stay deferred.

The sprint:

1. PR1 (`feat/flagship-credibility-cleanup`): Candidate 5 flagship credibility cleanup plus this ADR.
2. PR2 (`feat/warehouse-binding-audit-trail`): Candidate 1 (`WarehouseBinding`, `AuditTrail`, `read_quality_suite`, LedgerLens compatibility adapter).
3. PR3 (`feat/scale-hardening`): Scale Hardening: the reworked `e17a87a` explicit column projection on `read_quality_suite(engine)`, renderer-owned `LIMIT :row_limit` (`cap + 1`) target-set bounds with caller-passed `max_target_rows` and an apply-time `item.target_set.count + 1` cap keeping `canonical_fingerprint` as the sole serializer, and an opt-in PostgreSQL scale benchmark. Global `_GOVERNED_ACTIONS` mutation stays parked for deferred C3.
4. PR4 (`feat/authorization-gate-apply-split`): Candidate 2: a pure connection-free `AuthorizationGate` with typed `authorize_admission`, `authorize_apply`, and `authorize_dry_run` preserving `#57` multi-fault refusal precedence; dry-run warehouse-environment matching strengthening kept separate from the `#57` behavior-preserving refactor; `admitted_transaction`, typed `AdmissionExpiredError`, a post-`SET LOCAL lock_timeout` clock recheck for `#31`, and unified read-only committed-result recovery living directly in `planning/admission.py` per `#49`; a unified `recheck(connection, item)` with dependency injection in split `dry_run_plan` / `apply_plan`; single-pass `hitl.py` delegation.

Why PR1 -> PR2 -> PR3 -> PR4 runs ahead of deferred C4 and C3: PR1 first removes dead surface (pandera/sqlglot, obsolete proposal-SQL models, non-deterministic `allowed_tables` ordering, `login_dsn` query-parameter leakage, hardcoded demo lineage) so the new seams land on a clean module set with high locality. PR2 then adds the entry-edge `WarehouseBinding`/`AuditTrail` seam that ADR-0002 already commits #58/#60/#61 to build on, so the deferred fingerprint/audit work leverages that seam instead of rewriting engine creation a third time. C4 and C3 remain deferred because nothing in PR1-PR4 depends on their internals, and PR3 explicitly keeps the parked `db7b91d` global registry mutation out of scope. Scale Hardening runs after PR2 so the `e17a87a` column-projection rework and renderer-owned row-limit bounds land on top of the rebound `read_quality_suite(engine)` seam: porting them earlier would touch `PostgresTargetSetResolver`, `quality/suite.py`, `test_caller_supplied_engines.py`, and `apply_plan` twice.

## Standing Rules Carried Forward from #65 and #111

- Intentional rechecking across seams stays intact: proposal evaluation, compilation, admission, and in-transaction TOCTOU apply rechecks remain independent gates. Never collapse Check Policy into proposal evaluation, and never skip in-transaction rechecks.
- No dependency-injection container, no generic repository framework, and no seam with only one adapter.
- Intentional identity-change policy: changes affecting canonical fingerprints must be deliberate, documented, and versioned. PR1 preserves `preview_sql` until C4 and `"dry_run"` in `_result_fingerprint`, and it fixes the non-deterministic `allowed_tables` hash-seed ordering in JSON serialization, which is a deliberate, documented fingerprint change.
- No DAG consolidation: `#108` stays deferred; `dags/dq_daily.py`, `dags/dq_shadow.py`, and `examples/dq_external_invoice.py` remain separate callers.
- Distinct read, audit, and apply PostgreSQL logins remain the adopter contract; quarantine copies target rows and never repairs source rows (`#10` `null_fill` stays parked).

## Target Seams and Compatibility Contracts

- PR2 `WarehouseBinding`: an engine-only frozen value `WarehouseBinding(engine: Engine)` in `warehouse/db.py` with a computed `@property environment_id` derived via normalized `warehouse_environment_id`, zero `from_dsn` factories inside core deepening seams per ADR-0002, and `warehouse_environment_id: str` on `TargetSetResolver`.
- PR2 `AuditTrail` and `read_quality_suite(engine)`: an explicit-config `AuditTrail(postgres, jsonl_dir, require_postgres)` constructed at entry edges, with zero `get_settings()` calls inside `AuditTrail` and single-transaction `PostgresAuditSink.record_report(report, event)`. Canonical fingerprint serialization stays in `contracts/fingerprints.py` and deferred C4. Audit fails closed whenever HITL is active or a caller supplies an audit sink per ADR-0002; the post-commit mirror reports outcomes without throwing; `read_quality_suite(engine)` is cleanly separated from audit persistence.
- LedgerLens compatibility contract: `run_quality_suite(dsn=None, *, read_engine=None, audit_sink=None)` remains as a thin compatibility adapter preserving positional `run_quality_suite(read_dsn)` and module-attribute `make_engine` resolution across `warehouse.db`, `quality.suite`, and `traces.writer`, verified by a core 3-module rebinding regression test alongside ADR-0002's caller-supplied engine/sink seam.
- PR4 `AuthorizationGate` versus dry-run strengthening: keep `AuthorizationGate` connection-free (`authorize_admission`, `authorize_apply`, `authorize_dry_run` over a private ordered check table preserving `#57` multi-fault refusal precedence, leaving `evals/harness.py` direct and in-transaction rechecks raw), and keep dry-run warehouse-environment matching strengthening in its own commit/test slice.

## Considered Options

- **Keep strict #111 order and block PR2/PR4 behind C4.** Rejected: the flagship seams do not depend on fingerprint serialization, canonical fingerprint payload ownership (#55, #56), or durable projection privacy locks (#59), and deferring them forces #58/#60/#61 to rewrite engine creation again after PR2 lands anyway.
- **Port Scale Hardening before Candidate 1 (PR2).** Rejected: that would touch `PostgresTargetSetResolver`, `quality/suite.py`, `test_caller_supplied_engines.py`, and `apply_plan` twice, once before and once after the `read_quality_suite(engine)` rebinding.
- **Put `from_dsn` factories on `WarehouseBinding`.** Rejected: ADR-0002 forbids `from_dsn` inside core deepening seams; the binding stays engine-only and DSN choice stays at entry edges.
- **Drop the `run_quality_suite` compatibility adapter immediately.** Rejected: LedgerLens pins positional `run_quality_suite(read_dsn)` and rebinding `make_engine` in three core modules at runtime; the thin adapter preserves that contract until LedgerLens migrates to read_quality_suite and AuditTrail (#61).

## Consequences

- #57, #58, #60, #61, #65, and #111 remain open with per-criterion progress notes unless every acceptance criterion (or an explicit user-approved rule transfer) is satisfied.
- PR1's deterministic `allowed_tables` JSON serialization is a deliberate identity change: Policy Snapshot fingerprints that include `allowed_tables` change once, here, and are documented by this ADR instead of drifting per `PYTHONHASHSEED`.
- PR2's seams become the required shape for deferred #58/#60/#61: those items must build on `WarehouseBinding` and the caller-supplied engine/sink seam, not on new DSN reads.
- PR4's `AuthorizationGate` stays connection-free and pure, so admission, apply, and dry-run authorization share one ordered check table without hiding the in-transaction rechecks that `#57` and `#31` still require.
- Deferred C3 (GovernanceCatalog, #110, parked `db7b91d`) and deferred C4 (#55, #56, #59, #109) keep their tickets open; this sprint does not close, merge, or re-scope them.
