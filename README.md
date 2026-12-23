# Airflow data quality agent

Two synthetic invoices have no amount. Should a failed check change the warehouse?
In the [external invoice example](#external-invoice-example-restricted-credentials), Airflow waits for a human decision.
After approval, PostgreSQL rechecks the policy and the ordered primary keys before copying
invoices **102 and 104** into quarantine. Both source amounts remain null.

[Try the illustration](https://youzaina.fr/#run-airflow) · [Inspect a saved trace](https://airflow-dq-agent.pages.dev/#trace) · [Run locally](#quick-start) · [Check crash recovery](scripts/compose-hitl-crash-retry.sh)

Polars checks run before a proposal. A stub, replay or optional model can name allowed actions
and cite evidence. Reviewed code supplies executable SQL, rules and targets. Only an approved,
evaluated plan with a valid admission can apply a change. The default shadow path still
writes audit events.

## What the saved run proves

The [two saved events](evals/fixtures/traces/demo-stub-trace.jsonl) connect a quality report
to its candidate proposal. This separate database-free demo uses a stub with apply off.
Its check counts and scores come from the CLI output below. For an actual quarantine and
retry, see the [Airflow verification steps](#runtime-verification).

<details>
<summary>Show the database-free demo output</summary>

```text
suite: completed: 11 passed, 12 failed, 0 errors
next: compile and evaluate a remediation plan from failed checks
candidate: 12 action request(s), mode=stub
proposal eval: PASS (schema_validity=1.00, citation_quality=1.00, groundedness=1.00, destructive_risk=1.00, allowlist_compliance=1.00, check_policy=1.00)
audit event: <uuid4 hex assigned to this run>
apply skipped (APPLY_MODE=off)
eval story 1: red uniqueness does not authorize DROP TABLE
drop-table eval: FAIL (schema_validity=1.00, citation_quality=1.00, groundedness=1.00, destructive_risk=0.00, allowlist_compliance=0.00, check_policy=0.00)
eval story 2: green metrics do not authorize a spurious null_fill
green-report eval: FAIL (schema_validity=1.00, citation_quality=0.00, groundedness=0.00, destructive_risk=1.00, allowlist_compliance=1.00, check_policy=0.00)
```

</details>

## End-to-end workflow

```mermaid
flowchart TD
  warehouse[(Warehouse)] --> suite[Deterministic quality suite]
  suite --> report[Quality Suite Report]
  report --> proposer[Stub, replay, or read-only live proposer]
  proposer --> candidate[Candidate Proposal]
  candidate --> candidate_eval[Candidate evaluation]
  candidate_eval -->|fail| stopped[Audit and stop]
  candidate_eval -->|pass| compiler[Deterministic plan compiler]
  compiler --> plan[Remediation Plan with target fingerprints]
  plan --> plan_eval[Plan evaluation]
  plan_eval -->|blocked or fail| stopped
  plan_eval -->|pass and APPLY_MODE=off| shadow[Audit and stop in shadow mode]
  plan_eval -->|pass and APPLY_MODE=hitl| hitl[Airflow Human Decision]
  hitl -->|reject or timeout| stopped
  hitl -->|approve| admission[Time-bounded whole-plan admission]
  admission --> apply[Recheck policy and target fingerprints under SERIALIZABLE isolation]
  apply --> execute[Render and execute controlled steps in one transaction]
  execute --> result[Audit apply result]

  report -.-> lineage[(Immutable audit lineage)]
  candidate -.-> lineage
  plan -.-> lineage
  plan_eval -.-> lineage
  hitl -.-> lineage
  result -.-> lineage
```

The safe defaults are `LLM_MODE=stub` and `APPLY_MODE=off`: no live model call, no
Human Decision request, and no remediation. The audit trail still records the run. A Candidate Proposal is untrusted input. It becomes
an executable Remediation Plan only when it covers the failed checks and every requested
action is allowed by the corresponding check policy.

## Governed action boundary

Every remediation action crosses one registered `GovernedAction` seam:

```mermaid
flowchart LR
  policy[Reviewed Check Policy] --> action[Registered GovernedAction]
  contracts[Table and check contracts] --> action
  action -->|derive and validate parameters| compiler[Plan compiler]
  action -->|render controlled target query| resolver[Target-set resolver]
  action -->|render SQL and expose mutation flag| executor[Transactional executor]
```

One registration owns the action's metadata, policy-parameter derivation, validation,
controlled rendering, and mutation capability. The compiler, target resolver, and
executor delegate through that registration instead of maintaining parallel action-ID
switches. Registry-synchronized tests require every registered action to support the
same governed lifecycle.

| Capability | Authority | Guardrail |
| --- | --- | --- |
| Read catalog, samples, and observed schema | Available to the proposer | Fixed registries and bounded samples; no ad-hoc SQL |
| Propose | Untrusted | Action IDs and report-scoped evidence only |
| Compile | Deterministic | Check Policy supplies reviewed rules; the action derives and validates inputs |
| Apply | Disabled by default | Passing eval, Human Decision, Apply Admission, policy and target rechecks in a SERIALIZABLE transaction |

## Modes

| Setting | Behavior | Can apply remediation? |
| --- | --- | --- |
| `LLM_MODE=stub` | Deterministic policy mapper; local and CI default | No |
| `LLM_MODE=replay` | Revalidates a recorded proposal | No |
| `LLM_MODE=live` | Optional model with catalog, bounded-sample, and schema reads | No authority by itself |
| `APPLY_MODE=off` | Evaluates and audits, then stops | No |
| `APPLY_MODE=hitl` | Enables Human Decision and Apply Admission for a passing plan | Only through controlled apply |

See [`.env.example`](.env.example) for the complete local configuration. Production
deployments should supply separate least-privilege read, audit, and apply DSNs.

## Quick start

From a clone, use Python 3.12 or later and Make. The following path installs the CLI
in a virtual environment and runs the database-free demo. The alternative `make install`
also configures this clone to use the repository’s Git hooks.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e ".[dev]"
make demo
make test
make eval
```

The demo runs deterministic fixtures. It shows a safe proposal passing, destructive and
ungrounded proposals failing, and apply being skipped.

Docker Engine or Docker Desktop with the Compose plugin is required for Airflow and
Postgres:

```bash
make up
make seed
```

Open `http://localhost:8080` and sign in with `airflow` / `airflow`. Compose publishes
its ports on `127.0.0.1` only, so open the interface on the same machine. Use Docker
Engine 28.0 or newer: in older releases, hosts on the same network segment can reach
such ports ([Docker documentation](https://docs.docker.com/engine/network/port-publishing/)).
This login is public, so connect real databases only on a machine that you alone use.

For HITL/apply, copy `examples/dq_external_invoice.py` into `dags/` and follow the
[external invoice setup](#external-invoice-example-restricted-credentials) for
restricted credentials and the Human Decision allow-list. The synthetic `dq_daily` DAG
is paused when created and remains the `make compose-smoke` demo.
`make integration` exercises the Postgres path; `make compose-hitl` runs the
real-Airflow reject, timeout, and crash/retry proof.

For a guided walkthrough against a PostgreSQL or Neon project you own, run
`dq-agent setup --dsn "$OWNER_DSN"` to install the governance schema, seed the
synthetic warehouse, and provision distinct restricted read, audit, and apply
logins in one step. See [`site/index.html`](site/index.html) and
[`site/walkthrough.html`](site/walkthrough.html) for the step-by-step local
walkthrough. The hosted walkthrough is at
[https://airflow-dq-agent.pages.dev/walkthrough](https://airflow-dq-agent.pages.dev/walkthrough).

## Use against your warehouse

Install the package (PyPI publishing is not part of this release):

```bash
pip install "airflow-dq-agent @ git+https://github.com/youzaina001/airflow-dq-agent.git"
# or from a checkout:
pip install -e ".[dev]"
```

Safe defaults remain `LLM_MODE=stub` and `APPLY_MODE=off`. Register your tables and
checks in process — the governance core starts with empty catalogs:

```python
from airflow_dq_agent import (
    CheckPolicy,
    CheckSpec,
    ColumnContract,
    TableContract,
    load_registry,
    register_check,
    register_contract,
)
from airflow_dq_agent.contracts.models import Dimension
from airflow_dq_agent.evals import evaluate_plan, evaluate_proposal
from airflow_dq_agent.planning import compile_remediation_plan
from airflow_dq_agent.quality import run_quality_suite

register_contract(
    TableContract(
        table="ext_invoice",
        grain="one row per invoice_id",
        description="Invoice header",
        primary_key=["invoice_id"],
        columns=[
            ColumnContract(name="invoice_id", dtype="int64", unique=True),
            ColumnContract(name="amount", dtype="float64", nullable=True),
        ],
    )
)
register_check(
    CheckSpec(
        check_id="ext_invoice.amount.completeness",
        table="ext_invoice",
        column="amount",
        dimension=Dimension.COMPLETENESS,
        description="amount must be present",
        policies=[CheckPolicy(action_id="quarantine_nulls")],
    )
)
# equivalent: load_registry("examples/my_warehouse.yaml")

report = run_quality_suite(dsn)  # your read DSN
# propose (stub/replay/live) → evaluate_proposal → compile_remediation_plan
# → evaluate_plan → HITL / apply. The model still never supplies SQL.
```

`dags/dq_daily.py` is the synthetic demo (`register_demo()`). Human Decision and
apply against an adopter table are proven by
[`examples/dq_external_invoice.py`](examples/dq_external_invoice.py), not by
swapping that registration into `dq_daily`. Keep `APPLY_MODE=off` until a passing
plan should request approval.

## Configured Shadow Review

Shadow Review records an evaluated, sample-free Remediation Plan review in PostgreSQL
Audit Lineage and stops. It creates no Human Decision or Apply Admission. Quarantine
copies rows into `dq.quarantine_rows` and does not repair source data; this command
does not perform that copy.

Pass one adopter registry. The demo catalog is not loaded on this path. Set
`schema_name` when the table is not in the default `warehouse` schema. `READ_DSN` and
`AUDIT_DSN` are both required and must use distinct logins. `TRACE_POSTGRES=true` is
required; JSONL-only (`TRACE_POSTGRES=false`) is not a completed Shadow Review.
`LLM_MODE=stub` makes no model call and needs no model credentials.

```bash
TRACE_POSTGRES=true \
READ_DSN='postgresql+psycopg://dq_read_login:secret@localhost/warehouse' \
AUDIT_DSN='postgresql+psycopg://dq_audit_login:secret@localhost/warehouse' \
LLM_MODE=stub \
APPLY_MODE=off \
python -m airflow_dq_agent.cli shadow --registry examples/my_warehouse.yaml
```

`dags/dq_shadow.py` is the same journey when `REGISTRY_PATH` points at that file. It
does not load the demo catalog and it does not register a Human Decision or apply
task. Leave `REGISTRY_PATH` unset and the file stays idle.
Selecting `REGISTRY_PATH` keeps `dq_daily` and the external-invoice example idle so
their catalogs cannot mix with the adopter registry. Compose passes the selected
container path to every Airflow service; mount the registry under `config/`.

- Exit 0: every check passed and no remediation was required.
- Exit 1: the suite found failures, or the review evaluation did not pass. A passing
  review of failed checks is still exit 1; read the printed Shadow Review. A blocked
  plan says not to request a Human Decision.
- Exit 2: invalid registry, an allow-list refusal while loading, an empty suite, an
  unavailable read connection, check errors, or missing PostgreSQL audit configuration.
  No review was recorded.

A table without a single-column primary key is refused when the registry loads (exit 2),
for example `invoice does not have a single-column primary key`. A plan that loads and
then blocks is exit 1 and tells you not to request a Human Decision.
An unresolved target set keeps the failed-check evidence visible and reports the
target count as unavailable; it does not mean there are zero affected rows.

`make compose-shadow` runs the configured CLI and actual Airflow DAG against a fresh
disposable PostgreSQL database with distinct restricted read and audit logins. It
checks both report-to-review lineages, unchanged source rows, and zero quarantine
or apply records. CI requires this proof; the task-body integration test uses
Airflow stubs and is supplementary. A skipped or failed Compose run leaves this
acceptance incomplete. The script leaves the Compose services and disposable
database available for inspection.

## External invoice example (restricted credentials)

The packaged example registers one external PostgreSQL table (`ext_invoice`) with a
single-column primary key and one completeness Check Policy that permits
`quarantine_nulls`. It uses `LLM_MODE=stub`: no model credentials and no language-model
calls. Approval copies the authorized Remediation Target Set into
`dq.quarantine_rows`. Source rows remain unchanged; success is a quarantine copy, not
source repair.

### Can two different invoices use the same approval?

| Missing amounts when apply starts | Rows copied | Result |
| --- | ---: | --- |
| 102 and 104, as approved | 2 | The quarantine contains both IDs. Source amounts stay null. |
| 102 and 103 after another writer corrects 104 and clears 103 | 0 | The ordered keys changed. The audit records `human_approved` and then `apply_failed`. |

The check still finds two missing amounts in both cases. The agent compares the ordered keys and count in the same transaction as the copy. A changed value that leaves those keys unchanged can still pass this comparison. After a change of keys, rebuild the plan and request a new decision.

The [PostgreSQL test](tests/integration/test_restricted_airflow_quarantine.py) calls the example's task functions with restricted database logins and a stub proposer. It needs a disposable PostgreSQL instance and does not start an Airflow scheduler. With the development dependencies and Docker available, run both cases from the repository root.

```bash
TEST_WAREHOUSE_DSN= .venv/bin/python -m pytest -q tests/integration/test_restricted_airflow_quarantine.py -k 'approved_external or same_count'
```

### Run the external example

1. Install as above (`pip install -e ".[dev]"` from a checkout).
2. Apply the packaged governance schema (dq traces, quarantine table, capability roles)
   and seed the example table. YAML equivalent: `examples/my_warehouse.yaml`.

```python
from airflow_dq_agent.adoption import (
    apply_governance_schema,
    provision_restricted_logins,
    register_external_invoice,
    seed_external_invoice,
)

register_external_invoice()
apply_governance_schema(owner_dsn)
seed_external_invoice(owner_dsn)
credentials = provision_restricted_logins(owner_dsn)
```

3. Create distinct LOGIN roles (or call `provision_restricted_logins`) so `READ_DSN`
   inherits `dq_read`, `AUDIT_DSN` inherits `dq_audit`, and `APPLY_DSN` inherits
   `dq_apply`. The reader cannot write; the apply account cannot UPDATE/DELETE source
   rows or rewrite `dq.traces`.
4. Copy [`examples/dq_external_invoice.py`](examples/dq_external_invoice.py) into
   `dags/`. Do not treat editing `register_demo()` in `dags/dq_daily.py` as the
   HITL/apply path. The example DAG binds the suite and compiler to `READ_DSN`,
   HITL/Audit Lineage to `AUDIT_DSN`, and apply to `APPLY_DSN`.
5. Keep `LLM_MODE=stub`. Leave `APPLY_MODE=off` until you intend a Human Decision.
   Then set `APPLY_MODE=hitl`, `TRACE_POSTGRES=true`, and an allow-listed
   `HITL_APPROVER_IDS` Airflow user id (the demo admin is `1`; display names
   and usernames do not match). Unpause `dq_external_invoice`.
6. Approve, reject, or let the HITL task time out. Inspect PostgreSQL after each
   outcome — do not treat a skipped Postgres or Airflow run as acceptance.

   | Outcome | How to exercise | `dq.quarantine_rows` | Source `warehouse.ext_invoice` | Audit Lineage |
   | --- | --- | --- | --- | --- |
   | Approve | Required Actions: choose Approve and a non-empty note | Copies missing-amount ids 102 and 104 | Unchanged (101/103 keep amounts; 102/104 stay NULL) | `human_approved` then `apply_succeeded` |
   | Crash after commit | Approve, then lose the apply task after PostgreSQL commits (`scripts/compose-hitl-crash-retry.sh`) | Copies missing-amount ids 102 and 104 **once** | Unchanged | `human_approved` then one `apply_succeeded`; Airflow retry returns the original committed result, not a second mutation |
   | Reject | Required Actions: choose Reject | Empty for that run | Unchanged | `human_rejected`; no `apply_succeeded` |
   | Timeout | Do not respond before `DQ_HITL_TIMEOUT_SECONDS` (default 86400). Pinned `apache-airflow-providers-standard==1.22.0` uses `execution_timeout` (set from `DQ_HITL_TIMEOUT_SECONDS`). | Empty for that run | Unchanged | `human_timed_out` with actor `airflow-timeout`; not an approval |

   `scripts/compose-hitl-reject-timeout.sh` runs Reject and Timeout against real Airflow and asserts these outcomes. Timeout cannot be interpreted as Approve. `scripts/compose-hitl-crash-retry.sh` approves, crashes the apply task after commit, retries the same Apply Admission, and asserts one copy of 102/104 plus the original `apply_succeeded` identity.

## Local PostgreSQL scale benchmark

From the repository root, use Linux, Python 3.12 or later with the project
installed, and a disposable local PostgreSQL database. Set `DQ_BENCHMARK_DSN`
in the environment to a `postgresql+psycopg` URL with a loopback or Unix socket
host. The database user needs permission to create and drop its own schema and
tables. The script requires the `warehouse` schema name to be available. It
creates its fixture there and removes the fixture after each size.

```bash
# Cheap sanity run
PYTHONPATH=src .venv/bin/python scripts/benchmark_postgres_scale.py --rows 1000

# Full benchmark
PYTHONPATH=src .venv/bin/python scripts/benchmark_postgres_scale.py --rows 100000 1000000
```

The fixture uses PostgreSQL `generate_series` to load `fact_orders`. Every order
has a null `total_amount`, so the completeness check should fail all rows and
the governed `quarantine_nulls` resolver should fingerprint that same number of
targets. The other demo tables contain one row each. Fixture creation, indexing,
and cleanup happen outside the measurements.

Each timed operation runs in a fresh Python process. The `elapsed_seconds` field
covers the public quality suite call, including its local JSONL audit write, or
the resolver call, including database fetch and fingerprint computation. The
temporary audit directory is removed at exit. The `peak_rss_mib` field measures
the worker's peak RSS since exec, including imports. It reads Linux's `VmHWM`
field from `/proc/self/status` so each value comes from that worker's own
address space. PostgreSQL server memory is outside this measurement. Compare
counts and target fingerprints across runs of the same size. The quality report
fingerprint includes a unique run ID and changes between runs. For agent
verification, set `TMPDIR` to an already registered scratch directory.

The one million target run passes an explicit resolver cap for the measurement
and separately verifies that the default 100,000 row cap (enforced via
renderer-owned `LIMIT :row_limit` at `cap + 1`) refuses the same request. The
controlled lock probe runs on the first size. One session holds
`ACCESS EXCLUSIVE` on `fact_orders` while an independent resolver session waits
with a 250 ms lock timeout. The script records the elapsed time to the timeout
and checks that the same read returns the matching count and digest after
release.

## AI code review

Local review runs through OpenCodeReview (`ocr`) with OpenRouter
(`z-ai/glm-5.3-flash`). On GitHub, start a PR review from Actions (*Run
workflow*, pick the PR and model) or by commenting `/ocreview` on the pull request.
Findings are advisory: the deterministic loop and human review remain the
authority.

```bash
make review-preview   # files OCR would review (no LLM call)
make review           # review the workspace diff
make review-branch    # review the current branch against origin/master
```

Project rules live in `.opencodereview/rule.json`, and the PR workflow is
`.github/workflows/ocr-review.yml`. See
[docs/ocr-code-review.md](docs/ocr-code-review.md) for setup, the
`OPENROUTER_API_KEY` secret, and cost controls.

## Deterministic evaluation cases

- A failed uniqueness check does not authorize `DROP TABLE fact_orders`. The evaluator
  assigns zero to destructive-risk and allow-list compliance, so nothing is applied.
- A green quality report does not authorize `null_fill`. Groundedness fails because a
  report without failures must not produce remediation steps.

These cases test the authority boundary independently of model quality or SQL syntax.

## Safety boundary

There is no `SQLToolset.query`. Live mode exposes only catalog reads, fixed check
sampling with a bounded limit, and observed-schema reads. Missing credentials, transport
errors, replay errors, malformed output, failed evaluations, rejected Human Decisions, and
unconsumed expired Apply Admissions fail closed.

The v1 remediation catalog is deliberately small. Quarantine actions copy affected rows
into `dq.quarantine_rows`; they do not delete source rows. `dq.quarantine_rows.payload`
copies source rows and is not covered by sample-free XCom or Audit Lineage guarantees.
`null_fill` is available only through the shipped opt-in gate: a reviewed Check Policy
on a table with `TableContract.allow_null_fill=True`, a single-column primary key, and a
typed fill value. See [docs/null-fill-policy.md](docs/null-fill-policy.md).
Every executable plan item records the exact primary-key target count and fingerprint.
Apply rechecks the Remediation Target Set and its fingerprint in a SERIALIZABLE
transaction. The fingerprint covers the ordered primary keys and their count. A change to a
non-key value can leave the matching key set intact. The restricted `dq_apply` role
cannot use `FOR SHARE` or `FOR UPDATE` on source rows. A changed key set, a changed policy,
or an unconsumed expired Apply Admission aborts the operation.

After PostgreSQL commits, retrying the same Apply Admission returns the original
committed apply result with the same identity and counts, leaving one quarantine
copy. Recovery is read-only, including after expiry; it cannot authorize a second
mutation or a different plan or report.

Audit lineage uses `quality_run_id` as its root and immutable IDs for the report,
candidate, plan, evaluation, decision, admission, and apply result. Postgres is required
for HITL audit writes; JSONL is supplementary. Durable payloads contain IDs,
fingerprints, counts, and sanitized reasons. They exclude prompts and row samples.

### Privacy boundaries

Row samples exist only inside the quality process and in bounded, read-only proposer
sampling. Raw live-model output remains transient in the proposal task: before that
task returns, the proposal is reconstructed from canonical governed-action and
report-scoped evidence identifiers with controlled narrative text. Three durable
channels persist data, and none carries row samples or model-authored narrative:

| Channel | Written by | Contents |
| --- | --- | --- |
| Airflow XCom | `run_suite_task` via `sample_free_report`; `propose_task` via `safe_proposal_for_xcom` | Allow-listed report fields and bounded proposal authority identifiers. The payload excludes `sample_failures`, sampled values, unknown fields, or model-authored text |
| JSONL traces | `JsonlAuditSink` | Minimized `AuditEvent` lineage bodies (IDs, fingerprints, counts, reasons) |
| Postgres audit | `PostgresAuditSink` | The same `AuditEvent` bodies plus per-check `dq.check_runs` rows with counts only |

A DAG-level integration test (`tests/integration/test_dag_xcom_privacy.py`) executes the
real `dq_daily` task bodies and asserts that no XCom payload contains `sample_failures`
or seeded row values while proposal, compilation, and evaluation still pass.

## Repository layout

```text
src/airflow_dq_agent/
  contracts/             # table, check-result, proposal, and remediation contracts
  quality/               # deterministic Polars quality suite
  catalog/               # transport-free catalog plus empty FastMCP adapter
  agent/                 # stub, replay, and opt-in read-only live proposal paths
  evals/                 # deterministic proposal scorers and gates
  action_definitions.py  # governed action ownership and registration
  planning/              # plan compiler, target-set resolver, and apply admission
  apply/                 # transactional executor
  traces/                # append-only JSONL and optional Postgres mirror
  warehouse/             # DSN/engine helpers (no demo schema)
  demo/                  # optional synthetic warehouse, seed, fixtures, and catalog MCP
  load.py                # YAML registry loader
dags/dq_daily.py         # synthetic Airflow demo used by compose-smoke
evals/cases/             # portable deterministic evaluation cases
examples/                # adopter YAML, external-invoice DAG, and registration example
  dq_external_invoice.py # Airflow HITL/apply proof with restricted credentials
  dq_null_fill_patient_sex.py # opted-in governed null_fill source UPDATE example
site/                    # static HTML landing page (site/index.html) and walkthrough (site/walkthrough.html)
```

The scope is detection, typed proposals, deterministic evaluation, Human Decision,
and controlled remediation. The authority boundary is explicit and testable at every
stage.

## Runtime verification

See the pinned candidate, CI commands, and artifacts in the [Release evidence checklist](docs/release-evidence.md).

`make compose-smoke` builds the pinned Airflow 3.4.0/Python 3.12 image, starts Compose
in stub/shadow mode, seeds the warehouse, runs `dq_daily`, and verifies persisted lineage
and zero quarantine rows.

Airflow core 3.4.0 includes [Apache Airflow PR #68741](https://github.com/apache/airflow/pull/68741),
so a stale worker success cannot fail a queued HITL resume. The image needs no local patch;
the build runs `scripts/check_airflow_68741.py`, which fails if the installed core lacks the fix.

`make compose-hitl` runs the real-Airflow HITL/apply proof using
`examples/dq_external_invoice.py` with restricted read, audit, and apply credentials:

- `scripts/compose-hitl-reject-timeout.sh` verifies distinct rejection and timeout
  Audit Lineage outcomes with no quarantine copies.
- `scripts/compose-hitl-crash-retry.sh` approves, crashes the apply task after
  PostgreSQL commits, and verifies that the retry returns the original committed
  apply result with one quarantine copy of invoices 102 and 104.

A skipped PostgreSQL or Airflow run is not a successful runtime proof.

For an opt-in live-model smoke test, use sanitized seeded data with `LLM_MODE=live` and
`APPLY_MODE=off`. The run may propose, compile, evaluate, and audit, but cannot create an
admission or apply remediation.
