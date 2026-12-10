# Release evidence checklist

Pinned candidate: `b740832`, verified on 5 December 2026. Superseded record: the evidence below was not rerun for any later commit.

Pin the candidate commit before collecting evidence for the deterministic adoption release. Record the commands, outcomes, and links to the run, jobs, and coverage JSON from that commit. Any skipped or failed required infrastructure check leaves the candidate incomplete. [Release gate #12](https://github.com/youzaina001/airflow-dq-agent/issues/12)

## Candidate verified on 5 December 2026

All eight CI jobs passed on `master` at [`b740832c8adb675191dea4a4e492329d60f605c4`](https://github.com/youzaina001/airflow-dq-agent/commit/b740832c8adb675191dea4a4e492329d60f605c4). The unit, eval, and PostgreSQL integration suites had zero skips. CI used Python 3.12 and Airflow 3.4.0 for the Compose jobs. [CI run 47576688004](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004)

### Required jobs

Commands ran from the candidate checkout. The Python jobs installed the development dependencies with `pip install -e ".[dev]"`.

| Check | Command | Verified result |
| --- | --- | --- |
| Lint and strict typecheck | `ruff check src tests dags examples evals scripts`<br>`ruff format --check src tests dags examples evals scripts`<br>`mypy src/airflow_dq_agent` | Ruff passed, 125 files already formatted, 51 source files passed strict mypy. [Job](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/job/145851498548) |
| Unit | `LLM_MODE=stub pytest tests/unit -q --tb=short` | 785 passed. [Job](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/job/145851498531) |
| Eval | `LLM_MODE=stub APPLY_MODE=off pytest tests/evals -q --tb=short`<br>`LLM_MODE=stub APPLY_MODE=off python -m airflow_dq_agent.cli demo --no-db` | Four tests and the stub demo passed. [Job](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/job/145851498507) |
| PostgreSQL integration | `LLM_MODE=stub APPLY_MODE=off pytest tests/integration -q --tb=short` | 53 passed against the PostgreSQL fixture. [Job](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/job/145851498341) |
| Compose smoke | `make compose-smoke` | The actual `dq_daily` DAG completed in stub shadow mode with persisted PostgreSQL lineage and zero quarantine rows. [Job](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/job/145851498606) |
| Configured Shadow Review | `make compose-shadow` | The configured CLI and actual `dq_shadow` DAG used restricted read and audit logins on `billing.invoice`. PostgreSQL held two complete Audit Lineage chains, with no Human Decision, Apply Admission, or remediation writes. [Job](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/job/145851498493) · [Adoption journey #69](https://github.com/youzaina001/airflow-dq-agent/issues/69) |
| Airflow Human Decision and recovery | `DQ_HITL_TIMEOUT_SECONDS=90 make compose-hitl` | Reject and timeout recorded distinct outcomes and zero quarantine copies. Approval followed by an apply-task crash after commit recovered the original result on retry, with one quarantine copy of the authorized rows and source rows unchanged. [Job](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/job/145851498460) |
| Scoped branch coverage | Commands below | 789 passed. **573/658 branches (87.08%)**, above the **75%** floor. [Job](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/job/145851498590) · [Coverage JSON archive](https://github.com/youzaina001/airflow-dq-agent/actions/runs/47576688004/artifacts/15956189407) |

### Branch coverage

```bash
LLM_MODE=stub APPLY_MODE=off pytest tests/unit tests/evals -q --tb=short \
  --cov=airflow_dq_agent --cov-branch --cov-report=json:coverage.json --cov-report=
python scripts/check_branch_coverage.py coverage.json
```

The check sums `covered_branches` and `num_branches` across 33 Python files at this candidate. It includes every Python file under `src/airflow_dq_agent/{planning,apply,contracts,quality,traces,evals}/` and the package files `action_definitions.py`, `check_policy.py`, `hitl.py`, `airflow_hitl.py`, `agent/sanitize.py`, and `warehouse/db.py`. The latter keeps the moved warehouse binding in scope. New files under the scoped directories count. The floor uses the branch ratio independently of statement coverage. [Scope and enforcement](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/scripts/check_branch_coverage.py)

The downloaded `coverage.json` reproduced 573/658 with branch collection enabled. Replaying the checker with a missing or malformed report, missing source or branch counts, a zero denominator, and coverage below the floor returned exit 1 in every case. The CI unit suite also enforces those cases. [Coverage gate tests](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/unit/test_branch_coverage.py)

### Safety criteria

- **Admission expiry and rollback.** A real PostgreSQL lock wait exceeded the remaining Apply Admission lifetime. Execution refused with source and quarantine rows intact and without consuming the admission or recording success. The unit test forces expiry after target resolution and observes rollback. A committed result recovered after expiry with its original identity and counts and no additional write. [Issue #31](https://github.com/youzaina001/airflow-dq-agent/issues/31) · [PostgreSQL expiry and recovery](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/integration/test_apply_admission_expiry.py) · [Expiry after resolution](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/unit/test_apply.py#L971)
- **Exact targets, permissions, and privacy.** The PostgreSQL quarantine test verifies only authorized keys are copied. The reader cannot write, and the apply login cannot modify source rows. Changed targets fail the apply recheck. The XCom projection strips row samples and excludes unapproved fields. [Restricted quarantine](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/integration/test_restricted_airflow_quarantine.py) · [Reader permissions](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/integration/test_read_credentials.py) · [Target drift](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/integration/test_scale_hardening.py#L100) · [XCom projection](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/unit/test_xcom_sanitization.py)
- **Directed DAG edges.** Both DAGs assert exact directed edge sets for all six model and apply mode combinations, including Human Decision, Apply Admission, and apply ordering. [Issue #108](https://github.com/youzaina001/airflow-dq-agent/issues/108) · [Daily DAG](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/integration/test_dag_topology.py#L320) · [Invoice DAG](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/unit/test_external_invoice_example.py#L400)
- **Settings isolation.** Test defaults ignore a planted dotenv file and inherited process settings. The production precedence regression verifies loading dotenv and overriding it with process values. [Issue #110](https://github.com/youzaina001/airflow-dq-agent/issues/110) · [Settings tests](https://github.com/youzaina001/airflow-dq-agent/blob/b740832c8adb675191dea4a4e492329d60f605c4/tests/unit/test_settings.py)

### Release claims

`LLM_MODE=stub` and `APPLY_MODE=off` remain the defaults. Shadow Review persists minimized Audit Lineage and stops before Human Decision and Apply Admission. Governed `quarantine_nulls` copies authorized rows into quarantine and leaves the source intact. The separate `null_fill` source repair policy was pending #10 at that pinned candidate; it has since shipped behind the opt-in gate. Live proposal smoke is optional and outside this deterministic gate, which runs without model credentials or live model calls. [Null-fill #10](https://github.com/youzaina001/airflow-dq-agent/issues/10) · [Live proposals #6](https://github.com/youzaina001/airflow-dq-agent/issues/6)

## Hosted site receipt

Hosted walkthrough verified live 2026-12-10: https://airflow-dq-agent.pages.dev/walkthrough returned HTTP 200, and its page title matches the title in `site/walkthrough.html` on master at `f6efc68`.
