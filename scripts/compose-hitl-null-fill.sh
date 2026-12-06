#!/usr/bin/env bash
# Actual Airflow 3.4.0 + PostgreSQL proof for issues #10 and #111:
# opted-in governed null_fill (dim_patient.sex), least-privilege column UPDATE,
# honest HITL review wording, Reject, Timeout, and Approve + post-commit SIGKILL retry.
set -Eeuo pipefail
trap 'printf "null_fill HITL proof failed at line %s\n" "$LINENO" >&2' ERR

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# The proof truncates seeded tables, quarantine rows, and the Apply Log, then removes
# volumes on exit. It therefore runs only in a fresh project it names and owns, never in
# the checkout's standard project or one named by COMPOSE_PROJECT_NAME.
PROJECT="${DQ_NULL_FILL_PROOF_PROJECT:-dq-null-fill-proof-$(date -u +%H%M%S)-$$}"
if [[ ! "$PROJECT" =~ ^dq-null-fill-proof-[a-z0-9][a-z0-9-]*$ ]]; then
  echo "refusing Compose project '$PROJECT': the null_fill proof owns only dq-null-fill-proof-* projects" >&2
  exit 2
fi
OWNED="label=com.docker.compose.project=$PROJECT"
if ! existing_containers="$(docker ps -aq --filter "$OWNED")" \
  || ! existing_volumes="$(docker volume ls -q --filter "$OWNED")" \
  || ! existing_networks="$(docker network ls -q --filter "$OWNED")"; then
  echo "refusing Compose project '$PROJECT': cannot list its containers, volumes or networks" >&2
  exit 2
fi
if [[ -n "$existing_containers" || -n "$existing_volumes" || -n "$existing_networks" ]]; then
  echo "refusing Compose project '$PROJECT': it already has containers, volumes or networks" >&2
  exit 2
fi
# Pin the stack to this checkout's Compose file and run its containers as the caller, as
# make does, so airflow-init never chowns checkout folders to the image's default user.
unset COMPOSE_PROJECT_NAME COMPOSE_FILE AIRFLOW_PROJ_DIR
export AIRFLOW_UID="${AIRFLOW_UID:-$(id -u)}"
CREATED=0
compose() {
  docker compose --project-name "$PROJECT" --env-file /dev/null \
    --file "$ROOT/docker-compose.yaml" "$@"
}
echo "Compose proof project $PROJECT"

unset REGISTRY_PATH
export LLM_MODE=stub
export APPLY_MODE=hitl
export TRACE_POSTGRES=true
export HITL_APPROVER_IDS=1
export DQ_HITL_TIMEOUT_SECONDS="${DQ_HITL_TIMEOUT_SECONDS:-90}"
export AIRFLOW_PYTHONPATH="/opt/airflow/src:/opt/airflow/scripts/compose-hitl-crash"
export DQ_COMPOSE_CRASH_MARKER="/opt/airflow/traces/.null-fill-crash-once"

DAG_FILE="dags/dq_null_fill_patient_sex.py"
DAILY_DAG="dags/dq_daily.py"
DAILY_BAK=""
DAG_BAK=""
EXISTED=0
API="http://localhost:8080"
HITL_TASK="approve_remediation_plan"
ADMIT_TASK="admit_apply_task"
APPLY_TASK="apply_after_admission_task"
DAG_ID="dq_null_fill_patient_sex"
MARKER_HOST="traces/.null-fill-crash-once"

cleanup() {
  local rc=$?
  if [[ "$CREATED" == 1 ]]; then
    if [[ "${DQ_NULL_FILL_PROOF_KEEP:-0}" == 1 ]]; then
      compose stop >/dev/null 2>&1 || true
      echo "kept Compose project $PROJECT (stopped, volumes retained)" >&2
    else
      compose down -v --remove-orphans >/dev/null 2>&1 || true
    fi
  fi
  if [[ -n "$DAILY_BAK" && -f "$DAILY_BAK" ]]; then
    mv -f "$DAILY_BAK" "$DAILY_DAG" || true
  fi
  if [[ -n "$DAG_BAK" && -f "${DAG_BAK}.staged" ]]; then
    DAG_FILE="$DAG_FILE" DAG_BAK="$DAG_BAK" EXISTED="$EXISTED" python3 - <<'PY' || true
import importlib.util
import os
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "compose_hitl_crash_once", "scripts/compose-hitl-crash/crash_once.py"
)
module = importlib.util.module_from_spec(spec)
assert spec.loader is not None
spec.loader.exec_module(module)
module.unstage_adopter_dag(
    Path(os.environ["DAG_FILE"]),
    Path(os.environ["DAG_BAK"]),
    existed=os.environ["EXISTED"] == "1",
)
PY
  fi
  rm -f "$MARKER_HOST"
  exit "$rc"
}
trap cleanup EXIT

mkdir -p dags logs plugins config traces
rm -f "$MARKER_HOST"

DAG_BAK="$(mktemp "$ROOT/dags/.dq_null_fill_patient_sex.py.bak.XXXXXX")"
rm -f "$DAG_BAK"
EXISTED="$(
  DAG_FILE="$DAG_FILE" DAG_BAK="$DAG_BAK" python3 - <<'PY'
import importlib.util
import os
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "compose_hitl_crash_once", "scripts/compose-hitl-crash/crash_once.py"
)
module = importlib.util.module_from_spec(spec)
assert spec.loader is not None
spec.loader.exec_module(module)
existed = module.stage_adopter_dag(
    Path(os.environ["DAG_FILE"]),
    Path("examples/dq_null_fill_patient_sex.py"),
    Path(os.environ["DAG_BAK"]),
)
print("1" if existed else "0")
PY
)"
if [[ -f "$DAILY_DAG" ]]; then
  DAILY_BAK="$(mktemp "$ROOT/dags/.dq_daily.py.bak.XXXXXX")"
  mv "$DAILY_DAG" "$DAILY_BAK"
fi

poll_until() {
  local timeout_seconds="$1" interval="$2" label="$3"
  shift 3
  local deadline=$((SECONDS + timeout_seconds))
  until "$@"; do
    if ((SECONDS >= deadline)); then
      echo "$label was not ready after ${timeout_seconds}s" >&2
      return 1
    fi
    sleep "$interval"
  done
}

CREATED=1
compose up -d --build warehouse
poll_until 120 2 "warehouse" compose exec -T warehouse pg_isready -U dq -d warehouse \
  || { compose logs --no-color --tail=80 warehouse >&2 || true; exit 1; }

compose build airflow-scheduler
provision_out="$(
  compose run -T --rm --no-deps --entrypoint python airflow-scheduler - <<'PY'
from airflow_dq_agent.adoption import (
    apply_governance_schema,
    provision_null_fill_apply_login,
    provision_restricted_logins,
    seed_null_fill_patient_sex,
)

owner = "postgresql+psycopg://dq:dq@warehouse:5432/warehouse"
apply_governance_schema(owner)
seed_null_fill_patient_sex(owner)
creds = provision_restricted_logins(owner)
null_fill_dsn = provision_null_fill_apply_login(owner)
print(f"READ_DSN={creds.read_dsn}")
print(f"AUDIT_DSN={creds.audit_dsn}")
print(f"QUARANTINE_APPLY_DSN={creds.apply_dsn}")
print(f"APPLY_DSN={null_fill_dsn}")
PY
)"
eval "$(printf '%s\n' "$provision_out" | grep -E '^(READ_DSN|AUDIT_DSN|QUARANTINE_APPLY_DSN|APPLY_DSN)=')"
export READ_DSN AUDIT_DSN APPLY_DSN QUARANTINE_APPLY_DSN

# Prove live PostgreSQL privilege matrix before any DAG run starts.
compose run -T --rm --no-deps --entrypoint python \
  -e READ_DSN \
  -e QUARANTINE_APPLY_DSN \
  -e APPLY_DSN \
  airflow-scheduler - <<'PY'
import os
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from airflow_dq_agent.adoption import APPLY_LOGIN, NULL_FILL_APPLY_LOGIN
from airflow_dq_agent.warehouse.db import make_engine

owner = make_engine("postgresql+psycopg://dq:dq@warehouse:5432/warehouse")
read_engine = make_engine(os.environ["READ_DSN"])
quarantine_apply = make_engine(os.environ["QUARANTINE_APPLY_DSN"])
null_fill_apply = make_engine(os.environ["APPLY_DSN"])

def must_fail(engine, sql: str) -> None:
    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
    except DBAPIError:
        return
    raise SystemExit(f"restricted login unexpectedly succeeded: {sql}")

try:
    with owner.connect() as conn:
        flags = conn.execute(
            text("SELECT rolsuper, rolcreatedb, rolcreaterole FROM pg_roles WHERE rolname = :r"),
            {"r": NULL_FILL_APPLY_LOGIN},
        ).one()
        assert flags == (False, False, False), flags
        for role in ("dq_apply", "dq_read", "dq_audit", APPLY_LOGIN):
            assert conn.execute(
                text("SELECT pg_has_role(:login, :other, 'MEMBER')"),
                {"login": NULL_FILL_APPLY_LOGIN, "other": role},
            ).scalar_one() is False
        assert conn.execute(
            text("SELECT has_table_privilege(:l, 'warehouse.dim_patient', 'UPDATE')"),
            {"l": NULL_FILL_APPLY_LOGIN},
        ).scalar_one() is False
        assert conn.execute(
            text("SELECT has_column_privilege(:l, 'warehouse.dim_patient', 'sex', 'UPDATE')"),
            {"l": NULL_FILL_APPLY_LOGIN},
        ).scalar_one() is True
        assert conn.execute(
            text("SELECT has_column_privilege(:l, 'warehouse.dim_patient', 'subject_id', 'UPDATE')"),
            {"l": NULL_FILL_APPLY_LOGIN},
        ).scalar_one() is False
        assert conn.execute(
            text("SELECT has_column_privilege(:l, 'warehouse.dim_patient', 'subject_id', 'SELECT')"),
            {"l": NULL_FILL_APPLY_LOGIN},
        ).scalar_one() is False

    must_fail(quarantine_apply, "UPDATE warehouse.dim_patient SET sex = 'U' WHERE patient_sk = 501")
    must_fail(read_engine, "UPDATE warehouse.dim_patient SET sex = 'U' WHERE patient_sk = 501")
    for sql in (
        "UPDATE warehouse.dim_patient SET subject_id = 'X' WHERE patient_sk = 501",
        "UPDATE warehouse.dim_patient SET birth_year = 2000 WHERE patient_sk = 501",
        "SELECT subject_id FROM warehouse.dim_patient LIMIT 1",
        "INSERT INTO warehouse.dim_patient (patient_sk, subject_id, site_sk, sex, birth_year, enrolled_on) "
        "VALUES (999, 'S', 1, 'U', 2000, DATE '2025-01-01')",
        "DELETE FROM warehouse.dim_patient WHERE patient_sk = 501",
        "UPDATE warehouse.dim_site SET region = 'X' WHERE site_sk = 1",
        "SELECT count(*) FROM warehouse.dim_site",
        "INSERT INTO dq.quarantine_rows (run_id, table_name, pk_json, reason, payload) "
        "VALUES ('x', 'warehouse.dim_patient', '{}', 'no', '{}')",
        "SELECT count(*) FROM dq.traces",
        "UPDATE dq.traces SET body = '{}'::jsonb",
        "INSERT INTO dq.apply_log (run_id, action_id, table_name) VALUES ('x', 'null_fill', 'dim_patient')",
    ):
        must_fail(null_fill_apply, sql)
    print("null_fill live PostgreSQL privilege matrix verified")
finally:
    owner.dispose()
    read_engine.dispose()
    quarantine_apply.dispose()
    null_fill_apply.dispose()
PY

# Recreate Airflow processes with the opted-in DAG, null_fill credentials, and crash hook.
compose up -d --build --force-recreate

dag_registered() {
  compose exec -T airflow-scheduler airflow dags list 2>/dev/null | grep -F "$DAG_ID" >/dev/null
}

dag_ready_timeout_seconds="${DAG_READY_TIMEOUT_SECONDS:-180}"
poll_until "$dag_ready_timeout_seconds" 5 "DAG $DAG_ID" dag_registered \
  || {
    compose ps >&2 || true
    compose logs --no-color --tail=120 airflow-dag-processor airflow-scheduler >&2 || true
    exit 1
  }

api_curl() {
  compose exec -T airflow-apiserver curl -sS "$@"
}

api_curl_code() {
  api_curl -w '\n%{http_code}' "$@"
}

split_body_code() {
  local payload="$1"
  HTTP_CODE="$(printf '%s' "$payload" | tail -n1)"
  HTTP_BODY="$(printf '%s' "$payload" | sed '$d')"
}

api_ready() {
  api_curl -f -o /dev/null "$API/api/v2/version"
}

poll_until 180 3 "Airflow API" api_ready \
  || { compose logs --no-color --tail=80 airflow-apiserver >&2 || true; exit 1; }

token=""
fetch_token() {
  split_body_code "$(
    api_curl_code -X POST "$API/auth/token" \
      -H 'Content-Type: application/json' \
      -d '{"username":"airflow","password":"airflow"}' || true
  )"
  if [[ "$HTTP_CODE" == "201" || "$HTTP_CODE" == "200" ]]; then
    token="$(printf '%s' "$HTTP_BODY" | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')" \
      || return 1
    return 0
  fi
  echo "Waiting for FAB /auth/token (HTTP ${HTTP_CODE:-none})" >&2
  printf '%s\n' "$HTTP_BODY" >&2 || true
  return 1
}

poll_until 180 3 "Airflow JWT for user airflow" fetch_token \
  || { compose logs --no-color --tail=80 airflow-apiserver >&2 || true; exit 1; }
auth_header="Authorization: Bearer $token"

psql_wh() {
  compose exec -T warehouse psql -U dq -d warehouse -Atc "$1"
}

psql_wh "TRUNCATE dq.quarantine_rows RESTART IDENTITY; TRUNCATE dq.apply_log RESTART IDENTITY;" >/dev/null

hitl_details_ready() {
  local run_id="$1"
  split_body_code "$(
    api_curl_code -H "$auth_header" \
      "$API/api/v2/dags/${DAG_ID}/dagRuns/${run_id}/taskInstances/${HITL_TASK}/-1/hitlDetails" || true
  )"
  [[ "$HTTP_CODE" == "200" ]]
}

wait_for_hitl() {
  local run_id="$1"
  poll_until 180 3 "HITL detail for $run_id" hitl_details_ready "$run_id" \
    || {
      printf '%s\n' "${HTTP_BODY:-}" >&2 || true
      compose exec -T airflow-scheduler airflow tasks states-for-dag-run "$DAG_ID" "$run_id" >&2 || true
      exit 1
    }
}

assert_hitl_review_body() {
  HITL_JSON="$HTTP_BODY" python3 - <<'PY'
import json
import os
import re

payload = json.loads(os.environ["HITL_JSON"])
body = payload.get("body") or ""
subject = payload.get("subject") or ""
assert "null_fill" in subject, f"unexpected HITL subject: {subject!r}"
for required in (
    "dim_patient.sex",
    "'U'",
    "count=2",
    "Source UPDATE",
    "reversible=no",
    "Not reversible",
    "no automatic undo",
):
    assert required in body, f"HITL body missing {required!r}:\n{body}"
assert "quarantine" not in body.lower(), f"HITL body unexpectedly mentions quarantine:\n{body}"
cleaned = re.sub(r"\b[0-9a-fA-F]{32,}\b", "", body)
for forbidden in ("SUBJ-0500", "SUBJ-0501", "SUBJ-0502", "SUBJ-0503", "SUBJ-0504", "sample_failures"):
    assert forbidden not in cleaned, f"HITL body leaked {forbidden!r}:\n{body}"
for pk in ("501", "504"):
    assert not re.search(rf"\b{pk}\b", cleaned), f"HITL body leaked PK {pk!r}:\n{body}"
PY
}

xcom_raw() {
  local run_id="$1" task_id="$2"
  api_curl -H "$auth_header" \
    "$API/api/v2/dags/${DAG_ID}/dagRuns/${run_id}/taskInstances/${task_id}/xcomEntries/return_value"
}

xcom_field() {
  local run_id="$1" task_id="$2" field="$3"
  xcom_raw "$run_id" "$task_id" | python3 -c '
import json, sys
field = sys.argv[1]
payload = json.load(sys.stdin)
value = payload.get("value")
if isinstance(value, str):
    try:
        value = json.loads(value)
    except json.JSONDecodeError:
        value = {}
if not isinstance(value, dict):
    raise SystemExit("xcom value is not an object")
print(value.get(field) or "")
' "$field"
}

quality_trace_found() {
  local dag_run_id="$1"
  QID="$(xcom_field "$dag_run_id" run_suite_task run_id)" || return 1
  [[ "$QID" =~ ^[[:alnum:]_-]+$ ]]
}

quality_run_id_for() {
  local dag_run_id="$1"
  QID=""
  poll_until 60 2 "quality report for DAG run $dag_run_id" quality_trace_found "$dag_run_id" || exit 1
  printf '%s' "$QID"
}

assert_seeded_source_unchanged() {
  test "$(psql_wh "SELECT count(*) FROM warehouse.dim_patient")" -eq 5
  test "$(psql_wh "SELECT sex = 'M' FROM warehouse.dim_patient WHERE patient_sk = 500")" = "t"
  test "$(psql_wh "SELECT sex IS NULL FROM warehouse.dim_patient WHERE patient_sk = 501")" = "t"
  test "$(psql_wh "SELECT sex = 'F' FROM warehouse.dim_patient WHERE patient_sk = 502")" = "t"
  test "$(psql_wh "SELECT sex = 'U' FROM warehouse.dim_patient WHERE patient_sk = 503")" = "t"
  test "$(psql_wh "SELECT sex IS NULL FROM warehouse.dim_patient WHERE patient_sk = 504")" = "t"
  test "$(psql_wh "SELECT count(*) FROM warehouse.dim_site")" -eq 2
  test "$(psql_wh "SELECT count(*) FROM dq.quarantine_rows")" -eq 0
}

assert_non_mutating_outcome() {
  local run_id="$1" expected_kind="$2" expected_actor="$3"
  assert_seeded_source_unchanged
  test "$(psql_wh "SELECT count(*) FROM dq.apply_log")" -eq 0
  test "$(
    psql_wh "SELECT count(*) FROM dq.traces WHERE kind = 'apply_succeeded' AND body ->> 'quality_run_id' = '$run_id'"
  )" -eq 0
  test "$(
    psql_wh "SELECT count(*) FROM dq.traces WHERE kind = 'human_approved' AND body ->> 'quality_run_id' = '$run_id'"
  )" -eq 0
  test "$(
    psql_wh "SELECT count(*) FROM dq.traces WHERE kind = '$expected_kind' AND body ->> 'quality_run_id' = '$run_id'"
  )" -ge 1
  test "$(
    psql_wh "SELECT body ->> 'decision_actor' FROM dq.traces WHERE kind = '$expected_kind' AND body ->> 'quality_run_id' = '$run_id' ORDER BY seq DESC LIMIT 1"
  )" = "$expected_actor"
}

dag_run_terminal() {
  local run_id="$1"
  DAG_STATE="$(
    api_curl -H "$auth_header" "$API/api/v2/dags/${DAG_ID}/dagRuns/${run_id}" \
      | python3 -c 'import json,sys; print(json.load(sys.stdin).get("state",""))' || true
  )"
  case "$DAG_STATE" in
    success|skipped) return 0 ;;
    failed)
      echo "DAG run $run_id failed; task states:" >&2
      compose exec -T airflow-scheduler airflow tasks states-for-dag-run "$DAG_ID" "$run_id" >&2 || true
      exit 1
      ;;
    *) return 1 ;;
  esac
}

wait_dag_terminal() {
  local run_id="$1"
  poll_until 180 3 "DAG run $run_id to finish" dag_run_terminal "$run_id"
}

dag_run_success() {
  local run_id="$1"
  DAG_STATE="$(
    api_curl -H "$auth_header" "$API/api/v2/dags/${DAG_ID}/dagRuns/${run_id}" \
      | python3 -c 'import json,sys; print(json.load(sys.stdin).get("state",""))' || true
  )"
  [[ "$DAG_STATE" == "success" ]]
}

wait_dag_success() {
  local run_id="$1"
  poll_until 240 3 "DAG run $run_id success after crash/retry" dag_run_success "$run_id" \
    || {
      echo "DAG run $run_id ended in state ${DAG_STATE:-unknown}; task states:" >&2
      compose exec -T airflow-scheduler airflow tasks states-for-dag-run "$DAG_ID" "$run_id" >&2 || true
      psql_wh "SELECT seq, kind, body ->> 'quality_run_id' FROM dq.traces ORDER BY seq DESC LIMIT 20" >&2 || true
      exit 1
    }
}

compose exec -T airflow-scheduler airflow dags unpause "$DAG_ID"
token_hex="$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')"

# --- 1. Reject ---
reject_run="reject-null-fill-${token_hex}"
compose exec -T airflow-scheduler airflow dags trigger "$DAG_ID" --run-id "$reject_run"
wait_for_hitl "$reject_run"
assert_hitl_review_body
reject_qid="$(quality_run_id_for "$reject_run")"
split_body_code "$(
  api_curl_code -X PATCH \
    -H "$auth_header" \
    -H 'Content-Type: application/json' \
    -d '{"chosen_options":["Reject"],"params_input":{"approval_note":"Do not update dim_patient.sex in place."}}' \
    "$API/api/v2/dags/${DAG_ID}/dagRuns/${reject_run}/taskInstances/${HITL_TASK}/-1/hitlDetails" || true
)"
if [[ "$HTTP_CODE" != "200" && "$HTTP_CODE" != "201" ]]; then
  echo "HITL Reject PATCH failed HTTP ${HTTP_CODE:-none}" >&2
  printf '%s\n' "$HTTP_BODY" >&2 || true
  exit 1
fi
wait_dag_terminal "$reject_run"
assert_non_mutating_outcome "$reject_qid" "human_rejected" "1"

# --- 2. Timeout ---
timeout_run="timeout-null-fill-${token_hex}"
compose exec -T airflow-scheduler airflow dags trigger "$DAG_ID" --run-id "$timeout_run"
wait_for_hitl "$timeout_run"
assert_hitl_review_body
timeout_qid="$(quality_run_id_for "$timeout_run")"
timeout_trace_found() {
  test "$(psql_wh "SELECT count(*) FROM dq.traces WHERE kind = 'human_timed_out' AND body ->> 'quality_run_id' = '$timeout_qid'")" -ge 1
}
timeout_wait=$((DQ_HITL_TIMEOUT_SECONDS + 60))
poll_until "$timeout_wait" 5 "human_timed_out trace" timeout_trace_found \
  || {
    psql_wh "SELECT seq, kind, body ->> 'quality_run_id' FROM dq.traces ORDER BY seq DESC LIMIT 20" >&2 || true
    compose exec -T airflow-scheduler airflow tasks states-for-dag-run "$DAG_ID" "$timeout_run" >&2 || true
    exit 1
  }
wait_dag_terminal "$timeout_run"
assert_non_mutating_outcome "$timeout_qid" "human_timed_out" "airflow-timeout"

# --- 3. Approve + post-commit SIGKILL crash + Airflow retry recovery ---
approve_run="$(
  python3 - <<'PY'
import importlib.util
import uuid

spec = importlib.util.spec_from_file_location(
    "compose_hitl_crash_once", "scripts/compose-hitl-crash/crash_once.py"
)
module = importlib.util.module_from_spec(spec)
assert spec.loader is not None
spec.loader.exec_module(module)
print(module.fresh_run_id(set(), token=uuid.uuid4().hex))
PY
)"
compose exec -T airflow-scheduler airflow dags trigger "$DAG_ID" --run-id "$approve_run"
wait_for_hitl "$approve_run"
assert_hitl_review_body
approve_qid="$(quality_run_id_for "$approve_run")"

split_body_code "$(
  api_curl_code -X PATCH \
    -H "$auth_header" \
    -H 'Content-Type: application/json' \
    -d '{"chosen_options":["Approve"],"params_input":{"approval_note":"Approve governed null_fill of dim_patient.sex to U."}}' \
    "$API/api/v2/dags/${DAG_ID}/dagRuns/${approve_run}/taskInstances/${HITL_TASK}/-1/hitlDetails" || true
)"
if [[ "$HTTP_CODE" != "200" && "$HTTP_CODE" != "201" ]]; then
  echo "HITL Approve PATCH failed HTTP ${HTTP_CODE:-none}" >&2
  printf '%s\n' "$HTTP_BODY" >&2 || true
  exit 1
fi

wait_dag_success "$approve_run"

test -f "$MARKER_HOST"

apply_try_number="$(
  api_curl -H "$auth_header" \
    "$API/api/v2/dags/${DAG_ID}/dagRuns/${approve_run}/taskInstances" \
    | python3 -c "
import json, sys
payload = json.load(sys.stdin)
rows = payload if isinstance(payload, list) else (payload.get('task_instances') or payload.get('content') or [])
for row in rows:
    if row.get('task_id') == '${APPLY_TASK}':
        print(row.get('try_number') or row.get('tryNumber') or 0)
        break
else:
    print(0)
"
)"
if [[ "${apply_try_number:-0}" -lt 2 ]]; then
  echo "apply task try_number=${apply_try_number:-missing}; expected a retry after post-commit crash" >&2
  exit 1
fi

# Verify exact source mutation: only 501 and 504 changed from NULL to 'U'; all other data untouched.
test "$(psql_wh "SELECT count(*) FROM warehouse.dim_patient")" -eq 5
test "$(psql_wh "SELECT sex = 'M' AND subject_id = 'SUBJ-0500' AND site_sk = 1 AND birth_year = 1982 AND enrolled_on = DATE '2025-01-10' FROM warehouse.dim_patient WHERE patient_sk = 500")" = "t"
test "$(psql_wh "SELECT sex = 'U' AND subject_id = 'SUBJ-0501' AND site_sk = 1 AND birth_year = 1985 AND enrolled_on = DATE '2025-01-11' FROM warehouse.dim_patient WHERE patient_sk = 501")" = "t"
test "$(psql_wh "SELECT sex = 'F' AND subject_id = 'SUBJ-0502' AND site_sk = 2 AND birth_year = 1979 AND enrolled_on = DATE '2025-01-12' FROM warehouse.dim_patient WHERE patient_sk = 502")" = "t"
test "$(psql_wh "SELECT sex = 'U' AND subject_id = 'SUBJ-0503' AND site_sk = 2 AND birth_year = 1991 AND enrolled_on = DATE '2025-01-13' FROM warehouse.dim_patient WHERE patient_sk = 503")" = "t"
test "$(psql_wh "SELECT sex = 'U' AND subject_id = 'SUBJ-0504' AND site_sk = 1 AND birth_year = 1988 AND enrolled_on = DATE '2025-01-14' FROM warehouse.dim_patient WHERE patient_sk = 504")" = "t"
test "$(psql_wh "SELECT count(*) FROM warehouse.dim_site")" -eq 2
test "$(psql_wh "SELECT site_id = 'SITE-001' AND country = 'US' AND region = 'Northeast' FROM warehouse.dim_site WHERE site_sk = 1")" = "t"
test "$(psql_wh "SELECT site_id = 'SITE-002' AND country = 'DE' AND region = 'Bavaria' FROM warehouse.dim_site WHERE site_sk = 2")" = "t"
test "$(psql_wh "SELECT count(*) FROM dq.quarantine_rows")" -eq 0

test "$(psql_wh "SELECT count(*) FROM dq.traces WHERE kind = 'human_approved' AND body ->> 'quality_run_id' = '$approve_qid'")" -eq 1
test "$(psql_wh "SELECT body ->> 'decision_actor' FROM dq.traces WHERE kind = 'human_approved' AND body ->> 'quality_run_id' = '$approve_qid' ORDER BY seq DESC LIMIT 1")" = "1"
test "$(psql_wh "SELECT count(*) FROM dq.traces WHERE kind = 'apply_succeeded' AND body ->> 'quality_run_id' = '$approve_qid'")" -eq 1
test "$(psql_wh "SELECT count(*) FROM dq.traces WHERE kind = 'apply_failed' AND body ->> 'quality_run_id' = '$approve_qid'")" -eq 0
test "$(psql_wh "
SELECT NOT EXISTS (
  SELECT 1 FROM dq.traces child
  WHERE child.body ->> 'quality_run_id' = '$approve_qid'
    AND child.kind <> 'quality_report'
    AND NOT EXISTS (
      SELECT 1 FROM dq.traces parent
      WHERE parent.trace_id = child.body -> 'predecessor_ids' ->> 0
        AND parent.body ->> 'quality_run_id' = '$approve_qid'
        AND parent.kind = CASE child.kind
          WHEN 'candidate_proposal' THEN 'quality_report'
          WHEN 'plan_compiled' THEN 'candidate_proposal'
          WHEN 'evaluation' THEN 'plan_compiled'
          WHEN 'approval_review' THEN 'evaluation'
          WHEN 'human_approved' THEN 'approval_review'
          WHEN 'apply_succeeded' THEN 'human_approved'
        END
    )
)")" = "t"

admission_id="$(xcom_field "$approve_run" "$ADMIT_TASK" admission_id)"
apply_admission_id="$(xcom_field "$approve_run" "$APPLY_TASK" admission_id)"
apply_xcom_result_id="$(xcom_field "$approve_run" "$APPLY_TASK" apply_result_id)"
apply_xcom_event_id="$(xcom_field "$approve_run" "$APPLY_TASK" audit_event_id)"
test -n "$admission_id"
test "$apply_admission_id" = "$admission_id"
test -n "$apply_xcom_result_id"
test -n "$apply_xcom_event_id"

test "$(psql_wh "SELECT count(*) FROM dq.apply_log WHERE admission_id = '$admission_id'")" -eq 1
test "$(psql_wh "SELECT rowcount FROM dq.apply_log WHERE admission_id = '$admission_id'")" -eq 2

committed_id="$(
  psql_wh "SELECT body ->> 'apply_result_id' FROM dq.traces WHERE kind = 'apply_succeeded' AND body ->> 'quality_run_id' = '$approve_qid' ORDER BY seq DESC LIMIT 1"
)"
committed_event_id="$(
  psql_wh "SELECT body ->> 'event_id' FROM dq.traces WHERE kind = 'apply_succeeded' AND body ->> 'quality_run_id' = '$approve_qid' ORDER BY seq DESC LIMIT 1"
)"
apply_log_event_id="$(
  psql_wh "SELECT event_id FROM dq.apply_log WHERE admission_id = '$admission_id'"
)"
marker_id="$(cat "$MARKER_HOST")"
test -n "$committed_id"
test "$marker_id" = "$committed_id"
test "$apply_xcom_result_id" = "$committed_id"
test "$apply_log_event_id" = "$committed_event_id"
test "$apply_xcom_event_id" = "$committed_event_id"

# Verify every XCom payload from the approved run is sample-free.
for task_id in run_suite_task propose_task audit_candidate_task prepare_plan_task "$ADMIT_TASK" "$APPLY_TASK"; do
  XCOM_JSON="$(xcom_raw "$approve_run" "$task_id")" python3 - "$task_id" <<'PY'
import json
import os
import re
import sys

task_id = sys.argv[1]
envelope = json.loads(os.environ["XCOM_JSON"])
value = envelope.get("value")
raw = value if isinstance(value, str) else json.dumps(value)
cleaned = re.sub(r"\b[0-9a-fA-F]{32,}\b", "", raw)
cleaned = re.sub(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})", "", cleaned)
for forbidden in ("sample_failures", "SUBJ-0500", "SUBJ-0501", "SUBJ-0502", "SUBJ-0503", "SUBJ-0504"):
    assert forbidden not in cleaned, f"XCom for {task_id} leaked {forbidden!r}"
for pk in ("501", "504"):
    assert not re.search(rf"\b{pk}\b", cleaned), f"XCom for {task_id} leaked PK {pk!r}"
if task_id == "propose_task":
    assert "Model-authored narrative is not retained in durable task data." in raw, (
        "propose_task XCom missing canned narrative sentinel"
    )
PY
done

echo "issue-10/111 compose proof passed: privilege matrix, HITL wording, reject, timeout, and approve crash-retry recovery verified"
