#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${EMBERLOG_CRASH_DEMO_PORT:-43101}"
BASE_URL="http://127.0.0.1:${PORT}"
SERVER_PID=""
PRODUCER_PID=""
WORK_DIR=""
TOTAL_RECORDS=400
MIN_ACKNOWLEDGED=40

die() {
  printf 'crash-demo: %s\n' "$*" >&2
  exit 1
}

require() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM

  if [[ -n "${PRODUCER_PID}" ]] && kill -0 "${PRODUCER_PID}" 2>/dev/null; then
    kill "${PRODUCER_PID}" 2>/dev/null || true
    wait "${PRODUCER_PID}" 2>/dev/null || true
  fi
  if [[ -n "${SERVER_PID}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi

  if [[ -n "${WORK_DIR}" && -f "${WORK_DIR}/.emberlog-crash-demo-owned" ]]; then
    rm -rf -- "${WORK_DIR}"
  fi

  exit "${status}"
}
trap cleanup EXIT INT TERM

case "${PORT}" in
  ''|*[!0-9]*) die "EMBERLOG_CRASH_DEMO_PORT must be a numeric TCP port" ;;
esac
(( PORT >= 1024 && PORT <= 65535 )) || die "EMBERLOG_CRASH_DEMO_PORT must be between 1024 and 65535"

require cargo
require curl
require awk
require seq
require tr

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/emberlog-crash-demo.XXXXXX")"
touch "${WORK_DIR}/.emberlog-crash-demo-owned"
DATA_DIR="${WORK_DIR}/data"
ACKNOWLEDGED_FILE="${WORK_DIR}/acknowledged.txt"
RESPONSES_FILE="${WORK_DIR}/responses.txt"
FIRST_LOG="${WORK_DIR}/before-crash.log"
SECOND_LOG="${WORK_DIR}/after-restart.log"
: >"${ACKNOWLEDGED_FILE}"
: >"${RESPONSES_FILE}"

cd "${PROJECT_DIR}"
printf 'Building EmberLog...\n'
cargo build --quiet --locked
BIN="${EMBERLOG_BIN:-${PROJECT_DIR}/target/debug/emberlog}"
[[ -x "${BIN}" ]] || die "EmberLog binary is not executable: ${BIN}"

start_server() {
  local log_file=$1
  EMBERLOG_BIND="127.0.0.1:${PORT}" \
  EMBERLOG_DATA_DIR="${DATA_DIR}" \
  EMBERLOG_PARTITIONS=4 \
  EMBERLOG_SEGMENT_BYTES=65536 \
  EMBERLOG_BATCH_RECORDS=64 \
  RUST_LOG="emberlog=info" \
    "${BIN}" serve >"${log_file}" 2>&1 &
  SERVER_PID=$!
}

wait_until_ready() {
  local log_file=$1
  for _ in $(seq 1 120); do
    if curl --fail --silent --max-time 1 "${BASE_URL}/readyz" >/dev/null 2>&1; then
      return 0
    fi
    if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
      printf '%s\n' 'EmberLog exited during startup:' >&2
      sed -n '1,180p' "${log_file}" >&2
      return 1
    fi
    sleep 0.05
  done
  return 1
}

printf 'Starting EmberLog with a disposable WAL at %s...\n' "${DATA_DIR}"
start_server "${FIRST_LOG}"
wait_until_ready "${FIRST_LOG}" || die "first server did not become ready"

PADDING="$(printf '%*s' 2048 '' | tr ' ' x)"
produce_records() {
  local sequence id payload
  for sequence in $(seq 1 "${TOTAL_RECORDS}"); do
    id="crash-proof-$(printf '%04d' "${sequence}")"
    payload="$(printf '{"records":[{"labels":{"demo":"crash","source":"proof"},"line":"%s %s"}]}' "${id}" "${PADDING}")"
    if ! curl --silent --show-error \
      --connect-timeout 1 --max-time 3 \
      -H 'content-type: application/json' \
      -X POST "${BASE_URL}/v1/records" \
      --data-binary "${payload}" \
      --output /dev/null \
      --write-out "${id} %{http_code}\n" >>"${RESPONSES_FILE}" 2>/dev/null; then
      break
    fi
    sleep 0.005
  done
}

printf 'Ingesting records and recording only observed HTTP successes...\n'
produce_records &
PRODUCER_PID=$!

acknowledged=0
for _ in $(seq 1 600); do
  acknowledged="$(awk '$2 == 201 { count++ } END { print count + 0 }' "${RESPONSES_FILE}")"
  if (( acknowledged >= MIN_ACKNOWLEDGED )); then
    break
  fi
  if ! kill -0 "${PRODUCER_PID}" 2>/dev/null; then
    break
  fi
  sleep 0.01
done
(( acknowledged >= MIN_ACKNOWLEDGED )) \
  || die "producer observed only ${acknowledged} successes; need ${MIN_ACKNOWLEDGED} before the crash"

[[ "${SERVER_PID}" =~ ^[0-9]+$ ]] || die "refusing SIGKILL because the child PID is invalid"
kill -0 "${SERVER_PID}" 2>/dev/null || die "server exited before the forced crash"
printf 'Sending SIGKILL to the isolated EmberLog child (PID %s)...\n' "${SERVER_PID}"
kill -KILL "${SERVER_PID}"
wait "${SERVER_PID}" 2>/dev/null || true
SERVER_PID=""
wait "${PRODUCER_PID}" 2>/dev/null || true
PRODUCER_PID=""

awk '$2 == 201 { print $1 }' "${RESPONSES_FILE}" >"${ACKNOWLEDGED_FILE}"
acknowledged="$(wc -l <"${ACKNOWLEDGED_FILE}" | tr -d '[:space:]')"
(( acknowledged > 0 )) || die "no acknowledged records were captured"
printf 'Client recorded %s successful durable responses before the connection failed.\n' "${acknowledged}"

printf 'Restarting against the same WAL...\n'
start_server "${SECOND_LOG}"
wait_until_ready "${SECOND_LOG}" || die "restarted server did not become ready"

QUERY_RESPONSE="$(curl --fail-with-body --silent --show-error --get \
  "${BASE_URL}/v1/records" \
  --data-urlencode 'selector={demo="crash"}' \
  --data-urlencode 'direction=forward' \
  --data-urlencode 'limit=500')"

missing=0
while IFS= read -r id; do
  if [[ "${QUERY_RESPONSE}" != *"${id}"* ]]; then
    printf 'Missing acknowledged record: %s\n' "${id}" >&2
    missing=$((missing + 1))
  fi
done <"${ACKNOWLEDGED_FILE}"

(( missing == 0 )) || die "${missing} acknowledged record(s) were absent after restart"

printf '\nPASS: all %s client-observed acknowledgements survived SIGKILL and restart.\n' "${acknowledged}"
printf 'Complete but unacknowledged records may also be present; that is valid at-least-once behavior.\n'
printf 'Partition status after recovery:\n'
curl --fail-with-body --silent --show-error "${BASE_URL}/v1/partitions"
printf '\n'
