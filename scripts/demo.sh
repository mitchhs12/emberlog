#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${EMBERLOG_DEMO_PORT:-43100}"
BASE_URL="http://127.0.0.1:${PORT}"
SERVER_PID=""
WORK_DIR=""

die() {
  printf 'demo: %s\n' "$*" >&2
  exit 1
}

require() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM

  if [[ -n "${SERVER_PID}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi

  if [[ -n "${WORK_DIR}" && -f "${WORK_DIR}/.emberlog-demo-owned" ]]; then
    rm -rf -- "${WORK_DIR}"
  fi

  exit "${status}"
}
trap cleanup EXIT INT TERM

pretty_json() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -m json.tool
  else
    cat
  fi
}

case "${PORT}" in
  ''|*[!0-9]*) die "EMBERLOG_DEMO_PORT must be a numeric TCP port" ;;
esac
(( PORT >= 1024 && PORT <= 65535 )) || die "EMBERLOG_DEMO_PORT must be between 1024 and 65535"

require cargo
require curl
require awk
require seq

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/emberlog-demo.XXXXXX")"
touch "${WORK_DIR}/.emberlog-demo-owned"
DATA_DIR="${WORK_DIR}/data"
SERVER_LOG="${WORK_DIR}/server.log"

cd "${PROJECT_DIR}"
printf 'Building EmberLog...\n'
cargo build --quiet --locked
BIN="${EMBERLOG_BIN:-${PROJECT_DIR}/target/debug/emberlog}"
[[ -x "${BIN}" ]] || die "EmberLog binary is not executable: ${BIN}"

printf 'Starting an isolated node at %s...\n' "${BASE_URL}"
EMBERLOG_BIND="127.0.0.1:${PORT}" \
EMBERLOG_DATA_DIR="${DATA_DIR}" \
EMBERLOG_PARTITIONS=4 \
RUST_LOG="emberlog=info" \
  "${BIN}" serve >"${SERVER_LOG}" 2>&1 &
SERVER_PID=$!

ready=false
for _ in $(seq 1 100); do
  if curl --fail --silent --max-time 1 "${BASE_URL}/readyz" >/dev/null 2>&1; then
    ready=true
    break
  fi
  if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
    printf '%s\n' 'EmberLog exited during startup:' >&2
    sed -n '1,160p' "${SERVER_LOG}" >&2
    exit 1
  fi
  sleep 0.05
done
[[ "${ready}" == true ]] || die "server did not become ready at ${BASE_URL}"

printf '\n1. Native durable ingestion\n'
curl --fail-with-body --silent --show-error \
  -H 'content-type: application/json' \
  -X POST "${BASE_URL}/v1/records" \
  --data-binary @- <<'JSON' | pretty_json
{
  "records": [
    {
      "labels": {"service": "checkout", "level": "error", "demo": "guided"},
      "line": "card processor timed out"
    },
    {
      "labels": {"service": "checkout", "level": "info", "demo": "guided"},
      "line": "retry scheduled"
    }
  ]
}
JSON

printf '\n2. Loki JSON ingestion\n'
curl --fail-with-body --silent --show-error \
  -H 'content-type: application/json' \
  -X POST "${BASE_URL}/loki/api/v1/push" \
  --output /dev/null \
  --write-out 'HTTP %{http_code} (durable)\n' \
  --data-binary @- <<'JSON'
{
  "streams": [
    {
      "stream": {"service": "worker", "level": "info", "demo": "guided"},
      "values": [["1784457600000000000", "background job completed"]]
    }
  ]
}
JSON

printf '\n3. Equality-selector query\n'
curl --fail-with-body --silent --show-error --get \
  "${BASE_URL}/v1/records" \
  --data-urlencode 'selector={service="checkout"}' \
  --data-urlencode 'direction=forward' \
  --data-urlencode 'limit=100' | pretty_json

printf '\n4. Partition state\n'
curl --fail-with-body --silent --show-error \
  "${BASE_URL}/v1/partitions" | pretty_json

printf '\n5. Selected Prometheus metrics\n'
curl --fail-with-body --silent --show-error "${BASE_URL}/metrics" \
  | awk '/^emberlog_/ && shown < 14 { print; shown++ }'

printf '\nDemo complete. Run ./scripts/crash-demo.sh for the forced-restart proof.\n'
