#!/usr/bin/env bash
set -euo pipefail

export PATH="/usr/local/bin:/usr/bin:/bin${PATH:+:$PATH}"

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

log() {
  local level="$1"
  shift
  printf '%s %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$level" "$*"
}

mkdir -p "$PROJECT_DIR/data"
exec 9>"$PROJECT_DIR/data/.ingest.lock"
if ! flock -n 9; then
  log ERROR "Another ingestion run is already holding $PROJECT_DIR/data/.ingest.lock"
  exit 1
fi

CHILD_PID=""

on_signal() {
  local code="$1"
  local sig="$2"
  trap '' INT TERM
  if [ -n "$CHILD_PID" ] && kill -0 "$CHILD_PID" 2>/dev/null; then
    kill -s "$sig" "$CHILD_PID" 2>/dev/null || true
    wait "$CHILD_PID" 2>/dev/null || true
  fi
  exit "$code"
}

restart_api() {
  local rc=$?
  set +e
  trap '' INT TERM
  log INFO "Starting japan-realestate-api"
  local err
  if ! err="$(docker compose start api 2>&1)"; then
    if ! err="$(docker compose up -d api 2>&1)"; then
      log ERROR "Failed to restart japan-realestate-api: $err"
      exit "$([ "$rc" -ne 0 ] && echo "$rc" || echo 1)"
    fi
  fi
  exit "$rc"
}

trap 'on_signal 130 INT' INT
trap 'on_signal 143 TERM' TERM
trap restart_api EXIT

if [ "$#" -eq 0 ]; then
  set -- --full
fi

log INFO "Stopping japan-realestate-api for exclusive DuckDB ingestion ($*)"
docker compose stop api

log INFO "Running DuckDB ingestion in ephemeral container"
docker compose run --rm --no-deps api python dbutils/ingest_data.py "$@" &
CHILD_PID=$!
wait "$CHILD_PID"
CHILD_PID=""
log INFO "Ingestion finished successfully"
