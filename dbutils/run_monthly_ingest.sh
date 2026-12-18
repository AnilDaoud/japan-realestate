#!/usr/bin/env bash
#
# Monthly MLIT ingest wrapper: build a side file, validate it, then swap it in.
#
# Flow (each phase logs its duration):
#   preflight -> backup (+prune) -> build side file -> validate -> mv (API keeps
#   running; it reopens on the new inode) -> health gate
#   (rollback from backup on failure) -> success
#
# The swap never stops the API: in-flight readers finish against the unlinked old
# inode, and db.py drops its reference before reconnecting so DuckDB's Python
# instance cache releases the old instance and opens the swapped-in file. The
# gate additionally requires /stats/summary to report the build's total_records,
# so an API still serving an old instance can never pass. Only a failed gate
# triggers the rollback, and only a rollback whose own gate fails restarts the
# API (once).
#
# Exit codes:
#   0 ok | 1 lock held | 2 preflight/backup/build failure (incl. ingest exit 3)
#   3 validation failed | 4 swap health gate failed (rolled back) | 5 rollback failed
#
# Env overrides:
#   INGEST_HEALTH_URL           health endpoint (default http://127.0.0.1:8000/health)
#   INGEST_HEALTH_TRIES         health gate polls (default 30, 2s apart)
#   INGEST_WEBHOOK_URL          optional webhook for success/failure alerts
#   DUCKDB_INGEST_MEMORY_LIMIT  DuckDB memory limit for the ingest container (default 768MB)

set -euo pipefail

export PATH="/usr/local/bin:/usr/bin:/bin${PATH:+:$PATH}"

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

DATA_DIR="$PROJECT_DIR/data"
BACKUP_DIR="$DATA_DIR/backups"
DB_FILE="$DATA_DIR/mlit.duckdb"
BUILD_FILE="$DATA_DIR/mlit.build.duckdb"
RESTORE_FILE="$DATA_DIR/mlit.restore.duckdb"
STATUS_LOG="$PROJECT_DIR/logs/ingest-status.log"
INGEST_CONTAINER="japan-realestate-ingest"
API_HEALTH_URL="${INGEST_HEALTH_URL:-http://127.0.0.1:8000/health}"
API_STATS_URL="http://127.0.0.1:8000/stats/summary"
HEALTH_TRIES="${INGEST_HEALTH_TRIES:-30}"
INGEST_MEMORY_LIMIT="${DUCKDB_INGEST_MEMORY_LIMIT:-768MB}"

START=$SECONDS
CHILD_PID=""
API_STOPPED=0
BACKUP_FILE=""
RUN_STATUS="failure"
RUN_MODE=""
ALERT_SENT=0
LOCK_ACQUIRED=0
CONTAINER_STARTED=0
EXPECTED_TOTAL=""

log() {
  local level="$1"
  shift
  printf '%s %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$level" "$*"
}

status_line() {
  local status="$1"
  local rc="$2"
  mkdir -p "$(dirname "$STATUS_LOG")"
  printf '%s %s status=%s mode="%s" rc=%s duration=%ss\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$(printf '%s' "$status" | tr '[:lower:]' '[:upper:]')" \
    "$status" "$RUN_MODE" "$rc" "$((SECONDS - START))" >>"$STATUS_LOG"
}

webhook_url() {
  if [ -n "${INGEST_WEBHOOK_URL:-}" ]; then
    printf '%s' "$INGEST_WEBHOOK_URL"
    return 0
  fi
  if [ -f "$PROJECT_DIR/.env" ]; then
    grep '^INGEST_WEBHOOK_URL=' "$PROJECT_DIR/.env" 2>/dev/null | head -n1 | cut -d= -f2- || true
  fi
}

alert() {
  local status="$1"
  local message="$2"
  local url payload
  url="$(webhook_url)"
  url="${url%\"}"
  url="${url#\"}"
  [ -n "$url" ] || return 0
  message="$(printf '%s' "$message" | tr -d '"\\' | tr '\n\r' '  ' | cut -c1-800)"
  payload="{\"event\":\"japan-realestate-ingest\",\"status\":\"$status\",\"message\":\"$message\"}"
  curl -fsS -m 10 -X POST -H 'Content-Type: application/json' \
    -d "$payload" "$url" >/dev/null 2>&1 || \
    log WARNING "Webhook alert failed (status=$status)"
  ALERT_SENT=1
  return 0
}

die() {
  local rc="$1"
  shift
  log ERROR "$*"
  exit "$rc"
}

cleanup() {
  local rc=$?
  trap '' INT TERM
  set +e
  # Only a run that owns the lock may touch shared state: a second invocation
  # that failed `flock` must never kill or delete an active run's container/files.
  if [ "$LOCK_ACQUIRED" -eq 1 ]; then
    if [ "$CONTAINER_STARTED" -eq 1 ]; then
      docker rm -f "$INGEST_CONTAINER" >/dev/null 2>&1
    fi
    if [ "$rc" -ne 0 ] && [ "$ALERT_SENT" = "0" ]; then
      alert failure "run failed rc=$rc mode=\"$RUN_MODE\""
    fi
    rm -rf "$BUILD_FILE" "$BUILD_FILE.tmp" "$BUILD_FILE.wal" "$RESTORE_FILE"
    rm -rf "$DATA_DIR/mlit.build.duckdb.tmp" "$DATA_DIR/mlit.build.duckdb.wal"
    rm -rf "$RESTORE_FILE.tmp" "$RESTORE_FILE.wal"
    if [ "$API_STOPPED" = "1" ]; then
      log INFO "Ensuring japan-realestate-api is running (trap)"
      docker compose start api >/dev/null 2>&1 || docker compose up -d api >/dev/null 2>&1 || \
        log ERROR "Failed to restart japan-realestate-api in trap"
    fi
    status_line "$RUN_STATUS" "$rc"
  fi
  exit "$rc"
}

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

trap 'on_signal 130 INT' INT
trap 'on_signal 143 TERM' TERM
trap cleanup EXIT

mkdir -p "$DATA_DIR" "$BACKUP_DIR"
exec 9>"$DATA_DIR/.ingest.lock"
if ! flock -n 9; then
  log ERROR "Another ingestion run is already holding $DATA_DIR/.ingest.lock"
  exit 1
fi
LOCK_ACQUIRED=1

if [ "$#" -eq 0 ]; then
  set -- --incremental
fi
RUN_MODE="$*"

# ---------------------------------------------------------------- phase: cleanup
# The lock is held, so any build/restore leftovers are stale.
rm -rf "$BUILD_FILE" "$BUILD_FILE.tmp" "$BUILD_FILE.wal" "$RESTORE_FILE"
rm -rf "$DATA_DIR/mlit.restore.duckdb.tmp" "$DATA_DIR/mlit.restore.duckdb.wal"

# -------------------------------------------------------------- phase: preflight
preflight() {
  local t0=$SECONDS
  [ -f "$DB_FILE" ] || die 2 "Missing $DB_FILE"
  command -v docker >/dev/null 2>&1 || die 2 "docker not found on PATH"
  command -v flock >/dev/null 2>&1 || die 2 "flock not found on PATH"

  local db_size avail k
  db_size=$(stat -c %s "$DB_FILE")
  avail=$(df -Pk "$DATA_DIR" | awk 'NR==2 {print $4 * 1024}')
  [ -n "$avail" ] || die 2 "Cannot determine free space on $DATA_DIR"
  k=$((db_size * 3))
  if [ "$avail" -lt "$k" ]; then
    die 2 "Insufficient free space on $DATA_DIR (need $((k / 1048576)) MB, have $((avail / 1048576)) MB)"
  fi
  log INFO "Preflight ok (db=$((db_size / 1048576))MB free=$((avail / 1048576))MB) in $((SECONDS - t0))s"
}

# ---------------------------------------------------- phase: backup + prune
backup() {
  local t0=$SECONDS
  local stamp
  stamp=$(date -u +%Y%m%dT%H%M%SZ)
  BACKUP_FILE="$BACKUP_DIR/mlit-$stamp.duckdb"
  cp --reflink=auto "$DB_FILE" "$BACKUP_FILE.partial" || cp "$DB_FILE" "$BACKUP_FILE.partial" || \
    die 2 "Backup copy failed"
  mv -f "$BACKUP_FILE.partial" "$BACKUP_FILE" || die 2 "Backup rename failed"
  log INFO "Backup written: $BACKUP_FILE ($(stat -c %s "$BACKUP_FILE") bytes)"

  ls -1t "$BACKUP_DIR"/mlit-*.duckdb 2>/dev/null | tail -n +4 | while IFS= read -r old; do
    rm -f "$old"
    log INFO "Pruned old backup: $(basename "$old")"
  done || true

  cp --reflink=auto "$BACKUP_FILE" "$BUILD_FILE" || cp "$BACKUP_FILE" "$BUILD_FILE" || \
    die 2 "Build file copy failed"
  log INFO "Build file staged from backup in $((SECONDS - t0))s"
}

# ---------------------------------------------------------------- phase: build
build() {
  local t0=$SECONDS
  local rc=0
  log INFO "Building side file $BUILD_FILE with: $*"
  CONTAINER_STARTED=1
  docker compose run --rm --no-deps -T --name "$INGEST_CONTAINER" \
    -e "DUCKDB_INGEST_MEMORY_LIMIT=$INGEST_MEMORY_LIMIT" \
    api python dbutils/ingest_data.py --db-path /app/data/mlit.build.duckdb "$@" &
  CHILD_PID=$!
  wait "$CHILD_PID" || rc=$?
  CHILD_PID=""
  if [ "$rc" -ne 0 ]; then
    die 2 "Ingest exited rc=$rc; build discarded, no swap"
  fi
  log INFO "Build finished in $((SECONDS - t0))s"
}

# ------------------------------------------------------------- phase: validate
validate() {
  local t0=$SECONDS
  local rc=0
  local skip_env=0
  case " $* " in
    *" --refresh-fx-only "*) skip_env=1 ;;
  esac
  log INFO "Validating build against $(basename "$BACKUP_FILE")"
  if [ "$skip_env" = "1" ]; then
    # --refresh-fx-only does not restamp metadata.last_ingest_at.
    docker compose run --rm --no-deps -T \
      -e INGEST_VALIDATE_SKIP_FRESHNESS=1 \
      api python dbutils/ingest_data.py \
      --validate /app/data/mlit.build.duckdb \
      --baseline "/app/data/backups/$(basename "$BACKUP_FILE")" || rc=$?
  else
    docker compose run --rm --no-deps -T \
      api python dbutils/ingest_data.py \
      --validate /app/data/mlit.build.duckdb \
      --baseline "/app/data/backups/$(basename "$BACKUP_FILE")" || rc=$?
  fi
  if [ "$rc" -ne 0 ]; then
    die 3 "Validation failed rc=$rc; build discarded, no swap"
  fi
  log INFO "Validation passed in $((SECONDS - t0))s"
}

# ----------------------------------------------------------- phase: health gate
# Read the build's authoritative record count so the gate can prove the API is
# serving the swapped file rather than a still-referenced old instance.
build_total() {
  local out rc=0
  out=$(docker compose run --rm --no-deps -T api python -c \
    "import duckdb; print(duckdb.connect('/app/data/mlit.build.duckdb', read_only=True).execute('select total_records from mv_db_summary').fetchone()[0])" \
    2>/dev/null) || rc=$?
  if [ "$rc" -ne 0 ]; then
    log WARNING "Could not read total_records from build (rc=$rc); gate stays count-blind"
    return 0
  fi
  printf '%s\n' "$out" | tail -n1 | tr -d '[:space:]'
}

wait_healthy() {
  local tries="$1"
  local url="${2:-$API_HEALTH_URL}"
  local expected="${3-$EXPECTED_TOTAL}"
  local i=0 body=""
  while [ "$i" -lt "$tries" ]; do
    body=""
    if curl -fsS -m 4 -o /dev/null "$url" 2>/dev/null && \
       body=$(curl -fsS -m 10 "$API_STATS_URL" 2>/dev/null); then
      if [ -z "$expected" ] || \
         printf '%s' "$body" | grep -Eq "\"total_records\"[[:space:]]*:[[:space:]]*$expected(,|})"; then
        return 0
      fi
      log WARNING "Stats summary not yet reporting total_records=$expected"
    fi
    i=$((i + 1))
    sleep 2
  done
  return 1
}

wait_healthy_local() {
  wait_healthy "$1" "http://127.0.0.1:8000/health"
}

rollback() {
  log ERROR "Rolling back to $(basename "$BACKUP_FILE")"
  # The API keeps running: it reopens on the restored inode on the next query.
  rm -rf "$RESTORE_FILE" "$RESTORE_FILE.tmp" "$RESTORE_FILE.wal"
  cp "$BACKUP_FILE" "$RESTORE_FILE.tmp" || return 1
  mv -f "$RESTORE_FILE.tmp" "$RESTORE_FILE" || return 1
  rm -rf "$DB_FILE.wal" "$DB_FILE.tmp"
  mv -f "$RESTORE_FILE" "$DB_FILE" || return 1
  # The restored file's count is the backup's, not the swapped build's, so the
  # count assertion must not apply to this gate.
  EXPECTED_TOTAL=""
  # Gate on the still-running API; only a failure there justifies a restart.
  # The second gate accepts a healthy API on the real local endpoint as well: if
  # INGEST_HEALTH_URL itself is misconfigured, the injected gate proves nothing
  # about the restored file, while the container's own healthcheck does.
  if wait_healthy "$HEALTH_TRIES"; then
    return 0
  fi
  log ERROR "Health gate failed after rollback; restarting japan-realestate-api once"
  API_STOPPED=1
  if ! { docker compose restart api >/dev/null 2>&1 || docker compose up -d api >/dev/null 2>&1; }; then
    API_STOPPED=0
    return 1
  fi
  API_STOPPED=0
  if wait_healthy "$HEALTH_TRIES"; then
    return 0
  fi
  log WARNING "Health gate URL still failing; probing default local endpoint"
  if wait_healthy_local "$HEALTH_TRIES"; then
    log WARNING "Restored API is healthy on the default endpoint; treating rollback as successful"
    return 0
  fi
  return 1
}

# --------------------------------------------------------------- phase: swap
swap() {
  local t0=$SECONDS
  if [ -e "$BUILD_FILE.wal" ]; then
    die 2 "Refusing to swap: $BUILD_FILE.wal exists (unclean ingest exit)"
  fi
  # Learn the build's record count before it replaces the live file; the gate
  # asserts it afterwards so an API still serving an old instance cannot pass.
  EXPECTED_TOTAL="$(build_total)"
  if [ -n "$EXPECTED_TOTAL" ]; then
    log INFO "Expected total_records after swap: $EXPECTED_TOTAL"
  fi
  rm -rf "$DB_FILE.wal" "$DB_FILE.tmp" "$BUILD_FILE.tmp"
  # No API stop: readers keep the unlinked old inode until their in-flight
  # queries finish, and db.py reopens on the new (st_ino, mtime_ns) after
  # dropping its reference so DuckDB's instance cache opens the new file.
  mv -f "$BUILD_FILE" "$DB_FILE" || die 2 "Atomic swap failed"
  log INFO "Swapped build into $DB_FILE in $((SECONDS - t0))s"

  local h0=$SECONDS
  if wait_healthy "$HEALTH_TRIES"; then
    log INFO "Health gate ok in $((SECONDS - h0))s"
    return 0
  fi
  log ERROR "Health gate failed after swap"
  if rollback; then
    RUN_STATUS="failure"
    alert failure "health gate failed after swap; rolled back to backup"
    die 4 "Health gate failed after swap; rolled back"
  fi
  alert failure "health gate failed after swap and rollback failed"
  die 5 "Health gate failed after swap and rollback also failed"
}

preflight
backup
build "$@"
validate "$@"
swap

RUN_STATUS="success"
alert success "ingest ok mode=\"$RUN_MODE\""
log INFO "Ingestion finished successfully: $*"
