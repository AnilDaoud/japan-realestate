"""Shared read-only DuckDB connection and query execution helpers."""

import gc
import logging
import os
import re
import threading
import time
from typing import Any, Dict, List, Optional, Sequence

try:
    import duckdb
except ModuleNotFoundError:  # Allow host-side tests that monkeypatch run_query
    duckdb = None

logger = logging.getLogger(__name__)


class _SchemaFallbackError(Exception):
    """Fallback schema exception when duckdb is not installed."""


class QueryTimeoutError(Exception):
    """Raised when a DuckDB query exceeds its configured timeout."""


SCHEMA_ERRORS = (
    (duckdb.CatalogException, duckdb.BinderException)
    if duckdb is not None
    else (_SchemaFallbackError,)
)

DUCKDB_PATH = os.environ.get("DUCKDB_PATH", "/app/data/mlit.duckdb")
_MEMORY_LIMIT_RE = re.compile(r"^\d+(?:B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)$")


def _validated_memory_limit() -> str:
    raw = os.environ.get("DUCKDB_MEMORY_LIMIT", "512MB").strip()
    if not _MEMORY_LIMIT_RE.match(raw):
        raise ValueError(f"Invalid DUCKDB_MEMORY_LIMIT: {raw!r}")
    return raw


DUCKDB_MEMORY_LIMIT = _validated_memory_limit()
DUCKDB_THREADS = max(1, int(os.environ.get("DUCKDB_THREADS", "2")))
STATEMENT_TIMEOUT_MS = int(os.environ.get("DB_STATEMENT_TIMEOUT_MS", "15000"))

_conn_lock = threading.Lock()
_root_conn = None
# (st_ino, st_mtime_ns) of the file the current connection was opened against.
# A monthly ingest swaps the DuckDB file into place while the API is running, so
# the connection has to notice the new inode and reopen.
_conn_version: Optional[tuple] = None
# Reconnect budget after an atomic DB swap: how long we wait for DuckDB's
# Python instance cache to release the old inode (i.e. all cursors/connections
# referencing it to drain). DuckDB's module keeps its own instance cache keyed
# by path and hands back the still-alive old instance while any cursor (child
# connection) references it; dropping our reference and collecting garbage lets
# the cache release it once in-flight queries finish. Override via env for
# slow/loaded environments.
_RECONNECT_TIMEOUT_S = float(os.environ.get("JAPAN_DB_RECONNECT_TIMEOUT_S", "30"))
_RECONNECT_INITIAL_BACKOFF_S = 0.05
_RECONNECT_BACKOFF_MAX_S = 1.0


def _file_version() -> Optional[tuple]:
    try:
        st = os.stat(DUCKDB_PATH)
    except OSError:
        return None
    return (st.st_ino, st.st_mtime_ns)


def _is_stale(current: Optional[tuple]) -> bool:
    """True only when we positively observed a different file version.

    ``_file_version()`` returns None on a transient stat failure; treating that
    as a swap would force a reconnect of a perfectly healthy connection, so an
    unknown version keeps using the existing handle.
    """
    return current is not None and current != _conn_version


def _open_fd_state() -> str:
    """Which DuckDB fd state this process is in relative to the live file.

    Four states:

    * ``"clean"`` — a descriptor points at the current path (reopen confirmed).
    * ``"deleted"`` — the only descriptor we hold is the unlinked inode from
      before the swap; the cache handed back the stale instance.
    * ``"unknown"`` — /proc was readable but no descriptor matched the live path
      or its deleted form (e.g. nothing open yet): not proof of anything.
    * ``"unsupported"`` — /proc cannot be inspected at all (macOS dev machines,
      restricted procfs).

    A clean fd wins over a deleted one: an in-flight cursor may keep the old
    inode open while a fresh connection already reads the new file.

    Callers retry ``"deleted"`` and ``"unknown"`` until the reconnect budget is
    spent, and accept ``"unsupported"`` as unverified rather than turning a
    previously working environment into a hard failure.
    """
    real = os.path.realpath(DUCKDB_PATH)
    try:
        fds = os.listdir("/proc/self/fd")
    except OSError:
        return "unsupported"
    saw_deleted = False
    for fd in fds:
        try:
            target = os.readlink(f"/proc/self/fd/{fd}")
        except OSError:
            continue
        if target == real:
            return "clean"
        if target == f"{real} (deleted)":
            saw_deleted = True
    return "deleted" if saw_deleted else "unknown"


def _drop_root_conn_reference() -> None:
    """Release our handle on the old instance and let the GC free it.

    Must be called with ``_conn_lock`` held, immediately before reconnecting.
    DuckDB's Python instance cache (keyed by database path) returns the existing
    instance while it is still referenced anywhere, even after the file was
    atomically replaced, so the API would keep reading the unlinked old inode.
    ``_root_conn`` is the only module-level reference; in-flight cursors hold
    their own child connections, so they are unaffected and finish their queries
    against the old inode.
    """
    global _root_conn, _conn_version
    old = _root_conn
    _root_conn = None
    _conn_version = None
    del old
    gc.collect()


def _apply_settings(conn) -> None:
    conn.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
    conn.execute(f"SET threads = {DUCKDB_THREADS}")


# Message signatures of genuinely transient open failures: the old instance still
# holds the file's lock while in-flight cursors drain, or the process-local
# instance cache refuses a second configuration. Anything else (missing
# tables/views, catalog or schema errors, bad settings) is a hard failure and
# must surface immediately instead of burning the reconnect budget.
_RETRYABLE_ERROR_SIGNATURES = (
    "could not set lock",
    "conflicting lock is held",
    "database is locked",
    "database is already open",
    "can't open a connection to same database file",
    "resource temporarily unavailable",
)


def _retryable_error_types() -> tuple:
    if duckdb is None:
        return (OSError,)
    names = ("IOException", "OperationalError", "ConnectionException")
    types = tuple(
        getattr(duckdb, name) for name in names if hasattr(duckdb, name)
    )
    return types + (OSError,) if types else (OSError,)


def _is_retryable_connect_error(exc: BaseException) -> bool:
    """True only for lock/file-contention errors a retry can outlive."""
    message = str(exc).lower()
    if not any(sig in message for sig in _RETRYABLE_ERROR_SIGNATURES):
        return False
    return isinstance(exc, _retryable_error_types())


def _connect_fresh():
    """Drop our connection refs, force GC, then open against the swapped file.

    Caller must hold ``_conn_lock``. Each attempt drops our reference and runs a
    collection first: only when nothing references the old instance does the
    cache release it, and only then does ``duckdb.connect()`` actually open the
    new inode. The fd probe decides the outcome: ``"clean"`` confirms the reopen,
    ``"unsupported"`` (no /proc) is accepted unverified on the inode check, and
    ``"deleted"``/``"unknown"`` are retried until ``_RECONNECT_TIMEOUT_S`` is
    spent so in-flight cursors on the old handle have the whole budget to drain.
    Only lock/instance-cache contention is retried; any other error (missing
    view, catalog/schema error, bad setting) is raised immediately unchanged.
    """
    started = time.monotonic()
    deadline = started + _RECONNECT_TIMEOUT_S
    delay = _RECONNECT_INITIAL_BACKOFF_S
    attempt = 0
    last_state = "unknown"
    unsupported_logged = False
    while True:
        attempt += 1
        _drop_root_conn_reference()
        opened_version = _file_version()
        conn = None
        try:
            conn = duckdb.connect(DUCKDB_PATH, read_only=True)
            state = _open_fd_state()
            last_state = state
            if state in ("clean", "unsupported"):
                # "clean": a live fd proves the new inode. "unsupported": /proc
                # is unavailable, so the inode check is all we have.
                if state == "unsupported" and not unsupported_logged:
                    logger.warning(
                        "cannot verify DuckDB fd state (/proc unavailable); proceeding on inode check only"
                    )
                    unsupported_logged = True
                _apply_settings(conn)
                # Prove the reopened handle reads the swapped-in data, not a
                # half-built or empty file that would serve wrong answers.
                row = conn.execute(
                    "SELECT total_records FROM mv_db_summary"
                ).fetchone()
                mv = row[0] if row else None
                if not mv:
                    conn.close()
                    raise RuntimeError(
                        "fresh connection sees empty mv_db_summary "
                        f"(fd state={state})"
                    )
                if attempt > 1:
                    logger.info(
                        "Reopened DuckDB on the swapped-in file after %d attempt(s) (%.2fs, fd state=%s)",
                        attempt,
                        time.monotonic() - started,
                        state,
                    )
                return conn, opened_version
            # "deleted"/"unknown": either the cache returned the still-alive old
            # instance or the probe saw no matching fd. Do not close it:
            # in-flight cursors are using it.
            del conn
            conn = None
        except Exception as exc:
            # Only lock/instance-cache contention is worth retrying; a missing
            # view, catalog error, or bad setting is a hard failure and must
            # surface with its original message instead of a budget timeout.
            if isinstance(exc, RuntimeError) or not _is_retryable_connect_error(exc):
                try:
                    if conn is not None:
                        conn.close()
                except Exception:
                    pass
                raise
            # Transient open failure after the swap: retry inside the budget
            # instead of failing the request.
            try:
                if conn is not None:
                    conn.close()
            except Exception:
                pass
            last_state = _open_fd_state()
        gc.collect()
        if attempt == 1:
            logger.warning(
                "DuckDB fd state not confirmed after swap (state=%s); waiting up to %.1fs for in-flight queries to drain",
                last_state,
                _RECONNECT_TIMEOUT_S,
            )
        now = time.monotonic()
        if now >= deadline:
            raise RuntimeError(
                "could not verify a fresh DB connection after swap within "
                f"{_RECONNECT_TIMEOUT_S:.0f}s (last fd state: {last_state}); "
                "refusing to serve stale data"
            )
        time.sleep(min(delay, max(0.0, deadline - now)))
        delay = min(delay * 2, _RECONNECT_BACKOFF_MAX_S)


def get_connection():
    """Return the singleton read-only DuckDB connection, reopening after a swap."""
    global _root_conn, _conn_version
    if duckdb is None:
        raise RuntimeError("duckdb package is not installed")
    current = _file_version()
    conn = _root_conn
    if conn is not None and _conn_version is not None and _is_stale(current):
        conn = None  # stale handle: the file behind it was replaced
    if conn is None:
        with _conn_lock:
            current = _file_version()
            conn = _root_conn
            if conn is not None and _conn_version is not None and _is_stale(current):
                conn = None
            if conn is None:
                conn, opened_version = _connect_fresh()
                _root_conn = conn
                _conn_version = opened_version
    return conn


def close_connection() -> None:
    """Close the singleton DuckDB connection if open."""
    global _root_conn, _conn_version
    with _conn_lock:
        if _root_conn is not None:
            try:
                _root_conn.close()
            finally:
                _root_conn = None
                _conn_version = None
                gc.collect()


def get_data_version() -> str:
    """Return a cheap fingerprint of the DuckDB file (ino:mtime_ns:size).

    The inode is included so a swap (``mv`` of a fresh build over the live
    file) changes the version even when the new file happens to share the old
    mtime/size. Cache keys derived from this version therefore invalidate
    without the API being restarted. Returns ``"missing"`` when the file cannot
    be stat'ed so tests and deployments without a database never raise.
    """
    try:
        st = os.stat(DUCKDB_PATH)
    except OSError:
        return "missing"
    return f"{st.st_ino}:{st.st_mtime_ns}:{st.st_size}"


def execute_query(
    query: str,
    params: Sequence[Any] = (),
    timeout_ms: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """Execute a parameterized read-only query on a fresh cursor with timeout protection."""
    effective_timeout = STATEMENT_TIMEOUT_MS if timeout_ms is None else timeout_ms
    conn = get_connection()
    cur = conn.cursor()
    cur_lock = threading.Lock()
    finished = False
    timed_out = threading.Event()
    timer: Optional[threading.Timer] = None

    def _interrupt() -> None:
        with cur_lock:
            if finished:
                return
            timed_out.set()
            try:
                cur.interrupt()
            except Exception:
                pass

    try:
        if effective_timeout and effective_timeout > 0:
            timer = threading.Timer(effective_timeout / 1000.0, _interrupt)
            timer.daemon = True
            timer.start()
        if params:
            cur.execute(query, list(params))
        else:
            cur.execute(query)
        rows = cur.fetchall()
        cols = [desc[0] for desc in (cur.description or ())]
        return [dict(zip(cols, row)) for row in rows]
    except Exception as exc:
        if duckdb is not None and isinstance(exc, duckdb.InterruptException) and timed_out.is_set():
            raise QueryTimeoutError(f"Query exceeded {effective_timeout}ms timeout") from exc
        raise
    finally:
        if timer is not None:
            timer.cancel()
        with cur_lock:
            finished = True
            try:
                cur.close()
            except Exception:
                pass
