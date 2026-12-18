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
# Reconnect attempts after a swap. DuckDB's Python module keeps its own instance
# cache keyed by path, and it hands back the still-alive old instance while any
# cursor (child connection) references it; dropping our reference and collecting
# garbage is what lets the cache release the old instance.
_RECONNECT_ATTEMPTS = 5
_RECONNECT_BACKOFF_S = 0.05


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
    """Whether this process holds a DuckDB fd on the live file.

    Returns ``"live"`` when a descriptor points at the current path,
    ``"deleted"`` when the only descriptor we hold is the unlinked inode from
    before the swap, and ``"unknown"`` when /proc cannot be inspected or nothing
    is open yet. A live fd wins over a deleted one: an in-flight cursor may keep
    the old inode open while a fresh connection already reads the new file.
    """
    real = os.path.realpath(DUCKDB_PATH)
    try:
        fds = os.listdir("/proc/self/fd")
    except OSError:
        return "unknown"
    saw_deleted = False
    for fd in fds:
        try:
            target = os.readlink(f"/proc/self/fd/{fd}")
        except OSError:
            continue
        if target == real:
            return "live"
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


def _connect_fresh(current: Optional[tuple]):
    """Open the swapped-in file, defeating DuckDB's Python instance cache.

    Caller must hold ``_conn_lock``. Each attempt drops our reference and runs a
    collection first: only when nothing references the old instance does the
    cache release it, and only then does ``duckdb.connect()`` actually open the
    new inode. The fd check tells us which case we got; when the cache still
    hands back the stale instance we retry briefly, because an in-flight cursor
    may still be finishing on the old handle.
    """
    delay = _RECONNECT_BACKOFF_S
    for attempt in range(1, _RECONNECT_ATTEMPTS + 1):
        _drop_root_conn_reference()
        conn = duckdb.connect(DUCKDB_PATH, read_only=True)
        state = _open_fd_state()
        if state != "deleted":
            try:
                _apply_settings(conn)
            except Exception:
                conn.close()
                raise
            if attempt > 1:
                logger.info("Reopened DuckDB on the swapped-in file after %d attempt(s)", attempt)
            return conn
        # The cache returned the still-alive old instance (fd stays on the
        # unlinked inode). Do not close it: in-flight cursors are using it.
        logger.warning(
            "DuckDB instance cache still returns the replaced file (attempt %d/%d); retrying",
            attempt,
            _RECONNECT_ATTEMPTS,
        )
        del conn
        gc.collect()
        if attempt < _RECONNECT_ATTEMPTS:
            time.sleep(delay)
            delay = min(delay * 2, 0.5)
    raise RuntimeError(
        "DuckDB reopened on the unlinked pre-swap file after "
        f"{_RECONNECT_ATTEMPTS} attempts; refusing to serve stale data"
    )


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
                conn = _connect_fresh(current)
                _root_conn = conn
                _conn_version = current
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
