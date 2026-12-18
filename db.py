"""Shared read-only DuckDB connection and query execution helpers."""

import os
import re
import threading
from typing import Any, Dict, List, Optional, Sequence

try:
    import duckdb
except ModuleNotFoundError:  # Allow host-side tests that monkeypatch run_query
    duckdb = None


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
                # Deliberately not closed: in-flight queries on other cursors may
                # still hold the old handle. Dropping the reference lets the GC
                # release it once the last query finishes.
                conn = None
            if conn is None:
                conn = duckdb.connect(DUCKDB_PATH, read_only=True)
                try:
                    conn.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
                    conn.execute(f"SET threads = {DUCKDB_THREADS}")
                except Exception:
                    conn.close()
                    raise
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


def get_data_version() -> str:
    """Return a cheap fingerprint of the DuckDB file (mtime_ns:size).

    Returns ``"missing"`` when the file cannot be stat'ed so tests and
    deployments without a database never raise.
    """
    try:
        st = os.stat(DUCKDB_PATH)
    except OSError:
        return "missing"
    return f"{st.st_mtime_ns}:{st.st_size}"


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
