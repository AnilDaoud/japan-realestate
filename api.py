"""
Japan Real Estate Analytics - FastAPI Backend
==============================================
REST API and Streamable HTTP MCP server for Japanese real estate transaction data.

Run: uvicorn api:app --reload --port 8000
"""

from contextlib import asynccontextmanager
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import threading
import time
from datetime import datetime
from typing import Annotated, Any, Callable, Dict, List, Literal, Optional

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.datastructures import MutableHeaders
from starlette.middleware.gzip import GZipMiddleware

from api_security import (
    add_rate_limit_middleware,
    logger,
    resolve_route_path,
    setup_logging,
)
from dashboard_api import _PREF_CODE_RE, _escape_like, _validate_pref, create_dashboard_router
from db import (
    SCHEMA_ERRORS,
    QueryTimeoutError,
    close_connection,
    execute_query,
    get_connection,
    get_data_version,
)
import http_cache
from mcp_server import TOOLS, handle_jsonrpc_message
from snapshot_utils import (
    CONDO_PROPERTY_TYPE,
    MAX_SNAPSHOT_MUNICIPALITIES,
    SNAPSHOT_DISTRICT_LIMIT_DEFAULT,
    SNAPSHOT_DISTRICT_LIMIT_MAX,
    SNAPSHOT_LOW_SAMPLE_COUNT,
    build_snapshot_district_query,
    build_snapshot_overall_query,
    build_snapshot_segment_query,
    build_snapshot_size_band_query,
    empty_snapshot_municipality,
    parse_municipality_codes,
)

# =============================================================================
# LIFESPAN
# =============================================================================

setup_logging()

_WARMUP_PATHS = (
    "/dashboard/bootstrap",
    "/prefectures",
    "/property-types",
    "/structures",
    "/floor-plans",
    "/year-range",
    "/building-year-range",
    "/stats",
    "/stats/summary",
)


def _warm_reference_caches(port: int, attempts: int = 30, delay: float = 1.0) -> None:
    """Prefetch the cheap reference endpoints after a restart / DB swap.

    The API is restarted briefly around every ingest, which leaves both the
    HTTP cache and the in-process TTL cache cold: the first browser then pays
    for them serially. This runs off the event loop in a daemon thread and
    retries until uvicorn is actually accepting connections.
    """
    import urllib.error
    import urllib.request

    for _ in range(attempts):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2).read()
            break
        except (urllib.error.URLError, OSError):
            time.sleep(delay)
    else:
        logger.info("Cache warmup skipped: API did not become ready in time")
        return

    started = time.time()
    for path in _WARMUP_PATHS:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=30) as resp:
                resp.read()
        except Exception:  # never let warmup failures affect the server
            logger.warning("Cache warmup failed for %s", path)
    logger.info("Cache warmup finished in %.2fs", time.time() - started)


_WARMUP_DEFAULT_PORT = 8000


def _run_warmup(port: int) -> None:
    """Thread entry point: warm-up failures must never escape the thread."""
    try:
        _warm_reference_caches(port)
    except Exception:  # pragma: no cover - defensive; warmup is best-effort
        logger.exception("Cache warmup thread failed")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # Connection is opened lazily on first DB access so unit tests that monkeypatch
    # run_query never attempt to open a real DuckDB file at startup.
    if os.environ.get("API_WARMUP_DISABLED", "").lower() not in {"1", "true", "yes"}:
        # A malformed API_WARMUP_PORT disables warm-up instead of failing startup.
        raw_port = os.environ.get("API_WARMUP_PORT", str(_WARMUP_DEFAULT_PORT))
        try:
            warmup_port = int(raw_port)
        except (TypeError, ValueError):
            logger.warning(
                "Cache warmup disabled: invalid API_WARMUP_PORT=%r", raw_port
            )
        else:
            threading.Thread(
                target=_run_warmup,
                args=(warmup_port,),
                name="cache-warmup",
                daemon=True,
            ).start()
    yield
    close_connection()


app = FastAPI(
    title="Japan Real Estate Analytics API",
    description=(
        "REST API and MCP server for exploring Japanese real estate transaction "
        "data (public, no authentication required)"
    ),
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

# The HTTP response cache must be the INNERMOST middleware (registered first, since
# Starlette builds the stack in reverse registration order). Rate limiting has to run
# outside it so cache hits still count against the limit, and CORS must run outside
# rate limiting so 429 responses still carry Access-Control-Allow-Origin / Vary.
http_cache.install(app)

add_rate_limit_middleware(app)
logger.info("Rate limiting middleware enabled")

allowed_origins = os.getenv("CORS_ORIGINS", "*").split(",")
app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=[
        "X-RateLimit-Limit",
        "X-RateLimit-Remaining",
        "X-RateLimit-Reset",
        "Retry-After",
        "X-Cache",
        "ETag",
    ],
)


# Content-Security-Policy profiles, selected per route path.
CSP_WEB = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data:; "
    "font-src 'self'; "
    "connect-src 'self'; "
    "object-src 'none'; "
    "base-uri 'self'; "
    "form-action 'self'; "
    "frame-ancestors 'self'"
)
CSP_DOCS = (
    "default-src 'self'; "
    "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
    "style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://fonts.googleapis.com; "
    "img-src 'self' data: https://fastapi.tiangolo.com https://cdn.redoc.ly; "
    "font-src 'self' https://fonts.gstatic.com; "
    "worker-src blob:; "
    "connect-src 'self'; "
    "frame-ancestors 'self'"
)
CSP_API = "default-src 'none'; frame-ancestors 'none'"

_STATIC_CACHE_CONTROL_PATHS = ("/v2/vendor/", "/v2/assets/")
_CACHE_CONTROL_EXEMPT = frozenset({"/health", "/docs", "/redoc", "/openapi.json"})
_SECURITY_HEADERS = (
    ("X-Content-Type-Options", "nosniff"),
    ("Referrer-Policy", "strict-origin-when-cross-origin"),
    ("X-Frame-Options", "SAMEORIGIN"),
    ("Permissions-Policy", "camera=(), microphone=(), geolocation=()"),
)


def _csp_for(route_path: str) -> str:
    if route_path == "/docs" or route_path.startswith("/docs/"):
        return CSP_DOCS
    if route_path == "/redoc" or route_path.startswith("/redoc/"):
        return CSP_DOCS
    if route_path == "/v2" or route_path.startswith("/v2/"):
        return CSP_WEB
    return CSP_API


class HeaderMiddleware:
    """Pure-ASGI cache-control + security-header middleware.

    The two header layers used to be separate ``@app.middleware("http")``
    (BaseHTTPMiddleware) functions, each costing a task hop and its own
    ``resolve_route_path`` call -- including for StaticFiles responses that run
    through the whole stack. Doing both in one raw ASGI wrapper resolves the
    route path once and mutates the outgoing ``http.response.start`` message in
    place, with no extra task.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        # Resolve route_path BEFORE the app runs because Starlette Mount mutates
        # scope["root_path"] deeper in the stack.
        request = Request(scope)
        route_path = resolve_route_path(request)
        method = scope.get("method", "")
        is_static = route_path.startswith(_STATIC_CACHE_CONTROL_PATHS)

        async def send_with_headers(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(raw=message.setdefault("headers", []))
                for name, value in _SECURITY_HEADERS:
                    if name not in headers:
                        headers[name] = value
                if "Content-Security-Policy" not in headers:
                    headers["Content-Security-Policy"] = _csp_for(route_path)
                if method in ("GET", "HEAD") and message["status"] == 200:
                    if is_static:
                        headers["Cache-Control"] = "public, max-age=86400"
                    elif route_path == "/v2" or route_path.startswith("/v2/"):
                        headers["Cache-Control"] = "no-cache"
                    elif route_path not in _CACHE_CONTROL_EXEMPT and "cache-control" not in headers:
                        headers["Cache-Control"] = "public, max-age=0, must-revalidate"
            await send(message)

        await self.app(scope, receive, send_with_headers)


app.add_middleware(HeaderMiddleware)

# GZip must be OUTERMOST (registered last): it then compresses the final bytes
# after http_cache has stored the identity-encoded body and computed the ETag over
# it, so cached entries are never double-compressed and conditional GETs still
# match. 304s carry no body and pass through untouched.
app.add_middleware(GZipMiddleware, minimum_size=1024)


# =============================================================================
# CONSTANTS & TTL CACHE
# =============================================================================

TSUBO_TO_M2 = 3.30579
M2_TO_TSUBO = 1 / TSUBO_TO_M2

# Query-parameter annotations shared by every filter-bearing endpoint.
FiniteOptFloat = Annotated[Optional[float], Query(allow_inf_nan=False)]
YearInt = Annotated[Optional[int], Query(ge=1900, le=2100)]

MAX_CSV_LIST_ITEMS = 50
_MUNI_CODE_PATTERN = r"\d{5}"
_MUNI_CODE_FULL_RE = re.compile(rf"^{_MUNI_CODE_PATTERN}$")
# CSV caps mirror build_filter_conditions: at most MAX_CSV_LIST_ITEMS codes.
_MUNI_CODE_CSV_PATTERN = (
    rf"^{_MUNI_CODE_PATTERN}(\s*,\s*{_MUNI_CODE_PATTERN}){{0,{MAX_CSV_LIST_ITEMS - 1}}}$"
)
_SNAPSHOT_MUNI_CODE_CSV_PATTERN = (
    rf"^{_MUNI_CODE_PATTERN}(\s*,\s*{_MUNI_CODE_PATTERN})"
    rf"{{0,{MAX_SNAPSHOT_MUNICIPALITIES - 1}}}$"
)
MAX_MCP_BODY_BYTES = 64 * 1024

REFERENCE_CACHE_TTL = 3600
_MAX_CACHE_ENTRIES = 512
_cache_lock = threading.Lock()
_ttl_cache: Dict[str, tuple[float, Any]] = {}
# Per-key single-flight locks for _cached (see the docstring there).
_key_locks: Dict[str, threading.Lock] = {}


def _cached(key: str, loader: Callable[[], Any], ttl: int = REFERENCE_CACHE_TTL) -> Any:
    key = f"{get_data_version()}|{key}"
    now = time.time()
    with _cache_lock:
        entry = _ttl_cache.get(key)
        if entry is not None and (now - entry[0]) < ttl:
            return entry[1]
        loader_lock = _key_locks.setdefault(key, threading.Lock())
    # Single-flight per key: after a restart the reference caches are cold and
    # several tabs/requests race to run the same expensive loader; only the
    # first one executes it, the rest block here and hit the cache below.
    with loader_lock:
        now = time.time()
        with _cache_lock:
            entry = _ttl_cache.get(key)
            if entry is not None and (now - entry[0]) < ttl:
                return entry[1]
        value = loader()
        now_store = time.time()
        with _cache_lock:
            # Evict expired keys and bound total entries to prevent unbounded growth
            expired = [k for k, (ts, _) in _ttl_cache.items() if (now_store - ts) >= ttl]
            for k in expired:
                del _ttl_cache[k]
            if key not in _ttl_cache and len(_ttl_cache) >= _MAX_CACHE_ENTRIES:
                oldest_key = min(_ttl_cache, key=lambda k: _ttl_cache[k][0])
                del _ttl_cache[oldest_key]
                expired.append(oldest_key)
            _ttl_cache[key] = (now_store, value)
            # Keep the per-key single-flight lock dict bounded alongside the cache:
            # drop locks for keys that are no longer cached. Skipping acquired locks
            # means we never yank a lock out from under an in-flight loader; a lock
            # that is currently held is re-examined on a later eviction pass.
            for k in expired:
                if k == key:
                    continue
                lock = _key_locks.get(k)
                if lock is not None and not lock.locked():
                    del _key_locks[k]
        return value


def clear_api_cache() -> None:
    """Clear in-process TTL cache (useful in tests)."""
    with _cache_lock:
        _ttl_cache.clear()
        _key_locks.clear()
    http_cache.clear()


# =============================================================================
# FILTER HELPERS
# =============================================================================

_QUALITY_CONDITIONS = [
    "unit_price IS NOT NULL",
    "unit_price > 0",
    "unit_price < 50000000",
    "area_m2 IS NOT NULL",
    "area_m2 > 0",
    "area_m2 NOT IN (9999, 8888)",
    "trade_price IS NOT NULL",
    "trade_price >= 1000",
]


def quality_conditions(table_alias: str = "") -> List[str]:
    """Return shared data-quality SQL guards matching the dashboard defaults."""
    return [f"{table_alias}{cond}" for cond in _QUALITY_CONDITIONS]


def parse_csv_values(
    value: Optional[str], valid_values: Optional[List[str]] = None
) -> Optional[List[str]]:
    """Parse a comma-separated parameter into a list of trimmed, non-empty values.

    When ``valid_values`` is provided, greedily matches the longest valid label
    span so labels containing commas (e.g. ``"Pre-owned Condominiums, etc."``)
    stay intact.
    """
    if value is None:
        return None
    stripped = value.strip()
    if not valid_values:
        values = [item.strip() for item in value.split(",")]
        values = [item for item in values if item]
        return values or None
    if stripped in valid_values:
        return [stripped]

    valid_sorted = sorted(valid_values, key=len, reverse=True)
    values: List[str] = []
    remaining = stripped
    while remaining:
        remaining = remaining.strip()
        if not remaining:
            break
        matched = False
        for label in valid_sorted:
            if remaining.startswith(label):
                after = remaining[len(label):]
                if after and not after.startswith(","):
                    continue
                values.append(label)
                remaining = after[1:] if after.startswith(",") else after
                matched = True
                break
        if not matched:
            token, _, rest = remaining.partition(",")
            token = token.strip()
            if token:
                values.append(token)
            remaining = rest
    return values or None


def build_filter_conditions(
    prefecture_code: Optional[str] = None,
    municipality_codes: Optional[str] = None,
    districts: Optional[str] = None,
    property_types: Optional[str] = None,
    structures: Optional[str] = None,
    floor_plans: Optional[str] = None,
    year_min: Optional[int] = None,
    year_max: Optional[int] = None,
    price_min: Optional[float] = None,
    price_max: Optional[float] = None,
    area_min: Optional[float] = None,
    area_max: Optional[float] = None,
    building_year_min: Optional[int] = None,
    building_year_max: Optional[int] = None,
    unit_price_min: Optional[float] = None,
    unit_price_max: Optional[float] = None,
    table_alias: str = "",
) -> tuple:
    """Build shared WHERE conditions and params using direct indexed comparisons."""
    conditions: List[str] = []
    params: List[Any] = []

    def col(name: str) -> str:
        return f"{table_alias}{name}"

    if prefecture_code:
        prefecture_code = _validate_pref(prefecture_code)
        conditions.append(f"{col('prefecture_code')} = ?")
        params.append(prefecture_code)

    for value, column in (
        (municipality_codes, "municipality_code"),
        (districts, "district_name"),
        (property_types, "property_type_raw"),
        (structures, "structure"),
        (floor_plans, "floor_plan"),
    ):
        valid_values = get_property_types() if (column == "property_type_raw" and value) else None
        parsed = parse_csv_values(value, valid_values)
        if parsed:
            if len(parsed) > MAX_CSV_LIST_ITEMS:
                raise HTTPException(
                    status_code=400,
                    detail=f"Too many values for {column} (max {MAX_CSV_LIST_ITEMS})",
                )
            if column == "municipality_code":
                invalid = [c for c in parsed if not _MUNI_CODE_FULL_RE.fullmatch(c)]
                if invalid:
                    raise HTTPException(
                        status_code=400,
                        detail="Invalid municipality_codes (expected 5-digit codes)",
                    )
            placeholders = ",".join(["?"] * len(parsed))
            conditions.append(f"{col(column)} IN ({placeholders})")
            params.extend(parsed)

    for value, column, operator in (
        (year_min, "transaction_year", ">="),
        (year_max, "transaction_year", "<="),
        (price_min, "trade_price", ">="),
        (price_max, "trade_price", "<="),
        (area_min, "area_m2", ">="),
        (area_max, "area_m2", "<="),
        (building_year_min, "building_year", ">="),
        (building_year_max, "building_year", "<="),
        (unit_price_min, "unit_price", ">="),
        (unit_price_max, "unit_price", "<="),
    ):
        if value is not None:
            conditions.append(f"{col(column)} {operator} ?")
            params.append(value)

    return conditions, params


def build_where_clause(conditions: List[str]) -> str:
    return " WHERE " + " AND ".join(conditions) if conditions else ""


# =============================================================================
# DATABASE HELPERS
# =============================================================================

def get_db_connection():
    """Return a read-only DuckDB cursor (prefer run_query for timed execution)."""
    return get_connection().cursor()


def run_query(
    query: str,
    params: tuple = (),
    reraise_schema_errors: bool = False,
) -> List[Dict[str, Any]]:
    """Execute a query via DuckDB and return results as list of dicts."""
    try:
        return execute_query(query, params)
    except QueryTimeoutError:
        logger.exception("Database query timed out")
        raise HTTPException(status_code=504, detail="Query timed out")
    except SCHEMA_ERRORS:
        if reraise_schema_errors:
            raise
        logger.exception("Database schema error")
        raise HTTPException(status_code=500, detail="Database error")
    except HTTPException:
        raise
    except Exception:
        logger.exception("Database query failed")
        raise HTTPException(status_code=500, detail="Database error")


# =============================================================================
# REFERENCE DATA ENDPOINTS
# =============================================================================

@app.get("/prefectures")
def get_prefectures():
    """Get all prefectures."""
    def _load():
        return run_query(
            """
            SELECT code as prefecture_code, name_en as prefecture_name
            FROM prefectures
            ORDER BY name_en
            """
        )
    return _cached("prefectures", _load)


@app.get("/municipalities")
def get_municipalities(prefecture_code: str):
    """Get municipalities for a prefecture."""
    pref = _validate_pref(prefecture_code)
    if pref is None:
        raise HTTPException(status_code=400, detail="Invalid prefecture_code (expected 2 digits, e.g. '13')")

    def _load():
        return run_query(
            """
            SELECT code as municipality_code,
                   COALESCE(name_en, name_ja) as municipality_name,
                   prefecture_code
            FROM municipalities
            WHERE prefecture_code = ?
            ORDER BY municipality_name
            """,
            (pref,),
        )
    return _cached(f"municipalities:{pref}", _load)


@app.get("/districts")
def get_districts(municipality_codes: str):
    """Get districts for municipalities (comma-separated codes)."""
    raw_codes = [c.strip() for c in municipality_codes.split(",") if c.strip()]
    if not raw_codes:
        raise HTTPException(status_code=400, detail="municipality_codes is required")
    if len(raw_codes) > 50 or any(not re.fullmatch(r"\d{5}", c) for c in raw_codes):
        raise HTTPException(status_code=400, detail="Invalid municipality_codes (expected 5-digit codes)")
    codes = tuple(sorted(set(raw_codes)))
    cache_key = f"districts:{','.join(codes)}"

    def _load():
        placeholders = ",".join(["?"] * len(codes))
        try:
            return run_query(
                f"""
                SELECT DISTINCT d.district_name as district_name,
                       d.municipality_code,
                       COALESCE(m.name_en, m.name_ja) as municipality_name
                FROM mv_district_options d
                JOIN municipalities m ON m.code = d.municipality_code
                WHERE d.municipality_code IN ({placeholders})
                ORDER BY district_name
                """,
                codes,
                reraise_schema_errors=True,
            )
        except SCHEMA_ERRORS:
            logger.warning("mv_district_options unavailable; falling back to transactions")
        query = f"""
        SELECT DISTINCT t.district_name as district_name,
               t.municipality_code,
               COALESCE(m.name_en, m.name_ja) as municipality_name
        FROM transactions t
        JOIN municipalities m ON m.code = t.municipality_code
        WHERE t.municipality_code IN ({placeholders})
          AND t.district_name IS NOT NULL
          AND t.district_name != ''
        ORDER BY district_name
        """
        return run_query(query, codes)

    return _cached(cache_key, _load)


def _get_filter_option_values(filter_type: str, fallback_column: str) -> List[str]:
    def _load():
        try:
            rows = run_query(
                "SELECT name FROM mv_filter_options WHERE filter_type = ? AND name IS NOT NULL AND name != '' ORDER BY name",
                (filter_type,),
                reraise_schema_errors=True,
            )
            if rows:
                return [r["name"] for r in rows]
        except SCHEMA_ERRORS:
            logger.warning("mv_filter_options unavailable for %s; falling back to transactions", filter_type)
        rows = run_query(
            f"""
            SELECT DISTINCT {fallback_column} as val
            FROM transactions
            WHERE {fallback_column} IS NOT NULL AND {fallback_column} != ''
            ORDER BY val
            """
        )
        return [r["val"] for r in rows if r["val"]]
    return _cached(f"filter_option:{filter_type}", _load)


@app.get("/property-types")
def get_property_types():
    """Get all property types (cached, backed by mv_filter_options)."""
    return _get_filter_option_values("property_type", "property_type_raw")


@app.get("/structures")
def get_structures():
    """Get all building structure types (cached, backed by mv_filter_options)."""
    return _get_filter_option_values("structure", "structure")


@app.get("/floor-plans")
def get_floor_plans():
    """Get all floor plan types (cached, backed by mv_filter_options)."""
    return _get_filter_option_values("floor_plan", "floor_plan")


@app.get("/year-range")
def get_year_range():
    """Get min/max transaction years (cached, backed by mv_year_ranges)."""
    def _load():
        try:
            rows = run_query(
                "SELECT min_transaction_year as min_year, max_transaction_year as max_year FROM mv_year_ranges",
                reraise_schema_errors=True,
            )
            if rows and rows[0].get("min_year") is not None:
                return rows[0]
        except SCHEMA_ERRORS:
            logger.warning("mv_year_ranges unavailable; falling back to transactions")
        rows = run_query(
            "SELECT MIN(transaction_year) as min_year, MAX(transaction_year) as max_year FROM transactions"
        )
        return rows[0] if rows else {"min_year": None, "max_year": None}
    return _cached("year_range", _load)


@app.get("/building-year-range")
def get_building_year_range():
    """Get min/max building years (cached, backed by mv_year_ranges)."""
    def _load():
        try:
            rows = run_query(
                "SELECT min_building_year as min_year, max_building_year as max_year FROM mv_year_ranges",
                reraise_schema_errors=True,
            )
            if rows and rows[0].get("min_year") is not None:
                return rows[0]
        except SCHEMA_ERRORS:
            logger.warning("mv_year_ranges unavailable; falling back to transactions")
        rows = run_query(
            """
            SELECT MIN(building_year) as min_year, MAX(building_year) as max_year
            FROM transactions
            WHERE building_year IS NOT NULL AND building_year > 1900
            """
        )
        return rows[0] if rows else {"min_year": None, "max_year": None}
    return _cached("building_year_range", _load)


# =============================================================================
# STATISTICS ENDPOINTS
# =============================================================================

@app.get("/stats")
def get_db_stats():
    """Get database statistics by year and quarter."""
    def _load():
        try:
            rows = run_query(
                """
                SELECT transaction_year, transaction_quarter, count
                FROM mv_quarterly_counts
                ORDER BY transaction_year DESC, transaction_quarter DESC NULLS LAST
                """,
                reraise_schema_errors=True,
            )
            if rows:
                return rows
        except SCHEMA_ERRORS:
            logger.warning("mv_quarterly_counts unavailable; falling back to transactions")
        return run_query(
            """
            SELECT transaction_year, transaction_quarter, COUNT(*) as count
            FROM transactions
            GROUP BY transaction_year, transaction_quarter
            ORDER BY transaction_year DESC, transaction_quarter DESC NULLS LAST
            """
        )
    return _cached("stats", _load)


@app.get("/stats/summary")
def get_stats_summary():
    """Get overall database statistics."""
    def _load():
        try:
            rows = run_query(
                """
                SELECT total_records, prefectures, municipalities, districts,
                       earliest_year, latest_year, earliest_quarter, latest_quarter
                FROM mv_db_summary
                """,
                reraise_schema_errors=True,
            )
            if rows and rows[0].get("total_records"):
                return rows[0]
        except SCHEMA_ERRORS:
            logger.warning("mv_db_summary unavailable; falling back to transactions")
        rows = run_query(
            """
            SELECT
                COUNT(*) as total_records,
                COUNT(DISTINCT prefecture_code) as prefectures,
                COUNT(DISTINCT municipality_code) as municipalities,
                COUNT(DISTINCT NULLIF(district_name, '')) as districts,
                MIN(transaction_year) as earliest_year,
                MAX(transaction_year) as latest_year,
                CAST(MIN(transaction_year * 10 + transaction_quarter) % 10 AS INTEGER) as earliest_quarter,
                CAST(MAX(transaction_year * 10 + transaction_quarter) % 10 AS INTEGER) as latest_quarter
            FROM transactions
            """
        )
        return rows[0] if rows else {}
    return _cached("stats_summary", _load)


# =============================================================================
# TRANSACTION QUERY ENDPOINTS
# =============================================================================

@app.get("/transactions")
def get_transactions(
    prefecture_code: Optional[str] = None,
    municipality_codes: Optional[str] = None,
    districts: Optional[str] = None,
    property_types: Optional[str] = None,
    structures: Optional[str] = None,
    floor_plans: Optional[str] = None,
    year_min: YearInt = None,
    year_max: YearInt = None,
    price_min: FiniteOptFloat = None,
    price_max: FiniteOptFloat = None,
    area_min: FiniteOptFloat = None,
    area_max: FiniteOptFloat = None,
    building_year_min: YearInt = None,
    building_year_max: YearInt = None,
    unit_price_min: FiniteOptFloat = None,
    unit_price_max: FiniteOptFloat = None,
    limit: Annotated[int, Query(ge=1, le=10000)] = 1000,
    offset: Annotated[int, Query(ge=0, le=100000)] = 0,
):
    """Query transactions with flexible filters."""
    limit = max(1, min(limit, 10000))
    offset = max(0, offset)

    conditions, params = build_filter_conditions(
        prefecture_code=prefecture_code,
        municipality_codes=municipality_codes,
        districts=districts,
        property_types=property_types,
        structures=structures,
        floor_plans=floor_plans,
        year_min=year_min,
        year_max=year_max,
        price_min=price_min,
        price_max=price_max,
        area_min=area_min,
        area_max=area_max,
        building_year_min=building_year_min,
        building_year_max=building_year_max,
        unit_price_min=unit_price_min,
        unit_price_max=unit_price_max,
    )

    where_clause = build_where_clause(conditions)

    query = f"""
    SELECT *
    FROM transactions
    {where_clause}
    ORDER BY transaction_year DESC, transaction_quarter DESC, id DESC
    LIMIT ? OFFSET ?
    """
    params.extend([limit, offset])

    results = run_query(query, tuple(params))
    return {"count": len(results), "data": results, "limit": limit, "offset": offset}


# =============================================================================
# PRICE ANALYSIS ENDPOINTS
# =============================================================================

@app.get("/price-trends")
def get_price_trends(
    prefecture_code: Optional[str] = None,
    municipality_codes: Optional[str] = None,
    districts: Optional[str] = None,
    property_types: Optional[str] = None,
    structures: Optional[str] = None,
    floor_plans: Optional[str] = None,
    year_min: YearInt = None,
    year_max: YearInt = None,
    price_min: FiniteOptFloat = None,
    price_max: FiniteOptFloat = None,
    area_min: FiniteOptFloat = None,
    area_max: FiniteOptFloat = None,
    building_year_min: YearInt = None,
    building_year_max: YearInt = None,
    unit_price_min: FiniteOptFloat = None,
    unit_price_max: FiniteOptFloat = None,
    frequency: Annotated[str, Query(pattern="^(Quarterly|Yearly)$")] = "Quarterly",
):
    """Get historical price trends."""
    if (
        frequency == "Quarterly"
        and prefecture_code
        and not any(
            v is not None
            for v in (
                districts,
                structures,
                floor_plans,
                price_min,
                price_max,
                area_min,
                area_max,
                building_year_min,
                building_year_max,
                unit_price_min,
                unit_price_max,
            )
        )
    ):
        munis = parse_csv_values(municipality_codes)
        props = parse_csv_values(property_types, get_property_types()) if property_types else None
        mv_conds: List[str] = ["prefecture_code = ?"]
        mv_params: List[Any] = [prefecture_code]
        if year_min is not None:
            mv_conds.append("transaction_year >= ?")
            mv_params.append(year_min)
        if year_max is not None:
            mv_conds.append("transaction_year <= ?")
            mv_params.append(year_max)

        try:
            if munis and len(munis) == 1 and props and len(props) == 1:
                mv_conds.extend(["municipality_code = ?", "property_type_raw = ?"])
                mv_params.extend([munis[0], props[0]])
                return run_query(
                    f"""
                    SELECT
                        transaction_year,
                        transaction_quarter,
                        transaction_count as volume,
                        avg_price,
                        median_price,
                        avg_price_m2 as avg_unit_price,
                        median_price_m2 as median_unit_price
                    FROM mv_price_trends
                    WHERE {" AND ".join(mv_conds)}
                    ORDER BY transaction_year DESC, transaction_quarter DESC
                    """,
                    tuple(mv_params),
                    reraise_schema_errors=True,
                )
            if not munis and (not props or len(props) == 1):
                if not props:
                    mv_conds.append("is_all_types = TRUE")
                else:
                    mv_conds.extend(["is_all_types = FALSE", "property_type_raw = ?"])
                    mv_params.append(props[0])
                return run_query(
                    f"""
                    SELECT
                        transaction_year,
                        transaction_quarter,
                        transaction_count as volume,
                        avg_price,
                        median_price,
                        avg_price_m2 as avg_unit_price,
                        median_price_m2 as median_unit_price
                    FROM mv_prefecture_trends
                    WHERE {" AND ".join(mv_conds)}
                    ORDER BY transaction_year DESC, transaction_quarter DESC
                    """,
                    tuple(mv_params),
                    reraise_schema_errors=True,
                )
        except SCHEMA_ERRORS:
            logger.warning("MV fast path unavailable in /price-trends; falling back to transactions")

    conditions, params = build_filter_conditions(
        prefecture_code=prefecture_code,
        municipality_codes=municipality_codes,
        districts=districts,
        property_types=property_types,
        structures=structures,
        floor_plans=floor_plans,
        year_min=year_min,
        year_max=year_max,
        price_min=price_min,
        price_max=price_max,
        area_min=area_min,
        area_max=area_max,
        building_year_min=building_year_min,
        building_year_max=building_year_max,
        unit_price_min=unit_price_min,
        unit_price_max=unit_price_max,
    )
    conditions.extend(quality_conditions())
    where_clause = build_where_clause(conditions)

    if frequency == "Quarterly":
        group_by = "transaction_year, transaction_quarter"
        order_by = "transaction_year DESC, transaction_quarter DESC"
        quarter_select = "transaction_quarter"
    else:
        group_by = "transaction_year"
        order_by = "transaction_year DESC"
        quarter_select = "NULL as transaction_quarter"

    query = f"""
    SELECT
        transaction_year,
        {quarter_select},
        COUNT(*) as volume,
        AVG(trade_price) as avg_price,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trade_price) as median_price,
        AVG(unit_price) as avg_unit_price,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price) as median_unit_price
    FROM transactions
    {where_clause}
    GROUP BY {group_by}
    ORDER BY {order_by}
    """

    return run_query(query, tuple(params))


@app.get("/median-price")
def get_median_price(
    prefecture_code: Optional[str] = None,
    municipality_codes: Optional[str] = None,
    districts: Optional[str] = None,
    property_types: Optional[str] = None,
    structures: Optional[str] = None,
    floor_plans: Optional[str] = None,
    year_min: YearInt = None,
    year_max: YearInt = None,
    price_min: FiniteOptFloat = None,
    price_max: FiniteOptFloat = None,
    area_min: FiniteOptFloat = None,
    area_max: FiniteOptFloat = None,
    building_year_min: YearInt = None,
    building_year_max: YearInt = None,
    unit_price_min: FiniteOptFloat = None,
    unit_price_max: FiniteOptFloat = None,
):
    """Get median price for an area."""
    conditions, params = build_filter_conditions(
        prefecture_code=prefecture_code,
        municipality_codes=municipality_codes,
        districts=districts,
        property_types=property_types,
        structures=structures,
        floor_plans=floor_plans,
        year_min=year_min,
        year_max=year_max,
        price_min=price_min,
        price_max=price_max,
        area_min=area_min,
        area_max=area_max,
        building_year_min=building_year_min,
        building_year_max=building_year_max,
        unit_price_min=unit_price_min,
        unit_price_max=unit_price_max,
    )
    conditions.extend(quality_conditions())
    where_clause = build_where_clause(conditions)

    query = f"""
    SELECT
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trade_price) as median_price,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price) as median_unit_price,
        AVG(trade_price) as avg_price,
        COUNT(*) as transaction_count
    FROM transactions
    {where_clause}
    """

    results = run_query(query, tuple(params))
    return results[0] if results else {}


@app.get("/price-by-district")
def get_price_by_district(
    prefecture_code: Optional[str] = None,
    municipality_codes: Optional[str] = None,
    districts: Optional[str] = None,
    property_types: Optional[str] = None,
    structures: Optional[str] = None,
    floor_plans: Optional[str] = None,
    year_min: YearInt = None,
    year_max: YearInt = None,
    price_min: FiniteOptFloat = None,
    price_max: FiniteOptFloat = None,
    area_min: FiniteOptFloat = None,
    area_max: FiniteOptFloat = None,
    building_year_min: YearInt = None,
    building_year_max: YearInt = None,
    unit_price_min: FiniteOptFloat = None,
    unit_price_max: FiniteOptFloat = None,
    limit: Annotated[int, Query(le=500)] = 50,
):
    """Get median prices grouped by district."""
    limit = max(1, min(limit, 500))

    conditions, params = build_filter_conditions(
        prefecture_code=prefecture_code,
        municipality_codes=municipality_codes,
        districts=districts,
        property_types=property_types,
        structures=structures,
        floor_plans=floor_plans,
        year_min=year_min,
        year_max=year_max,
        price_min=price_min,
        price_max=price_max,
        area_min=area_min,
        area_max=area_max,
        building_year_min=building_year_min,
        building_year_max=building_year_max,
        unit_price_min=unit_price_min,
        unit_price_max=unit_price_max,
        table_alias="t.",
    )
    conditions.extend(quality_conditions("t."))
    where_clause = build_where_clause(conditions)

    query = f"""
    SELECT
        t.district_name,
        COALESCE(m.name_en, m.name_ja) as municipality_name,
        COUNT(*) as transaction_count,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.trade_price) as median_price,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as median_unit_price,
        AVG(t.trade_price) as avg_price
    FROM transactions t
    JOIN municipalities m ON m.code = t.municipality_code
    {where_clause}
    GROUP BY t.district_name, COALESCE(m.name_en, m.name_ja)
    ORDER BY median_price DESC NULLS LAST
    LIMIT ?
    """
    params.append(limit)

    return run_query(query, tuple(params))


_SNAPSHOT_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="area-snapshot")


@app.get("/area-snapshot")
def get_area_snapshot(
    municipality_codes: Optional[str] = None,
    prefecture_code: Optional[str] = None,
    districts: Optional[str] = None,
    property_types: Optional[str] = None,
    structures: Optional[str] = None,
    floor_plans: Optional[str] = None,
    year_min: YearInt = None,
    year_max: YearInt = None,
    price_min: FiniteOptFloat = None,
    price_max: FiniteOptFloat = None,
    area_min: FiniteOptFloat = None,
    area_max: FiniteOptFloat = None,
    building_year_min: YearInt = None,
    building_year_max: YearInt = None,
    unit_price_min: FiniteOptFloat = None,
    unit_price_max: FiniteOptFloat = None,
    district_limit: Annotated[int, Query(le=SNAPSHOT_DISTRICT_LIMIT_MAX)] = SNAPSHOT_DISTRICT_LIMIT_DEFAULT,
):
    """Get a one-stop Area Snapshot for up to 3 municipalities."""
    try:
        codes = parse_municipality_codes(municipality_codes)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    district_limit = max(1, min(district_limit, SNAPSHOT_DISTRICT_LIMIT_MAX))

    conditions, params = build_filter_conditions(
        prefecture_code=prefecture_code,
        districts=districts,
        property_types=property_types,
        structures=structures,
        floor_plans=floor_plans,
        year_min=year_min,
        year_max=year_max,
        price_min=price_min,
        price_max=price_max,
        area_min=area_min,
        area_max=area_max,
        building_year_min=building_year_min,
        building_year_max=building_year_max,
        unit_price_min=unit_price_min,
        unit_price_max=unit_price_max,
        table_alias="t.",
    )
    extra_conditions = conditions or None
    extra_params = params or None

    overall_query, overall_params = build_snapshot_overall_query(
        codes, extra_conditions, extra_params
    )
    segment_query, segment_params = build_snapshot_segment_query(
        codes, extra_conditions, extra_params
    )
    band_query, band_params = build_snapshot_size_band_query(
        codes, extra_conditions, extra_params
    )
    district_query, district_params = build_snapshot_district_query(
        codes, district_limit, extra_conditions, extra_params
    )

    # The four builders each scan the same filtered set; run them concurrently.
    # execute_query() gives every call its own DuckDB cursor (and timeout timer),
    # so the shared root connection serializes nothing here.
    futures = [
        _SNAPSHOT_EXECUTOR.submit(run_query, query, tuple(query_params))
        for query, query_params in (
            (overall_query, overall_params),
            (segment_query, segment_params),
            (band_query, band_params),
            (district_query, district_params),
        )
    ]
    overall = futures[0].result()
    segments = futures[1].result()
    size_bands = futures[2].result()
    top_districts = futures[3].result()

    by_municipality = {
        row["municipality_code"]: {**row, "segments": [], "size_bands": []}
        for row in overall
    }
    for code in codes:
        by_municipality.setdefault(code, empty_snapshot_municipality(code))
    for row in segments:
        entry = by_municipality.get(row["municipality_code"])
        if entry is not None:
            entry["segments"].append(row)
    for row in size_bands:
        entry = by_municipality.get(row["municipality_code"])
        if entry is not None:
            entry["size_bands"].append(row)

    return {
        "parameters": {
            "municipality_codes": codes,
            "district_limit": district_limit,
            "low_sample_threshold": SNAPSHOT_LOW_SAMPLE_COUNT,
        },
        "condo_property_type": CONDO_PROPERTY_TYPE,
        "municipalities": [by_municipality[code] for code in codes],
        "top_districts": top_districts,
    }


_MUNI_CODE_RE = re.compile(r"^\d{5}$")


@app.get("/valuation")
def get_valuation(
    municipality_code: str,
    area_m2: Annotated[float, Query(gt=0, le=5000, allow_inf_nan=False)],
    property_type: str = CONDO_PROPERTY_TYPE,
    building_year: YearInt = None,
    floor_plan: Optional[str] = None,
    district_name: Optional[str] = None,
    listing_price: Optional[Annotated[float, Query(gt=0, allow_inf_nan=False)]] = None,
):
    """Estimate market value (p25/p50/p75) from recent comparable sales."""
    code = municipality_code.strip()
    if not _MUNI_CODE_RE.fullmatch(code):
        raise HTTPException(status_code=400, detail="Invalid municipality_code (expected 5 digits)")

    yr_info = get_year_range()
    max_year = yr_info.get("max_year") or datetime.now().year
    min_year = max_year - 3

    conditions = [
        "t.municipality_code = ?",
        "t.property_type_raw = ?",
        "t.transaction_year >= ?",
        "t.area_m2 BETWEEN ? AND ?",
        *quality_conditions("t."),
    ]
    params: List[Any] = [code, property_type, min_year, area_m2 * 0.7, area_m2 * 1.3]

    if building_year is not None:
        conditions.append("t.building_year IS NOT NULL")
        conditions.append("t.building_year BETWEEN ? AND ?")
        params.extend([building_year - 10, building_year + 10])

    if floor_plan:
        conditions.append("t.floor_plan = ?")
        params.append(floor_plan.strip())

    if district_name:
        conditions.append("t.district_name ILIKE ? ESCAPE '\\'")
        params.append(f"%{_escape_like(district_name.strip())}%")

    where_sql = " WHERE " + " AND ".join(conditions)

    summary_query = f"""
    WITH stats AS (
        SELECT
            COUNT(*) as comparable_count,
            quantile_cont(t.unit_price, [0.25, 0.5, 0.75]) as up
        FROM transactions t
        {where_sql}
    )
    SELECT
        comparable_count,
        up[1]::BIGINT as unit_price_p25,
        up[2]::BIGINT as unit_price_p50,
        up[3]::BIGINT as unit_price_p75
    FROM stats
    """
    summary_rows = run_query(summary_query, tuple(params))
    summary = summary_rows[0] if summary_rows else {"comparable_count": 0}
    count = summary.get("comparable_count") or 0

    if count == 0:
        return {
            "municipality_code": code,
            "property_type": property_type,
            "area_m2": area_m2,
            "comparable_count": 0,
            "estimated_value": None,
            "low_estimate": None,
            "high_estimate": None,
            "comparables": [],
        }

    p25 = summary["unit_price_p25"]
    p50 = summary["unit_price_p50"]
    p75 = summary["unit_price_p75"]
    est = round(p50 * area_m2)
    low = round(p25 * area_m2)
    high = round(p75 * area_m2)

    recent_query = f"""
    SELECT
        t.transaction_year,
        t.transaction_quarter,
        t.district_name,
        t.trade_price,
        t.unit_price,
        t.area_m2,
        t.building_year,
        t.floor_plan,
        t.structure
    FROM transactions t
    {where_sql}
    ORDER BY t.transaction_year DESC, t.transaction_quarter DESC, t.id DESC
    LIMIT 10
    """
    comparables = run_query(recent_query, tuple(params))

    payload: Dict[str, Any] = {
        "municipality_code": code,
        "property_type": property_type,
        "area_m2": area_m2,
        "year_window": [min_year, max_year],
        "comparable_count": count,
        "unit_price_p25": p25,
        "unit_price_p50": p50,
        "unit_price_p75": p75,
        "low_estimate": low,
        "estimated_value": est,
        "high_estimate": high,
        "comparables": comparables,
    }

    if listing_price is not None and est > 0:
        diff = listing_price - est
        diff_pct = (diff / est) * 100.0
        if diff_pct < -15:
            verdict = "UNDERPRICED"
        elif diff_pct < -5:
            verdict = "GOOD VALUE"
        elif diff_pct < 5:
            verdict = "FAIR PRICE"
        elif diff_pct < 15:
            verdict = "ABOVE MARKET"
        else:
            verdict = "OVERPRICED"
        payload["listing_analysis"] = {
            "listing_price": listing_price,
            "listing_unit_price": round(listing_price / area_m2),
            "price_diff": round(diff),
            "price_diff_pct": round(diff_pct, 1),
            "verdict": verdict,
        }

    return payload


# =============================================================================
# HEALTH CHECK
# =============================================================================

@app.get("/health")
def health_check():
    """Health check endpoint."""
    try:
        run_query("SELECT 1 as ok")
        return {"status": "healthy", "timestamp": datetime.now().isoformat()}
    except Exception:
        raise HTTPException(status_code=503, detail="Database connection failed")


# =============================================================================
# MCP (MODEL CONTEXT PROTOCOL) ENDPOINTS
# =============================================================================

class _BaseFilterArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    prefecture_code: Optional[str] = Field(default=None, pattern=_PREF_CODE_RE.pattern)
    municipality_codes: Optional[str] = Field(default=None, pattern=_MUNI_CODE_CSV_PATTERN)
    districts: Optional[str] = None
    property_types: Optional[str] = None
    structures: Optional[str] = None
    floor_plans: Optional[str] = None
    year_min: Optional[int] = Field(default=None, ge=1900, le=2100)
    year_max: Optional[int] = Field(default=None, ge=1900, le=2100)
    price_min: Optional[float] = Field(default=None, allow_inf_nan=False)
    price_max: Optional[float] = Field(default=None, allow_inf_nan=False)
    area_min: Optional[float] = Field(default=None, allow_inf_nan=False)
    area_max: Optional[float] = Field(default=None, allow_inf_nan=False)
    building_year_min: Optional[int] = Field(default=None, ge=1900, le=2100)
    building_year_max: Optional[int] = Field(default=None, ge=1900, le=2100)
    unit_price_min: Optional[float] = Field(default=None, allow_inf_nan=False)
    unit_price_max: Optional[float] = Field(default=None, allow_inf_nan=False)


class _SearchTransactionsArgs(_BaseFilterArgs):
    limit: int = Field(default=1000, ge=1, le=10000)
    offset: int = Field(default=0, ge=0, le=100000)


class _PriceTrendsArgs(_BaseFilterArgs):
    frequency: Literal["Quarterly", "Yearly"] = "Quarterly"


class _DistrictPricesArgs(_BaseFilterArgs):
    limit: int = Field(default=50, ge=1, le=500)


class _AreaSnapshotArgs(_BaseFilterArgs):
    municipality_codes: str = Field(pattern=_SNAPSHOT_MUNI_CODE_CSV_PATTERN)
    district_limit: int = Field(default=SNAPSHOT_DISTRICT_LIMIT_DEFAULT, ge=1, le=SNAPSHOT_DISTRICT_LIMIT_MAX)


class _ValuationArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    municipality_code: str = Field(pattern=_MUNI_CODE_FULL_RE.pattern)
    area_m2: float = Field(gt=0, le=5000, allow_inf_nan=False)
    property_type: str = CONDO_PROPERTY_TYPE
    building_year: Optional[int] = Field(default=None, ge=1900, le=2100)
    floor_plan: Optional[str] = None
    district_name: Optional[str] = None
    listing_price: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)


class _PrefectureArg(BaseModel):
    model_config = ConfigDict(extra="forbid")
    prefecture_code: str = Field(pattern=_PREF_CODE_RE.pattern)


class _MunicipalitiesArg(BaseModel):
    model_config = ConfigDict(extra="forbid")
    municipality_codes: str = Field(pattern=_MUNI_CODE_CSV_PATTERN)


class _EmptyArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")


# Every MCP tool is read-only, so results are memoized in the shared TTL cache
# (same TTL/settings as _cached's defaults) rather than re-running heavy queries.
_READ_ONLY_MCP_TOOLS = frozenset(
    {
        "search_transactions",
        "get_price_trends",
        "get_district_prices",
        "get_median_price",
        "get_area_snapshot",
        "estimate_property_value",
        "list_prefectures",
        "list_municipalities",
        "list_districts",
        "list_property_types",
        "list_structures",
        "list_floor_plans",
        "get_statistics",
    }
)


def _dispatch_mcp_tool(tool_name: str, params: Dict[str, Any]) -> Any:
    """Validate tool parameters via Pydantic and execute the corresponding handler."""
    if tool_name in _READ_ONLY_MCP_TOOLS:
        key = f"mcp:{tool_name}:{json.dumps(params, sort_keys=True)}"
        return _cached(key, lambda: _execute_mcp_tool(tool_name, params))
    return _execute_mcp_tool(tool_name, params)


def _execute_mcp_tool(tool_name: str, params: Dict[str, Any]) -> Any:
    """Run one MCP tool (cache miss path for _dispatch_mcp_tool)."""
    try:
        if tool_name == "search_transactions":
            args = _SearchTransactionsArgs(**params)
            return get_transactions(**args.model_dump())
        if tool_name == "get_price_trends":
            args = _PriceTrendsArgs(**params)
            return get_price_trends(**args.model_dump())
        if tool_name == "get_district_prices":
            args = _DistrictPricesArgs(**params)
            return get_price_by_district(**args.model_dump())
        if tool_name == "get_median_price":
            args = _BaseFilterArgs(**params)
            return get_median_price(**args.model_dump())
        if tool_name == "get_area_snapshot":
            args = _AreaSnapshotArgs(**params)
            return get_area_snapshot(**args.model_dump())
        if tool_name == "estimate_property_value":
            args = _ValuationArgs(**params)
            return get_valuation(**args.model_dump())
        if tool_name == "list_prefectures":
            _EmptyArgs(**params)
            return get_prefectures()
        if tool_name == "list_municipalities":
            args = _PrefectureArg(**params)
            return get_municipalities(**args.model_dump())
        if tool_name == "list_districts":
            args = _MunicipalitiesArg(**params)
            return get_districts(**args.model_dump())
        if tool_name == "list_property_types":
            _EmptyArgs(**params)
            return get_property_types()
        if tool_name == "list_structures":
            _EmptyArgs(**params)
            return get_structures()
        if tool_name == "list_floor_plans":
            _EmptyArgs(**params)
            return get_floor_plans()
        if tool_name == "get_statistics":
            _EmptyArgs(**params)
            return get_stats_summary()
    except ValidationError as exc:
        raise ValueError(f"Invalid parameters: {exc.errors()[0]['msg']}") from exc

    raise KeyError(tool_name)


def _mcp_request_too_large_response() -> JSONResponse:
    """JSON-RPC error for a body over MAX_MCP_BODY_BYTES (status code preserved)."""
    return JSONResponse(
        status_code=413,
        content={
            "jsonrpc": "2.0",
            "id": None,
            "error": {
                "code": -32600,
                "message": f"Invalid Request: body exceeds {MAX_MCP_BODY_BYTES} bytes",
            },
        },
    )


@app.post("/mcp")
@app.post("/mcp/")
async def mcp_jsonrpc_endpoint(request: Request):
    """Standards-compliant MCP Streamable HTTP JSON-RPC 2.0 endpoint."""
    # Bound the body before and after reading: Content-Length can be absent
    # (chunked) or lie, so the actual byte length is the authoritative cap.
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared_length = int(content_length)
        except ValueError:
            declared_length = 0
        if declared_length > MAX_MCP_BODY_BYTES:
            return _mcp_request_too_large_response()
    # Stream with a hard byte cap so chunked or missing Content-Length bodies
    # are never buffered past MAX_MCP_BODY_BYTES before rejection.
    raw_body = bytearray()
    try:
        async for chunk in request.stream():
            raw_body.extend(chunk)
            if len(raw_body) > MAX_MCP_BODY_BYTES:
                return _mcp_request_too_large_response()
    except ValueError:
        return JSONResponse(
            content={
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request: malformed Content-Length"},
            }
        )
    try:
        payload = json.loads(raw_body)
    except (TypeError, ValueError):
        return JSONResponse(
            content={
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": "Parse error: invalid JSON"},
            }
        )
    response_body = handle_jsonrpc_message(payload, _dispatch_mcp_tool)
    if response_body is None:
        return Response(status_code=202)
    return JSONResponse(content=response_body)


@app.get("/mcp/tools")
def get_mcp_tools():
    """Get list of available MCP tools for AI agents."""
    return {
        "tools": TOOLS,
        "description": "MCP tools for querying Japanese real estate data",
    }


@app.post("/mcp/call/{tool_name}")
def call_mcp_tool(tool_name: str, params: Optional[Dict[str, Any]] = None):
    """Execute an MCP tool with validated parameters (legacy REST shortcut)."""
    if params is None:
        params = {}
    try:
        return _dispatch_mcp_tool(tool_name, params)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Unknown tool: {tool_name}")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/")
def root():
    """API root - documentation and available endpoints."""
    return {
        "name": "Japan Real Estate Analytics API",
        "version": "1.0.0",
        "docs": "/docs",
        "mcp_endpoint": "/mcp",
        "mcp_tools": "/mcp/tools",
        "endpoints": {
            "reference_data": [
                "/prefectures",
                "/municipalities",
                "/districts",
                "/property-types",
                "/structures",
                "/floor-plans",
                "/year-range",
                "/building-year-range",
            ],
            "statistics": ["/stats", "/stats/summary"],
            "transactions": [
                "/transactions",
                "/price-trends",
                "/median-price",
                "/price-by-district",
                "/area-snapshot",
                "/valuation",
            ],
            "mcp": ["/mcp", "/mcp/tools", "/mcp/call/{tool_name}"],
            "health": ["/health"],
        },
    }


app.include_router(
    create_dashboard_router(
        run_query=run_query,
        cached=_cached,
        parse_csv_values=parse_csv_values,
        get_property_types=get_property_types,
        get_structures=get_structures,
        get_floor_plans=get_floor_plans,
        get_year_range=get_year_range,
        get_building_year_range=get_building_year_range,
    )
)


@app.get("/v2", include_in_schema=False)
def redirect_v2_trailing_slash(request: Request):
    """Redirect /v2 -> /v2/ preserving proxy root_path and query string."""
    root_path = request.scope.get("root_path", "").rstrip("/")
    qs = f"?{request.url.query}" if request.url.query else ""
    return RedirectResponse(url=f"{root_path}/v2/{qs}", status_code=307)


_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
_ASSETS_DIR = os.path.join(_BASE_DIR, "assets")
_WEB_DIR = os.path.join(_BASE_DIR, "web")
if os.path.isdir(_ASSETS_DIR):
    app.mount("/v2/assets", StaticFiles(directory=_ASSETS_DIR), name="v2_assets")
if os.path.isdir(_WEB_DIR):
    app.mount("/v2", StaticFiles(directory=_WEB_DIR, html=True), name="v2_web")
