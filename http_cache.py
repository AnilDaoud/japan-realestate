"""
HTTP response cache middleware for the Japan Real Estate Analytics API
=====================================================================

A single middleware-level cache keyed on the canonicalized query string, so
every covered endpoint is memoized without touching individual handlers. Keys
are prefixed with the DuckDB file data version, so an ingest invalidates the
whole cache immediately.

Only ``GET`` requests on the allowlisted routes are covered. Only ``200``
responses are stored. Identical concurrent requests are collapsed into a
single upstream execution (single-flight).
"""

from collections import OrderedDict
import asyncio
import hashlib
import threading
import time
from typing import Dict, List, Optional, Tuple
from urllib.parse import parse_qsl, urlencode

from fastapi import FastAPI, Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

from api_security import resolve_route_path
from db import get_data_version

MAX_ENTRIES = 256
MAX_TOTAL_BYTES = 64 << 20
MAX_ENTRY_BYTES = 2 << 20
# Distinct query variants retained per route path. A client that sprays junk
# parameters would otherwise pin one stored body per combination and evict the
# popular entries; the cap keeps the churn local to the abused path.
MAX_VARIANTS_PER_PATH = 64
# Data-version keying invalidates entries the moment an ingest swaps the DuckDB
# file, so the TTL only needs to bound staleness from in-place changes; the
# entry and byte caps bound memory.
TTL = 86400

COVERED_EXACT = {
    "/prefectures",
    "/municipalities",
    "/districts",
    "/property-types",
    "/structures",
    "/floor-plans",
    "/year-range",
    "/building-year-range",
    "/stats",
    "/stats/summary",
    "/transactions",
    "/price-trends",
    "/median-price",
    "/price-by-district",
    "/area-snapshot",
    "/valuation",
}
COVERED_PREFIXES = ("/dashboard/",)

DEFAULT_CACHE_CONTROL = "public, max-age=0, must-revalidate"


class _Entry:
    """A stored response body plus its validators and headers."""

    __slots__ = ("stored_at", "body", "etag", "headers")

    def __init__(self, stored_at: float, body: bytes, etag: str, headers: List[Tuple[str, str]]):
        self.stored_at = stored_at
        self.body = body
        self.etag = etag
        self.headers = headers


_cache: "OrderedDict[str, _Entry]" = OrderedDict()
_total_bytes = 0
_lock = threading.Lock()
# Single-flight futures are event-loop-bound, so they are keyed by
# (id(running loop), cache key): a future created on one loop must never be
# awaited by a task on another loop in the same process.
_inflight: Dict[Tuple[int, str], asyncio.Future] = {}


def _etag(body: bytes) -> str:
    return f'W/"{hashlib.sha1(body).hexdigest()[:20]}"'


def _is_covered(route_path: str) -> bool:
    if route_path in COVERED_EXACT:
        return True
    return any(route_path.startswith(prefix) for prefix in COVERED_PREFIXES)


def _make_key(route_path: str, query: str) -> str:
    # Canonicalize before keying: parse the query into pairs, drop parameters
    # with empty values (``?x=`` and a bare ``?x`` are ignored by FastAPI, so
    # they must not fork the cache), then sort by NAME with a stable sort.
    #
    # Duplicate scalar params keep their original relative order on purpose:
    # FastAPI resolves ``?limit=1&limit=2`` to 2 and ``?limit=2&limit=1`` to 1,
    # which are different requests, and a stable sort on the name leaves those
    # two queries with distinct canonical strings. Reordering *distinct* params
    # is semantically irrelevant and now shares one entry.
    if query:
        pairs = [
            (name, value)
            for name, value in parse_qsl(query, keep_blank_values=True)
            if value != ""
        ]
        pairs.sort(key=lambda pair: pair[0])
        query = urlencode(pairs)
    else:
        query = ""
    return f"{get_data_version()}|{route_path}|{query}"


def _get_fresh(key: str) -> Optional[_Entry]:
    global _total_bytes
    now = time.time()
    with _lock:
        entry = _cache.get(key)
        if entry is None:
            return None
        if (now - entry.stored_at) >= TTL:
            del _cache[key]
            _total_bytes -= len(entry.body)
            return None
        _cache.move_to_end(key)
        return entry


def _path_of(key: str) -> str:
    # Keys are "<data_version>|<route_path>|<canonical query>"; the version never
    # contains a "|", so the second field is always the route path.
    return key.split("|", 2)[1]


def _store(key: str, entry: _Entry) -> None:
    global _total_bytes
    if len(entry.body) > MAX_ENTRY_BYTES:
        return
    with _lock:
        existing = _cache.pop(key, None)
        if existing is not None:
            _total_bytes -= len(existing.body)
        _cache[key] = entry
        _total_bytes += len(entry.body)
        while _cache and (len(_cache) > MAX_ENTRIES or _total_bytes > MAX_TOTAL_BYTES):
            _, evicted = _cache.popitem(last=False)
            _total_bytes -= len(evicted.body)
        # Bound per-path churn: keep at most MAX_VARIANTS_PER_PATH variants of
        # this path, evicting the least-recently-used ones first (the dict is in
        # LRU order because _get_fresh moves hits to the end).
        path = _path_of(key)
        while True:
            same_path = [k for k in _cache if _path_of(k) == path]
            if len(same_path) <= MAX_VARIANTS_PER_PATH:
                break
            victim = same_path[0]
            if victim == key:
                victim = same_path[1]
            dropped = _cache.pop(victim, None)
            if dropped is None:
                break
            _total_bytes -= len(dropped.body)


def clear() -> None:
    """Drop every stored response (used by tests and manual invalidation)."""
    global _total_bytes
    with _lock:
        _cache.clear()
        _total_bytes = 0


def _etag_matches(header_value: str, etag: str) -> bool:
    if not header_value:
        return False
    target = etag[2:] if etag.startswith("W/") else etag
    for raw in header_value.split(","):
        candidate = raw.strip()
        if not candidate:
            continue
        if candidate == "*":
            return True
        if candidate.startswith("W/"):
            candidate = candidate[2:]
        if candidate == target:
            return True
    return False


def _build_response(entry: _Entry, request: Request, cache_state: str) -> Response:
    headers: Dict[str, str] = {}
    for name, value in entry.headers:
        lowered = name.lower()
        if lowered in {"content-length", "etag"}:
            continue
        headers[name] = value
    if not any(name.lower() == "cache-control" for name in headers):
        headers["Cache-Control"] = DEFAULT_CACHE_CONTROL
    headers["ETag"] = entry.etag
    headers["X-Cache"] = cache_state

    if _etag_matches(request.headers.get("if-none-match", ""), entry.etag):
        return Response(status_code=304, headers=headers)
    return Response(content=entry.body, status_code=200, headers=headers)


async def cache_dispatch(request: Request, call_next):
    if request.method != "GET":
        return await call_next(request)

    route_path = resolve_route_path(request)
    if not _is_covered(route_path):
        return await call_next(request)

    # Route path is resolved above because Starlette Mount mutates scope["root_path"].
    key = _make_key(route_path, request.url.query)

    entry = _get_fresh(key)
    if entry is not None:
        return _build_response(entry, request, "HIT")

    loop = asyncio.get_running_loop()
    inflight_key = (id(loop), key)
    future = _inflight.get(inflight_key)
    if future is not None and future.get_loop() is loop:
        result = await asyncio.shield(future)
        if result is None:
            return await call_next(request)
        return _build_response(result, request, "HIT")

    # No leader on THIS loop: elect ourselves (a future from another loop is
    # never awaited; we simply overwrite the stale scoped entry on exit).
    future = loop.create_future()
    _inflight[inflight_key] = future
    try:
        response = await call_next(request)
        if response.status_code != 200:
            return response
        body = b"".join([chunk async for chunk in response.body_iterator])
        etag = _etag(body)
        new_entry = _Entry(time.time(), body, etag, list(response.headers.items()))
        _store(key, new_entry)
        if not future.done():
            future.set_result(new_entry)
        return _build_response(new_entry, request, "MISS")
    finally:
        # Only remove our own registration; a concurrent leader on a different
        # loop may have replaced it (id reuse), and popping theirs would let a
        # waiter leak an unresolved future.
        if _inflight.get(inflight_key) is future:
            _inflight.pop(inflight_key, None)
        if not future.done():
            # Leader failed or disconnected: waiters fall back to a plain call.
            try:
                future.set_result(None)
            except RuntimeError:
                # Event loop already closed; nothing can be waiting on it.
                pass


def install(app: FastAPI) -> None:
    """Register the response cache middleware (must be innermost)."""
    app.add_middleware(BaseHTTPMiddleware, dispatch=cache_dispatch)
