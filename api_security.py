"""
Rate limiting for Japan Real Estate API.
Public API - no authentication required, IP-based rate limiting only.
"""

from collections import defaultdict, deque
import ipaddress
import logging
import os
import time
from typing import Deque, Dict, Iterable, List, Optional, Tuple, Union

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

# =============================================================================
# LOGGING SETUP (YYYY-MM-DDTHH:MM:SSZ LEVEL <message>)
# =============================================================================


class _UTCFormatter(logging.Formatter):
    converter = time.gmtime


def setup_logging(level: int = logging.INFO) -> None:
    """Configure root logging once (YYYY-MM-DDTHH:MM:SSZ LEVEL <message>)."""
    handler = logging.StreamHandler()
    handler.setFormatter(
        _UTCFormatter("%(asctime)s %(levelname)s %(message)s", datefmt="%Y-%m-%dT%H:%M:%SZ")
    )
    logging.basicConfig(level=level, handlers=[handler], force=True)


logger = logging.getLogger(__name__)

# =============================================================================
# RATE LIMITING (IP-based, no authentication)
# =============================================================================

IPNetwork = Union[ipaddress.IPv4Network, ipaddress.IPv6Network]

request_counts: Dict[str, Deque[float]] = defaultdict(deque)  # ip -> deque([ts, ...])
_last_cleanup: float = 0.0

RATE_LIMIT_PER_MINUTE = 100  # 100 requests per minute per IP
RATE_LIMIT_WINDOW = 60  # 1 minute window (seconds)
CLEANUP_INTERVAL = 5  # Sweep stale IPs at most once every 5 seconds
MAX_BUCKETS = 50_000  # Hard cap on tracked client buckets


def parse_trusted_proxies(raw: Optional[str] = None) -> List[IPNetwork]:
    """Parse comma-separated proxy IPs or CIDRs into ip_network objects."""
    if raw is None:
        raw = os.environ.get("TRUSTED_PROXY_IPS", "")
    networks: List[IPNetwork] = []
    for item in raw.split(","):
        token = item.strip()
        if not token:
            continue
        try:
            networks.append(ipaddress.ip_network(token, strict=False))
        except ValueError:
            logger.warning("Ignoring invalid TRUSTED_PROXY_IPS entry: %r", token)
    return networks


def is_trusted_proxy(host: Optional[str], trusted_networks: Iterable[IPNetwork]) -> bool:
    """Return True if host is a valid IP inside one of trusted_networks."""
    if not host or not trusted_networks:
        return False
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return False
    return any(addr in net for net in trusted_networks)


def _valid_ip(value: str) -> bool:
    """Return True if value is a parseable IPv4 or IPv6 address."""
    try:
        ipaddress.ip_address(value)
        return True
    except ValueError:
        return False


def _sweep_stale_ips(now: float, cutoff: float) -> None:
    """Evict expired timestamps and empty IP buckets to bound memory.

    Runs at most once every ``CLEANUP_INTERVAL`` seconds regardless of bucket
    count, so a flood of distinct client keys cannot trigger an O(n) sweep on
    every request.
    """
    global _last_cleanup
    if now - _last_cleanup < CLEANUP_INTERVAL:
        return
    _last_cleanup = now
    for ip in list(request_counts.keys()):
        dq = request_counts[ip]
        while dq and dq[0] <= cutoff:
            dq.popleft()
        if not dq:
            del request_counts[ip]


def _evict_oldest_buckets() -> None:
    """Drop the least-recently-active buckets once the hard cap is exceeded."""
    overflow = len(request_counts) - MAX_BUCKETS
    if overflow <= 0:
        return
    oldest = sorted(request_counts, key=lambda k: request_counts[k][-1] if request_counts[k] else 0.0)
    for ip in oldest[:overflow]:
        request_counts.pop(ip, None)


def bucket_key(client_ip: str) -> str:
    """Normalize a client IP to its rate-limit bucket key.

    IPv6 clients are keyed by their /64 prefix: a single subscriber can rotate
    freely inside that block, so per-address keying is both a rate-limit bypass
    and cheap memory/CPU pressure.
    """
    try:
        addr = ipaddress.ip_address(client_ip)
    except ValueError:
        return client_ip
    if isinstance(addr, ipaddress.IPv6Address):
        return str(ipaddress.ip_network(f"{addr}/64", strict=False))
    return str(addr)


def check_rate_limit(client_ip: str) -> Tuple[bool, Dict[str, str]]:
    """
    Check if client IP is within rate limit.
    Returns: (is_allowed, headers)
    """
    now = time.time()
    cutoff = now - RATE_LIMIT_WINDOW

    _sweep_stale_ips(now, cutoff)

    key = bucket_key(client_ip)
    dq = request_counts[key]
    while dq and dq[0] <= cutoff:
        dq.popleft()

    recent_count = len(dq)

    if recent_count >= RATE_LIMIT_PER_MINUTE:
        reset_time = int(dq[0] + RATE_LIMIT_WINDOW)
        headers = {
            "X-RateLimit-Limit": str(RATE_LIMIT_PER_MINUTE),
            "X-RateLimit-Remaining": "0",
            "X-RateLimit-Reset": str(reset_time),
            "Retry-After": str(max(1, reset_time - int(now))),
        }
        return False, headers

    dq.append(now)
    _evict_oldest_buckets()
    reset_time = int(dq[0] + RATE_LIMIT_WINDOW)
    headers = {
        "X-RateLimit-Limit": str(RATE_LIMIT_PER_MINUTE),
        "X-RateLimit-Remaining": str(RATE_LIMIT_PER_MINUTE - recent_count - 1),
        "X-RateLimit-Reset": str(reset_time),
    }
    return True, headers


def resolve_client_ip(request: Request, trusted_networks: Iterable[IPNetwork]) -> str:
    """Resolve real client IP, honoring forwarded headers only from trusted proxies.

    Walks X-Forwarded-For right-to-left skipping trusted proxy CIDRs so a
    client-supplied leading X-Forwarded-For token cannot spoof rate limits.
    """
    client_host = request.client.host if request.client else "unknown"
    if not is_trusted_proxy(client_host, trusted_networks):
        return client_host

    forwarded_values = (
        request.headers.getlist("x-forwarded-for")
        if hasattr(request.headers, "getlist")
        else [v for v in [request.headers.get("x-forwarded-for")] if v]
    )
    if forwarded_values:
        forwarded = ",".join(forwarded_values)
        for raw_token in reversed(forwarded.split(",")):
            candidate = raw_token.strip()
            if not candidate:
                continue
            if not _valid_ip(candidate):
                break
            if not is_trusted_proxy(candidate, trusted_networks):
                return candidate
        return client_host

    real_ip = request.headers.get("x-real-ip")
    if real_ip:
        candidate = real_ip.strip()
        if candidate and _valid_ip(candidate) and not is_trusted_proxy(candidate, trusted_networks):
            return candidate
    return client_host


def resolve_route_path(request: Request) -> str:
    """Return the request path with the ASGI root_path stripped."""
    root_path = request.scope.get("root_path", "").rstrip("/")
    raw_path = request.url.path
    if root_path and raw_path == root_path:
        return "/"
    if root_path and raw_path.startswith(root_path + "/"):
        return raw_path[len(root_path):]
    return raw_path


def add_rate_limit_middleware(app: FastAPI) -> None:
    """Add IP-based rate limiting middleware."""
    trusted_networks = parse_trusted_proxies()

    @app.middleware("http")
    async def rate_limit_middleware(request: Request, call_next):
        route_path = resolve_route_path(request)
        if route_path == "/health" or route_path == "/v2" or route_path.startswith("/v2/"):
            return await call_next(request)

        client_ip = resolve_client_ip(request, trusted_networks)
        is_allowed, headers = check_rate_limit(client_ip)

        if not is_allowed:
            logger.warning("Rate limit exceeded for %s", client_ip)
            return JSONResponse(
                status_code=429,
                content={
                    "detail": f"Rate limit exceeded: {RATE_LIMIT_PER_MINUTE} requests per minute per IP"
                },
                headers=headers,
            )

        response = await call_next(request)
        for key, value in headers.items():
            response.headers[key] = value
        return response
