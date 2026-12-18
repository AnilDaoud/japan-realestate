"""
MCP (Model Context Protocol) Tools & JSON-RPC 2.0 Handler
=========================================================
Shared tool schemas, Streamable HTTP JSON-RPC 2.0 dispatcher (used by FastAPI
at ``POST /mcp``), and standalone async HTTP wrappers for external callers.
"""

import json
import logging
import os
from typing import Any, Callable, Dict, List, Optional

import httpx

logger = logging.getLogger(__name__)

API_BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000").rstrip("/")
MCP_PROTOCOL_VERSION = "2025-03-26"
MCP_SERVER_INFO = {"name": "japan-realestate", "version": "1.0.0"}
MAX_BATCH_MESSAGES = 10

# =============================================================================
# SHARED FILTER SCHEMA FRAGMENT
# =============================================================================

_FILTER_PROPERTIES: Dict[str, Dict[str, Any]] = {
    "prefecture_code": {
        "type": "string",
        "description": "Prefecture code (e.g., '13' for Tokyo, '26' for Kyoto)",
    },
    "municipality_codes": {
        "type": "string",
        "description": "Comma-separated municipality/ward codes (e.g., '13101,13102')",
    },
    "districts": {
        "type": "string",
        "description": "Comma-separated district names (e.g., 'Shibuya,Shinjuku')",
    },
    "property_types": {
        "type": "string",
        "description": (
            "Comma-separated property types. Use exact labels returned by "
            "/property-types (e.g., 'Pre-owned Condominiums, etc.')"
        ),
    },
    "structures": {
        "type": "string",
        "description": "Comma-separated building structures (e.g., 'RC,SRC')",
    },
    "floor_plans": {
        "type": "string",
        "description": "Comma-separated floor plans (e.g., '1LDK,2DK')",
    },
    "year_min": {"type": "integer", "description": "Minimum transaction year"},
    "year_max": {"type": "integer", "description": "Maximum transaction year"},
    "price_min": {"type": "number", "description": "Minimum price in JPY"},
    "price_max": {"type": "number", "description": "Maximum price in JPY"},
    "area_min": {"type": "number", "description": "Minimum area in m²"},
    "area_max": {"type": "number", "description": "Maximum area in m²"},
    "building_year_min": {"type": "integer", "description": "Minimum building year"},
    "building_year_max": {"type": "integer", "description": "Maximum building year"},
    "unit_price_min": {"type": "number", "description": "Minimum unit price in JPY per m²"},
    "unit_price_max": {"type": "number", "description": "Maximum unit price in JPY per m²"},
}

# =============================================================================
# TOOL DEFINITIONS FOR MCP
# =============================================================================

TOOLS: List[Dict[str, Any]] = [
    {
        "name": "search_transactions",
        "description": (
            "Search Japanese real estate transactions with flexible filters. "
            "Returns a paginated list of recent transactions matching the criteria."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                **_FILTER_PROPERTIES,
                "limit": {
                    "type": "integer",
                    "description": "Results per page (default 1000, max 10000)",
                    "default": 1000,
                },
                "offset": {
                    "type": "integer",
                    "description": "Pagination offset",
                    "default": 0,
                },
            },
            "required": [],
        },
    },
    {
        "name": "get_price_trends",
        "description": (
            "Get historical price trends for a location. Returns time series of "
            "volume, median prices, and unit prices."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                **_FILTER_PROPERTIES,
                "frequency": {
                    "type": "string",
                    "enum": ["Quarterly", "Yearly"],
                    "description": "Time series frequency",
                    "default": "Quarterly",
                },
            },
            "required": [],
        },
    },
    {
        "name": "get_district_prices",
        "description": (
            "Get median prices by district, ranked highest to lowest. "
            "Useful for comparing neighborhoods."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                **_FILTER_PROPERTIES,
                "limit": {
                    "type": "integer",
                    "description": "Number of top districts to return (default 50, max 500)",
                    "default": 50,
                },
            },
            "required": [],
        },
    },
    {
        "name": "get_median_price",
        "description": "Get the median and average prices for a specific location.",
        "inputSchema": {
            "type": "object",
            "properties": {**_FILTER_PROPERTIES},
            "required": [],
        },
    },
    {
        "name": "get_area_snapshot",
        "description": (
            "Get a one-stop Area Snapshot for up to 3 municipalities: p25/p50/p75/p90 "
            "distributions for total price and unit price (JPY, JPY/m2) per municipality, "
            "broken down by property segment and condo size band, plus top districts "
            "ranked by median unit price. Every requested municipality always appears in "
            "the result with the same keys; groups under low_sample_threshold "
            "transactions should be treated as low-sample."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "municipality_codes": {
                    "type": "string",
                    "description": (
                        "Comma-separated municipality codes to compare — REQUIRED, "
                        "1-3 codes (e.g., '47201' for Naha City, '13101,13102')"
                    ),
                },
                **{k: v for k, v in _FILTER_PROPERTIES.items() if k != "municipality_codes"},
                "district_limit": {
                    "type": "integer",
                    "description": "Number of top districts to return (default 10, max 50)",
                    "default": 10,
                },
            },
            "required": ["municipality_codes"],
        },
    },
    {
        "name": "estimate_property_value",
        "description": (
            "Estimate market value (p25/p50/p75) for a specific property using recent "
            "comparable transactions in the same municipality, and optionally evaluate a listing price."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "municipality_code": {
                    "type": "string",
                    "description": "5-digit municipality code (e.g., '13103' for Minato Ward)",
                },
                "area_m2": {
                    "type": "number",
                    "description": "Property floor/land area in m² (must be > 0)",
                },
                "property_type": {
                    "type": "string",
                    "description": "Exact property type label (default 'Pre-owned Condominiums, etc.')",
                    "default": "Pre-owned Condominiums, etc.",
                },
                "building_year": {
                    "type": "integer",
                    "description": "Year built (optional; filters comparables within ±10 years of the subject's building year)",
                },
                "floor_plan": {
                    "type": "string",
                    "description": "Floor plan layout filter (e.g., '2LDK')",
                },
                "district_name": {
                    "type": "string",
                    "description": "Optional district name substring filter (e.g., 'Roppongi')",
                },
                "listing_price": {
                    "type": "number",
                    "description": "Optional asking/listing price in JPY to evaluate against market",
                },
            },
            "required": ["municipality_code", "area_m2"],
        },
    },
    {
        "name": "list_prefectures",
        "description": "List all Japanese prefectures with their codes.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_municipalities",
        "description": "List municipalities/wards for a prefecture.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "prefecture_code": {"type": "string", "description": "Prefecture code"}
            },
            "required": ["prefecture_code"],
        },
    },
    {
        "name": "list_districts",
        "description": "List districts/chome for one or more comma-separated municipality codes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "municipality_codes": {
                    "type": "string",
                    "description": "Comma-separated municipality codes (e.g., '13103,13104')",
                }
            },
            "required": ["municipality_codes"],
        },
    },
    {
        "name": "list_property_types",
        "description": (
            "List all available property types. Use the exact labels returned here "
            "as values for the property_types filter."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_structures",
        "description": "List all building structure codes/labels (e.g., RC, SRC, W).",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_floor_plans",
        "description": "List all floor plan labels (e.g., 1LDK, 2LDK, 3LDK).",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_statistics",
        "description": "Get database statistics: total records, date range, prefectures covered.",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


# =============================================================================
# JSON-RPC 2.0 STREAMABLE HTTP HANDLER
# =============================================================================

def _jsonrpc_error(req_id: Any, code: int, message: str) -> Dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def handle_jsonrpc_message(
    payload: Any,
    dispatch_tool: Callable[[str, Dict[str, Any]], Any],
) -> Optional[Any]:
    """Handle one MCP JSON-RPC 2.0 message or a batch of messages.

    Returns ``None`` when the message is purely a notification (no ``id``).
    """
    if isinstance(payload, list):
        if not payload:
            return _jsonrpc_error(None, -32600, "Invalid Request: empty batch")
        if len(payload) > MAX_BATCH_MESSAGES:
            return _jsonrpc_error(
                None,
                -32600,
                f"Invalid Request: batch too large (max {MAX_BATCH_MESSAGES} messages)",
            )
        responses = []
        for item in payload:
            resp = handle_jsonrpc_message(item, dispatch_tool)
            if resp is not None:
                responses.append(resp)
        return responses or None

    if not isinstance(payload, dict):
        return _jsonrpc_error(None, -32600, "Invalid Request")

    req_id = payload.get("id")
    method = payload.get("method")
    params = payload.get("params") or {}

    if not isinstance(method, str):
        return _jsonrpc_error(req_id, -32600, "Invalid Request: missing method")

    # Notifications (no id) require no JSON-RPC response body
    if method.startswith("notifications/") or ("id" not in payload):
        return None

    if method == "initialize":
        client_version = params.get("protocolVersion") if isinstance(params, dict) else None
        protocol_version = client_version or MCP_PROTOCOL_VERSION
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": protocol_version,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": MCP_SERVER_INFO,
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}

    if method == "tools/call":
        if not isinstance(params, dict) or not isinstance(params.get("name"), str):
            return _jsonrpc_error(req_id, -32602, "Invalid params: 'name' is required")
        tool_name = params["name"]
        arguments = params.get("arguments") or {}
        if not isinstance(arguments, dict):
            return _jsonrpc_error(req_id, -32602, "Invalid params: 'arguments' must be an object")

        try:
            result = dispatch_tool(tool_name, arguments)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [
                        {"type": "text", "text": json.dumps(result, default=str, ensure_ascii=False)}
                    ],
                    "isError": False,
                },
            }
        except KeyError as exc:
            return _jsonrpc_error(req_id, -32601, f"Unknown tool: {exc.args[0]}")
        except ValueError as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": str(exc)}],
                    "isError": True,
                },
            }
        except Exception:
            logger.exception("MCP tool %r failed", tool_name)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": "Tool execution error"}],
                    "isError": True,
                },
            }

    return _jsonrpc_error(req_id, -32601, f"Method not found: {method}")


# =============================================================================
# STANDALONE ASYNC HTTP WRAPPERS
# =============================================================================

def _build_filter_params(
    *,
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
    **extra: Any,
) -> Dict[str, Any]:
    """Assemble query parameter dictionary omitting None values."""
    raw = {
        "prefecture_code": prefecture_code,
        "municipality_codes": municipality_codes,
        "districts": districts,
        "property_types": property_types,
        "structures": structures,
        "floor_plans": floor_plans,
        "year_min": year_min,
        "year_max": year_max,
        "price_min": price_min,
        "price_max": price_max,
        "area_min": area_min,
        "area_max": area_max,
        "building_year_min": building_year_min,
        "building_year_max": building_year_max,
        "unit_price_min": unit_price_min,
        "unit_price_max": unit_price_max,
        **extra,
    }
    return {k: v for k, v in raw.items() if v is not None}


async def _get_json(path: str, params: Optional[Dict[str, Any]] = None) -> Any:
    async with httpx.AsyncClient(timeout=30.0) as client:
        response = await client.get(f"{API_BASE_URL}{path}", params=params or {})
        response.raise_for_status()
        return response.json()


async def search_transactions(**kwargs: Any) -> Dict[str, Any]:
    return await _get_json("/transactions", _build_filter_params(**kwargs))


async def get_price_trends(**kwargs: Any) -> List[Dict[str, Any]]:
    return await _get_json("/price-trends", _build_filter_params(**kwargs))


async def get_district_prices(**kwargs: Any) -> List[Dict[str, Any]]:
    return await _get_json("/price-by-district", _build_filter_params(**kwargs))


async def get_median_price(**kwargs: Any) -> Dict[str, Any]:
    return await _get_json("/median-price", _build_filter_params(**kwargs))


async def get_area_snapshot(municipality_codes: str, **kwargs: Any) -> Dict[str, Any]:
    return await _get_json(
        "/area-snapshot",
        _build_filter_params(municipality_codes=municipality_codes, **kwargs),
    )


async def estimate_property_value(
    municipality_code: str, area_m2: float, **kwargs: Any
) -> Dict[str, Any]:
    params = {
        k: v
        for k, v in {"municipality_code": municipality_code, "area_m2": area_m2, **kwargs}.items()
        if v is not None
    }
    return await _get_json("/valuation", params)


async def list_prefectures() -> List[Dict[str, Any]]:
    return await _get_json("/prefectures")


async def list_municipalities(prefecture_code: str) -> List[Dict[str, Any]]:
    return await _get_json("/municipalities", {"prefecture_code": prefecture_code})


async def list_districts(municipality_codes: str) -> List[Dict[str, Any]]:
    return await _get_json("/districts", {"municipality_codes": municipality_codes})


async def list_property_types() -> List[str]:
    return await _get_json("/property-types")


async def list_structures() -> List[str]:
    return await _get_json("/structures")


async def list_floor_plans() -> List[str]:
    return await _get_json("/floor-plans")


async def get_statistics() -> Dict[str, Any]:
    return await _get_json("/stats/summary")
