"""Bidirectional URL query parameter encoding and restoration."""

from typing import Any, Dict, List, Mapping, Optional, Tuple
from urllib.parse import urlencode

from dashboard.config import CURRENCY_OPTIONS, TAB_NAMES

MULTI_SEP = "|"

QUALITY_CODE_TO_LABEL = {
    "excl": "Exclude Suspicious",
    "all": "Include All",
    "susp": "View Suspicious Only",
}
QUALITY_LABEL_TO_CODE = {v: k for k, v in QUALITY_CODE_TO_LABEL.items()}


def _split_multi(raw: Optional[str]) -> Optional[List[str]]:
    if not raw:
        return None
    sep = MULTI_SEP if MULTI_SEP in raw else ","
    items = [item.strip() for item in raw.split(sep) if item.strip()]
    return items or None


def _parse_int_range(raw: Optional[str]) -> Optional[Tuple[int, int]]:
    if not raw or "-" not in raw:
        return None
    parts = raw.split("-", 1)
    try:
        lo, hi = int(parts[0]), int(parts[1])
        return (min(lo, hi), max(lo, hi))
    except ValueError:
        return None


def get_current_tab_index(query_params: Mapping[str, Any]) -> int:
    """Resolve current tab index from query params (with legacy tab=map support)."""
    tab = query_params.get("tab", TAB_NAMES[0])
    if tab == "map":
        tab = "areas"
    if tab in TAB_NAMES:
        return TAB_NAMES.index(tab)
    return 0


def parse_url_filters(query_params: Mapping[str, Any]) -> Dict[str, Any]:
    """Parse URL query parameters into typed initial filter/display defaults."""
    prop_raw = query_params.get("prop")
    # Preserve labels that contain commas (e.g., "Pre-owned Condominiums, etc.")
    if prop_raw and MULTI_SEP not in prop_raw and prop_raw == "Pre-owned Condominiums, etc.":
        prop_list: Optional[List[str]] = [prop_raw]
    else:
        prop_list = _split_multi(prop_raw)

    cur = query_params.get("cur", "JPY")
    if cur not in CURRENCY_OPTIONS:
        cur = "JPY"

    qual_code = query_params.get("qual", "excl")
    quality_label = QUALITY_CODE_TO_LABEL.get(qual_code, "Exclude Suspicious")

    return {
        "pref": query_params.get("pref"),
        "muni": _split_multi(query_params.get("muni")),
        "dist": _split_multi(query_params.get("dist")),
        "prop": prop_list,
        "struct": _split_multi(query_params.get("struct")),
        "fp": _split_multi(query_params.get("fp")),
        "yr": _parse_int_range(query_params.get("yr")),
        "byr": _parse_int_range(query_params.get("byr")),
        "area": _parse_int_range(query_params.get("area")),
        "price": _parse_int_range(query_params.get("price")),
        "pm2": _parse_int_range(query_params.get("pm2")),
        "cur": cur,
        "tsubo": query_params.get("tsubo", "0") == "1",
        "cohort": query_params.get("cohort", "Building Age"),
        "qual": quality_label,
    }


def encode_share_query(
    filters: Dict[str, Any],
    tab_name: str,
    display_options: Optional[Dict[str, Any]] = None,
    base_url: Optional[str] = None,
) -> str:
    """Encode all active filter & display options into a shareable query string."""
    params: Dict[str, str] = {"tab": tab_name}

    if filters.get("prefecture_code"):
        params["pref"] = filters["prefecture_code"]
    if filters.get("municipality_codes"):
        params["muni"] = MULTI_SEP.join(filters["municipality_codes"])
    if filters.get("districts"):
        params["dist"] = MULTI_SEP.join(filters["districts"])
    if filters.get("property_types"):
        params["prop"] = MULTI_SEP.join(filters["property_types"])
    if filters.get("structures"):
        params["struct"] = MULTI_SEP.join(filters["structures"])
    if filters.get("floor_plans"):
        params["fp"] = MULTI_SEP.join(filters["floor_plans"])
    if filters.get("year_range"):
        params["yr"] = f"{filters['year_range'][0]}-{filters['year_range'][1]}"
    if filters.get("building_year_range"):
        params["byr"] = f"{filters['building_year_range'][0]}-{filters['building_year_range'][1]}"
    if filters.get("area_range"):
        params["area"] = f"{filters['area_range'][0]}-{filters['area_range'][1]}"
    if filters.get("price_range"):
        params["price"] = f"{filters['price_range'][0]}-{filters['price_range'][1]}"
    if filters.get("price_m2_range"):
        params["pm2"] = f"{filters['price_m2_range'][0]}-{filters['price_m2_range'][1]}"

    quality_mode = filters.get("quality_filter")
    if quality_mode and quality_mode != "exclude_critical":
        reverse = {"all": "all", "only_suspicious": "susp"}
        if quality_mode in reverse:
            params["qual"] = reverse[quality_mode]

    if display_options:
        if display_options.get("currency") and display_options["currency"] != "JPY":
            params["cur"] = display_options["currency"]
        if display_options.get("use_tsubo"):
            params["tsubo"] = "1"
        if display_options.get("cohort_type"):
            params["cohort"] = display_options["cohort_type"]

    query_string = urlencode(params)
    if base_url:
        return f"{base_url}?{query_string}"
    return f"?{query_string}"
