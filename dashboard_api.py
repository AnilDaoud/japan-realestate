"""
Dashboard JSON API Router
=========================
Dedicated REST endpoints backing the Vanilla JS frontend for all 9 dashboard
tabs (KPI banner, Charts, Area Comparison, Cohorts, Districts, Valuation,
Insights, and Data Audit). Mounted under ``/dashboard`` in ``api.py``.
"""

from collections import OrderedDict
from datetime import datetime
import math
import re
import threading
import time
from typing import Annotated, Any, Callable, Dict, Iterable, List, Literal, Optional, Sequence, Tuple

from fastapi import APIRouter, HTTPException, Query, Response

from api_security import logger
from db import SCHEMA_ERRORS, get_data_version
from snapshot_utils import CONDO_PROPERTY_TYPE

QualityFilter = Literal["exclude_critical", "include_all", "only_suspicious"]
CurrencyCode = Literal["JPY", "USD", "EUR", "GBP"]
FiniteOptFloat = Annotated[Optional[float], Query(allow_inf_nan=False)]
YearInt = Annotated[Optional[int], Query(ge=1900, le=2100)]

TSUBO_TO_M2 = 3.30579

INSIGHT_PROPERTY_TYPES = [
    "Pre-owned Condominiums, etc.",
    "Residential Land(Land Only)",
    "Pre-owned House",
    "Residential Land(Land and Building)",
]

INSIGHT_KEYS = {
    "renovation",
    "volume_price",
    "depreciation",
    "structure",
    "seasonality",
    "auction",
    "land_chars",
    "ward_rankings",
    "big_ticket",
    "zoning",
    "rural_surge",
    "city_comparison",
    "tokyo_premium",
    "fx_returns",
    "property_type",
}

_AGE_COHORT_OPTIONS = (5, 10, 15, 20, 25, 30, 35, 40, 50)

_SIZE_COHORT_PRESETS: List[Tuple[str, str, int, int]] = [
    ("compact", "Compact (≤30m2)", 0, 30),
    ("small", "Small (>30-50m2)", 30, 50),
    ("medium", "Medium (>50-70m2)", 50, 70),
    ("large", "Large (>70-100m2)", 70, 100),
    ("xl", "XL (>100m2)", 100, 9999),
]

_PRICE_COHORT_PRESETS: List[Tuple[str, str, int, int]] = [
    ("entry", "Entry (≤30M¥)", 0, 30),
    ("affordable", "Affordable (>30-50M¥)", 30, 50),
    ("mid", "Mid-range (>50-80M¥)", 50, 80),
    ("upper", "Upper (>80-120M¥)", 80, 120),
    ("premium", "Premium (>120-200M¥)", 120, 200),
    ("luxury", "Luxury (>200M¥)", 200, 9999),
]

_AUDIT_ISSUE_CONDITIONS = {
    "sentinel_9999": ("Sentinel area (9999)", "t.area_m2 = 9999"),
    "sentinel_8888": ("Sentinel area (8888)", "t.area_m2 = 8888"),
    "invalid_area": ("Invalid area (<= 0)", "t.area_m2 <= 0"),
    "extreme_low_price": ("Extreme low price (< 1000 JPY)", "t.trade_price < 1000"),
}

_PREF_CODE_RE = re.compile(r"^\d{2}$")
_MUNI_CODE_RE = re.compile(r"^\d{5}$")

_DISTRICT_CACHE_MAX = 128
_DISTRICT_CACHE_TTL = 3600
_district_cache_lock = threading.Lock()
_district_cache: "OrderedDict[str, Tuple[float, Any]]" = OrderedDict()


def _district_cached(key: str, loader: Callable[[], Dict[str, Any]]) -> Dict[str, Any]:
    """Bounded LRU+TTL cache isolated from api._ttl_cache to avoid cache thrashing."""
    key = f"{get_data_version()}|{key}"
    now = time.time()
    with _district_cache_lock:
        entry = _district_cache.get(key)
        if entry is not None:
            ts, value = entry
            if (now - ts) < _DISTRICT_CACHE_TTL:
                _district_cache.move_to_end(key)
                return value
            del _district_cache[key]

    value = loader()
    if not value.get("districts"):
        return value

    now_store = time.time()
    with _district_cache_lock:
        expired = [k for k, (ts, _) in _district_cache.items() if (now_store - ts) >= _DISTRICT_CACHE_TTL]
        for k in expired:
            del _district_cache[k]
        while len(_district_cache) >= _DISTRICT_CACHE_MAX:
            _district_cache.popitem(last=False)
        _district_cache[key] = (now_store, value)
        _district_cache.move_to_end(key)
    return value


def _escape_like(term: str) -> str:
    """Escape SQL LIKE/ILIKE wildcards and backslash escape character."""
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


# =============================================================================
# VALIDATION & MATH HELPERS
# =============================================================================


def _to_int(val: Any) -> Optional[int]:
    if val is None:
        return None
    return int(val)


def _to_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    return float(val)


def _validate_pref(code: Optional[str]) -> Optional[str]:
    if code is None or not str(code).strip():
        return None
    cleaned = str(code).strip()
    if not _PREF_CODE_RE.match(cleaned):
        raise HTTPException(
            status_code=400,
            detail="Invalid prefecture_code (expected 2 digits, e.g. '13')",
        )
    return cleaned


def _parse_muni_codes(raw: Optional[str], max_items: int = 50) -> List[str]:
    if raw is None or not str(raw).strip():
        return []
    codes: List[str] = []
    for item in str(raw).split(","):
        token = item.strip()
        if not token:
            continue
        if not _MUNI_CODE_RE.fullmatch(token):
            raise HTTPException(
                status_code=400,
                detail=f"Invalid municipality code '{token}' (expected 5 digits)",
            )
        if token not in codes:
            codes.append(token)
    if len(codes) > max_items:
        raise HTTPException(
            status_code=400,
            detail=f"Too many municipality codes (max {max_items})",
        )
    return codes


def _to_q_idx(year: int, quarter: int) -> int:
    return int(year) * 4 + (int(quarter) - 1)


def _from_q_idx(q_idx: int) -> Tuple[int, int]:
    return (q_idx // 4, (q_idx % 4) + 1)


def _format_ttm_window(end_year: int, end_quarter: int) -> str:
    start_yr, start_q = _from_q_idx(_to_q_idx(end_year, end_quarter) - 3)
    return f"{start_yr} Q{start_q}–{end_year} Q{end_quarter}"


def _quantile(sorted_vals: List[float], q: float) -> float:
    """Linear-interpolated quantile matching pandas.Series.quantile(q)."""
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    idx = (len(sorted_vals) - 1) * q
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return float(sorted_vals[lo])
    return float(sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (idx - lo))


def _invert_matrix(mat: List[List[float]]) -> Optional[List[List[float]]]:
    """Invert a small square matrix via Gauss-Jordan elimination with partial pivoting."""
    n = len(mat)
    aug = [list(row) + [1.0 if i == j else 0.0 for j in range(n)] for i, row in enumerate(mat)]

    for p in range(n):
        max_row = max(range(p, n), key=lambda r: abs(aug[r][p]))
        if abs(aug[max_row][p]) < 1e-12:
            return None
        if max_row != p:
            aug[p], aug[max_row] = aug[max_row], aug[p]

        pivot = aug[p][p]
        for j in range(2 * n):
            aug[p][j] /= pivot

        for r in range(n):
            if r == p:
                continue
            factor = aug[r][p]
            if factor == 0.0:
                continue
            for j in range(2 * n):
                aug[r][j] -= factor * aug[p][j]

    return [row[n:] for row in aug]


def _hedonic_ols(rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Pure-Python OLS on comparables: adj_unit_price ~ 1 + building_age + area_m2 + is_renovated."""
    valid_rows: List[Tuple[float, float, float, float]] = []
    for row in rows:
        up = row.get("adj_unit_price")
        age = row.get("building_age")
        area = row.get("area_m2")
        if up is None or age is None or area is None:
            continue
        is_ren = 1.0 if row.get("renovation") == "Done" else 0.0
        valid_rows.append((float(up), float(age), float(area), is_ren))

    n = len(valid_rows)
    if n < 20:
        return None

    factor_meta = [
        ("building_age", "Building Age (+1 yr)", 1),
        ("area_m2", "Floor Area (+1 m²)", 2),
        ("is_renovated", "Renovated (Done)", 3),
    ]
    active_factors = [
        (key, label, col_idx)
        for key, label, col_idx in factor_meta
        if len({r[col_idx] for r in valid_rows}) > 1
    ]
    if not active_factors:
        return None

    k = 1 + len(active_factors)
    if n <= k:
        return None

    design_x: List[List[float]] = []
    y_vals: List[float] = []
    for r in valid_rows:
        y_vals.append(r[0])
        design_x.append([1.0] + [r[col_idx] for _, _, col_idx in active_factors])

    xtx = [[0.0] * k for _ in range(k)]
    xty = [0.0] * k
    for xi, yi in zip(design_x, y_vals):
        for a in range(k):
            xty[a] += xi[a] * yi
            for b in range(k):
                xtx[a][b] += xi[a] * xi[b]

    inv_xtx = _invert_matrix(xtx)
    if inv_xtx is None:
        return None

    beta = [sum(inv_xtx[a][b] * xty[b] for b in range(k)) for a in range(k)]

    y_mean = sum(y_vals) / n
    rss = 0.0
    tss = 0.0
    for xi, yi in zip(design_x, y_vals):
        y_hat = sum(beta[j] * xi[j] for j in range(k))
        err = yi - y_hat
        rss += err * err
        diff = yi - y_mean
        tss += diff * diff

    r_squared = 1.0 - (rss / tss) if tss > 0 else 0.0
    sigma2 = rss / (n - k)

    stats_by_key: Dict[str, Tuple[float, float]] = {}
    for offset, (key, _, _) in enumerate(active_factors, start=1):
        se = math.sqrt(max(0.0, sigma2 * inv_xtx[offset][offset]))
        t_stat = (beta[offset] / se) if se > 0 else 0.0
        p_val = math.erfc(abs(t_stat) / math.sqrt(2.0)) if se > 0 else 1.0
        stats_by_key[key] = (float(beta[offset]), float(p_val))

    return {
        "n": n,
        "r_squared": round(float(r_squared), 4),
        "factors": [
            {
                "key": key,
                "label": label,
                "impact_jpy_m2": round(stats_by_key.get(key, (0.0, 1.0))[0], 1),
                "p_value": round(stats_by_key.get(key, (0.0, 1.0))[1], 4),
            }
            for key, label, _ in factor_meta
        ],
    }


def _quality_clause_sql(quality_filter: QualityFilter, table_alias: str = "t.") -> str:
    if quality_filter == "exclude_critical":
        return (
            f" AND {table_alias}area_m2 IS NOT NULL"
            f" AND {table_alias}area_m2 NOT IN (9999, 8888)"
            f" AND {table_alias}area_m2 > 0"
            f" AND {table_alias}trade_price >= 1000"
        )
    if quality_filter == "only_suspicious":
        return (
            f" AND ({table_alias}area_m2 IN (9999, 8888)"
            f" OR {table_alias}area_m2 <= 0"
            f" OR {table_alias}trade_price < 1000)"
        )
    return ""


def _in_placeholders(values: Sequence[Any]) -> str:
    """Return comma-separated '?' placeholders matching a non-empty parameter sequence."""
    return ",".join(["?"] * len(values))


def _location_clause_sql(
    prefecture_code: Optional[str],
    municipality_codes: Optional[List[str]],
    table_alias: str = "t.",
) -> Tuple[str, List[Any]]:
    params: List[Any] = []
    clause = ""
    if prefecture_code:
        clause += f" AND {table_alias}prefecture_code = ?"
        params.append(prefecture_code)
        if municipality_codes:
            clause += f" AND {table_alias}municipality_code IN ({_in_placeholders(municipality_codes)})"
            params.extend(municipality_codes)
    return clause, params


def _has_no_advanced_filters(filters: Dict[str, Any]) -> bool:
    if filters.get("quality_filter", "exclude_critical") != "exclude_critical":
        return False
    return not any(
        filters.get(k) is not None and filters.get(k) != []
        for k in (
            "districts",
            "structures",
            "floor_plans",
            "building_year_min",
            "building_year_max",
            "price_min",
            "price_max",
            "unit_price_min",
            "unit_price_max",
            "area_min",
            "area_max",
        )
    )


def _build_where_conditions(
    filters: Dict[str, Any],
    table_alias: str = "t.",
    exclude: Iterable[str] = (),
) -> Tuple[List[str], List[Any]]:
    """Build parameterized WHERE conditions matching dashboard/db.py:build_where_conditions."""
    excluded = set(exclude)
    col = lambda name: f"{table_alias}{name}"

    conditions: List[str] = [
        f"{col('unit_price')} IS NOT NULL",
        f"{col('unit_price')} > 0",
        f"{col('unit_price')} < 50000000",
    ]
    params: List[Any] = []

    if "prefecture_code" not in excluded and filters.get("prefecture_code"):
        conditions.append(f"{col('prefecture_code')} = ?")
        params.append(filters["prefecture_code"])

    if "municipality_codes" not in excluded:
        munis = filters.get("municipality_codes") or []
        if munis:
            conditions.append(f"{col('municipality_code')} IN ({_in_placeholders(munis)})")
            params.extend(munis)
        elif filters.get("no_municipality_data"):
            conditions.append(f"{col('municipality_code')} IS NULL")

    if "districts" not in excluded and filters.get("districts"):
        vals = filters["districts"]
        conditions.append(f"{col('district_name')} IN ({_in_placeholders(vals)})")
        params.extend(vals)

    if "property_types" not in excluded and filters.get("property_types"):
        vals = filters["property_types"]
        conditions.append(f"{col('property_type_raw')} IN ({_in_placeholders(vals)})")
        params.extend(vals)

    if "structures" not in excluded and filters.get("structures"):
        vals = filters["structures"]
        conditions.append(f"{col('structure')} IN ({_in_placeholders(vals)})")
        params.extend(vals)

    if "floor_plans" not in excluded and filters.get("floor_plans"):
        vals = filters["floor_plans"]
        conditions.append(f"{col('floor_plan')} IN ({_in_placeholders(vals)})")
        params.extend(vals)

    if "year_range" not in excluded:
        yr_min = filters.get("year_min")
        yr_max = filters.get("year_max")
        if yr_min is not None and yr_max is not None:
            conditions.append(f"{col('transaction_year')} BETWEEN ? AND ?")
            params.extend([int(yr_min), int(yr_max)])
        elif yr_min is not None:
            conditions.append(f"{col('transaction_year')} >= ?")
            params.append(int(yr_min))
        elif yr_max is not None:
            conditions.append(f"{col('transaction_year')} <= ?")
            params.append(int(yr_max))

    for col_name, lo_key, hi_key in (
        ("building_year", "building_year_min", "building_year_max"),
        ("trade_price", "price_min", "price_max"),
        ("unit_price", "unit_price_min", "unit_price_max"),
        ("area_m2", "area_min", "area_max"),
    ):
        lo = filters.get(lo_key)
        hi = filters.get(hi_key)
        if lo is not None and hi is not None:
            conditions.append(f"{col(col_name)} BETWEEN ? AND ?")
            params.extend([lo, hi])
        elif lo is not None:
            conditions.append(f"{col(col_name)} >= ?")
            params.append(lo)
        elif hi is not None:
            conditions.append(f"{col(col_name)} <= ?")
            params.append(hi)

    if "quality_filter" not in excluded:
        qmode = filters.get("quality_filter", "exclude_critical")
        if qmode == "exclude_critical":
            conditions.append(
                f"{col('area_m2')} IS NOT NULL AND {col('area_m2')} NOT IN (9999, 8888) "
                f"AND {col('area_m2')} > 0 AND {col('trade_price')} >= 1000"
            )
        elif qmode == "only_suspicious":
            conditions.append(
                f"({col('area_m2')} IN (9999, 8888) OR {col('area_m2')} <= 0 OR {col('trade_price')} < 1000)"
            )

    return conditions, params


# =============================================================================
# ROUTER FACTORY
# =============================================================================


def create_dashboard_router(
    *,
    run_query: Callable[..., List[Dict[str, Any]]],
    cached: Callable[..., Any],
    parse_csv_values: Callable[..., Optional[List[str]]],
    get_property_types: Callable[[], List[str]],
    get_structures: Callable[[], List[str]],
    get_floor_plans: Callable[[], List[str]],
    get_year_range: Callable[[], Dict[str, Any]],
    get_building_year_range: Callable[[], Dict[str, Any]],
) -> APIRouter:
    """Build and configure the ``/dashboard`` API router."""
    router = APIRouter(prefix="/dashboard", tags=["Dashboard"])

    def _effective_year_range(
        year_min: Optional[int], year_max: Optional[int]
    ) -> Tuple[int, int]:
        yr_info = get_year_range() or {}
        db_min = int(yr_info.get("min_year") or 2005)
        db_max = int(yr_info.get("max_year") or datetime.now().year)
        lo = int(year_min) if year_min is not None else db_min
        hi = int(year_max) if year_max is not None else db_max
        return lo, hi

    def _parse_filters(
        *,
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: Optional[int] = None,
        year_max: Optional[int] = None,
        building_year_min: Optional[int] = None,
        building_year_max: Optional[int] = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
    ) -> Dict[str, Any]:
        pref = _validate_pref(prefecture_code)
        munis = _parse_muni_codes(municipality_codes)
        if munis and not pref:
            raise HTTPException(
                status_code=400,
                detail="prefecture_code is required when municipality_codes is provided",
            )
        prop_list = (
            parse_csv_values(property_types, get_property_types()) or []
            if property_types
            else []
        )
        dist_list = parse_csv_values(districts) or [] if districts else []
        struct_list = parse_csv_values(structures) or [] if structures else []
        plan_list = parse_csv_values(floor_plans) or [] if floor_plans else []
        for field_name, val in (
            ("price_min", price_min),
            ("price_max", price_max),
            ("unit_price_min", unit_price_min),
            ("unit_price_max", unit_price_max),
            ("area_min", area_min),
            ("area_max", area_max),
        ):
            if val is not None and not math.isfinite(val):
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid {field_name}: must be a finite number",
                )
        eff_lo, eff_hi = _effective_year_range(year_min, year_max)
        return {
            "prefecture_code": pref,
            "municipality_codes": munis,
            "no_municipality_data": no_municipality_data,
            "districts": dist_list,
            "property_types": prop_list,
            "structures": struct_list,
            "floor_plans": plan_list,
            "year_min": year_min,
            "year_max": year_max,
            "effective_year_range": (eff_lo, eff_hi),
            "building_year_min": building_year_min,
            "building_year_max": building_year_max,
            "price_min": price_min,
            "price_max": price_max,
            "unit_price_min": unit_price_min,
            "unit_price_max": unit_price_max,
            "area_min": area_min,
            "area_max": area_max,
            "quality_filter": quality_filter,
        }

    def _load_fx_rates_data() -> Dict[str, Any]:
        def _load():
            rows = run_query(
                """
                SELECT currency, year, quarter, rate
                FROM fx_rates
                ORDER BY currency, year, quarter
                """
            )
            historical: Dict[str, Dict[str, float]] = {}
            current: Dict[str, float] = {"JPY": 1.0}
            latest_key: Dict[str, Tuple[int, int]] = {}
            for r in rows:
                cur = r["currency"]
                yr = int(r["year"])
                qtr = int(r["quarter"])
                rate = float(r["rate"])
                historical.setdefault(cur, {})[f"{yr}-Q{qtr}"] = rate
                if cur not in latest_key or (yr, qtr) > latest_key[cur]:
                    latest_key[cur] = (yr, qtr)
                    current[cur] = rate
            return {"historical": historical, "current": current}

        return cached("dashboard:fx_rates", _load)

    def _resolve_latest_quarter(
        filters: Dict[str, Any],
        exclude: Tuple[str, ...] = (),
    ) -> Tuple[Optional[int], Optional[int]]:
        excluded = set(exclude)
        pref = None if "prefecture_code" in excluded else filters.get("prefecture_code")
        munis = [] if "municipality_codes" in excluded else (filters.get("municipality_codes") or [])
        no_muni = False if "municipality_codes" in excluded else bool(filters.get("no_municipality_data"))
        props = filters.get("property_types") or []
        yr_lo, yr_hi = filters["effective_year_range"]

        mv_check_ok = (
            filters.get("quality_filter", "exclude_critical") == "exclude_critical"
            and not any(
                filters.get(k) is not None and filters.get(k) != []
                for k in (
                    "structures",
                    "floor_plans",
                    "building_year_min",
                    "building_year_max",
                    "price_min",
                    "price_max",
                    "unit_price_min",
                    "unit_price_max",
                    "area_min",
                    "area_max",
                )
            )
            and ("districts" in excluded or not filters.get("districts"))
        )

        if mv_check_ok:
            try:
                mv_rows = None
                # Fast path for fully default filters: the WHERE clause then holds
                # only the default quality guards and the year range, so the
                # latest quarter is simply the max non-null quarter in
                # mv_quarterly_counts -- no full scan of transactions.
                if not pref and not munis and not no_muni and not props:
                    mv_rows = run_query(
                        """
                        SELECT transaction_year, transaction_quarter
                        FROM mv_quarterly_counts
                        WHERE transaction_quarter IS NOT NULL
                          AND transaction_year BETWEEN ? AND ?
                        ORDER BY transaction_year DESC, transaction_quarter DESC
                        LIMIT 1
                        """,
                        (yr_lo, yr_hi),
                        reraise_schema_errors=True,
                    )
                    if not mv_rows:
                        return None, None
                    return int(mv_rows[0]["transaction_year"]), int(mv_rows[0]["transaction_quarter"])
                if "prefecture_code" in excluded and len(props) <= 1:
                    if not props:
                        mv_rows = run_query(
                            """
                            SELECT transaction_year, transaction_quarter
                            FROM mv_prefecture_trends
                            WHERE is_all_types = TRUE
                              AND transaction_year BETWEEN ? AND ?
                            ORDER BY transaction_year DESC, transaction_quarter DESC
                            LIMIT 1
                            """,
                            (yr_lo, yr_hi),
                            reraise_schema_errors=True,
                        )
                    else:
                        mv_rows = run_query(
                            """
                            SELECT transaction_year, transaction_quarter
                            FROM mv_prefecture_trends
                            WHERE is_all_types = FALSE
                              AND property_type_raw = ?
                              AND transaction_year BETWEEN ? AND ?
                            ORDER BY transaction_year DESC, transaction_quarter DESC
                            LIMIT 1
                            """,
                            (props[0], yr_lo, yr_hi),
                            reraise_schema_errors=True,
                        )
                elif pref and len(props) == 1 and len(munis) == 1:
                    mv_rows = run_query(
                        """
                        SELECT transaction_year, transaction_quarter
                        FROM mv_price_trends
                        WHERE prefecture_code = ?
                          AND municipality_code = ?
                          AND property_type_raw = ?
                          AND property_type_key IS NOT NULL
                          AND transaction_year BETWEEN ? AND ?
                        ORDER BY transaction_year DESC, transaction_quarter DESC
                        LIMIT 1
                        """,
                        (pref, munis[0], props[0], yr_lo, yr_hi),
                        reraise_schema_errors=True,
                    )
                elif pref and len(props) == 1 and no_muni and not munis:
                    mv_rows = run_query(
                        """
                        SELECT transaction_year, transaction_quarter
                        FROM mv_price_trends
                        WHERE prefecture_code = ?
                          AND municipality_code IS NULL
                          AND property_type_raw = ?
                          AND property_type_key IS NOT NULL
                          AND transaction_year BETWEEN ? AND ?
                        ORDER BY transaction_year DESC, transaction_quarter DESC
                        LIMIT 1
                        """,
                        (pref, props[0], yr_lo, yr_hi),
                        reraise_schema_errors=True,
                    )
                elif pref and not munis and not no_muni and len(props) <= 1:
                    if not props:
                        mv_rows = run_query(
                            """
                            SELECT transaction_year, transaction_quarter
                            FROM mv_prefecture_trends
                            WHERE prefecture_code = ?
                              AND is_all_types = TRUE
                              AND transaction_year BETWEEN ? AND ?
                            ORDER BY transaction_year DESC, transaction_quarter DESC
                            LIMIT 1
                            """,
                            (pref, yr_lo, yr_hi),
                            reraise_schema_errors=True,
                        )
                    else:
                        mv_rows = run_query(
                            """
                            SELECT transaction_year, transaction_quarter
                            FROM mv_prefecture_trends
                            WHERE prefecture_code = ?
                              AND is_all_types = FALSE
                              AND property_type_raw = ?
                              AND transaction_year BETWEEN ? AND ?
                            ORDER BY transaction_year DESC, transaction_quarter DESC
                            LIMIT 1
                            """,
                            (pref, props[0], yr_lo, yr_hi),
                            reraise_schema_errors=True,
                        )

                if mv_rows is not None:
                    if not mv_rows:
                        return None, None
                    return int(mv_rows[0]["transaction_year"]), int(mv_rows[0]["transaction_quarter"])
            except SCHEMA_ERRORS:
                logger.warning("MV fast path unavailable in _resolve_latest_quarter; falling back to transactions")

        conditions, params = _build_where_conditions(filters, table_alias="t.", exclude=exclude)
        conditions.append("t.transaction_quarter IS NOT NULL")
        rows = run_query(
            f"""
            SELECT t.transaction_year, t.transaction_quarter
            FROM transactions t
            WHERE {" AND ".join(conditions)}
            ORDER BY t.transaction_year DESC, t.transaction_quarter DESC NULLS LAST
            LIMIT 1
            """,
            tuple(params),
        )
        if not rows:
            return None, None
        return int(rows[0]["transaction_year"]), int(rows[0]["transaction_quarter"])

    def _load_db_stats() -> Optional[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        try:
            rows = run_query(
                """
                SELECT transaction_year, transaction_quarter, count
                FROM mv_quarterly_counts
                WHERE transaction_quarter IS NOT NULL
                ORDER BY transaction_year DESC, transaction_quarter DESC NULLS LAST
                """,
                reraise_schema_errors=True,
            )
        except SCHEMA_ERRORS:
            logger.warning("mv_quarterly_counts unavailable; falling back to transactions")
        if not rows:
            rows = run_query(
                """
                SELECT transaction_year, transaction_quarter, COUNT(*) as count
                FROM transactions
                WHERE transaction_quarter IS NOT NULL
                GROUP BY transaction_year, transaction_quarter
                ORDER BY transaction_year DESC, transaction_quarter DESC NULLS LAST
                """
            )
        if not rows:
            return None

        quarterly = [
            {
                "transaction_year": int(r["transaction_year"]),
                "transaction_quarter": int(r["transaction_quarter"]),
                "count": int(r["count"]),
            }
            for r in rows
        ]
        yearly_totals: Dict[int, int] = {}
        for item in quarterly:
            yr = item["transaction_year"]
            yearly_totals[yr] = yearly_totals.get(yr, 0) + item["count"]

        yearly = [
            {"transaction_year": yr, "count": cnt}
            for yr, cnt in sorted(yearly_totals.items(), reverse=True)
        ]
        latest = quarterly[0]
        return {
            "latest_year": latest["transaction_year"],
            "latest_quarter": latest["transaction_quarter"],
            "latest_count": latest["count"],
            "total_records": sum(yearly_totals.values()),
            "yearly": yearly,
            "quarterly": quarterly,
        }

    def _load_metadata() -> Dict[str, str]:
        try:
            rows = run_query("SELECT key, value FROM metadata", reraise_schema_errors=True)
            return {str(r["key"]): str(r["value"]) for r in rows if r.get("key") is not None}
        except SCHEMA_ERRORS:
            return {}

    # -------------------------------------------------------------------------
    # 1. BOOTSTRAP & SIDEBAR OPTIONS
    # -------------------------------------------------------------------------

    @router.get("/bootstrap")
    def get_bootstrap():
        """Initial payload for dashboard sidebar, defaults, FX rates, and DB span."""
        def _load():
            db_stats = _load_db_stats() or {}
            yr_range = get_year_range() or {}
            build_yr_range = get_building_year_range() or {}

            min_yr = _to_int(yr_range.get("min_year")) or 2005
            max_yr = _to_int(yr_range.get("max_year")) or datetime.now().year

            pref_rows: List[Dict[str, Any]] = []
            try:
                pref_rows = run_query(
                    """
                    SELECT code, name
                    FROM mv_filter_options
                    WHERE filter_type = 'prefecture'
                    ORDER BY code
                    """,
                    reraise_schema_errors=True,
                )
            except SCHEMA_ERRORS:
                logger.warning("mv_filter_options unavailable; falling back to prefectures")
            if not pref_rows:
                pref_rows = run_query(
                    """
                    SELECT DISTINCT p.code, p.name_en as name
                    FROM prefectures p
                    JOIN transactions t ON t.prefecture_code = p.code
                    ORDER BY p.code
                    """
                )

            return {
                "total_records": db_stats.get("total_records", 0),
                "latest_year": db_stats.get("latest_year"),
                "latest_quarter": db_stats.get("latest_quarter"),
                "year_range": {"min_year": min_yr, "max_year": max_yr},
                "building_year_range": {
                    "min_year": _to_int(build_yr_range.get("min_year")),
                    "max_year": _to_int(build_yr_range.get("max_year")),
                },
                "prefectures": [{"code": r["code"], "name": r["name"]} for r in pref_rows],
                "property_types": get_property_types(),
                "structures": get_structures(),
                "floor_plans": get_floor_plans(),
                "fx_rates": _load_fx_rates_data(),
                "metadata": _load_metadata(),
                "default_filters": {
                    "prefecture_code": "13",
                    "municipality_codes": ["13103"],
                    "property_types": [CONDO_PROPERTY_TYPE],
                    "year_range": [min_yr, max_yr],
                    "quality_filter": "exclude_critical",
                },
            }

        return cached("dashboard:bootstrap", _load)

    @router.get("/municipalities")
    def get_dashboard_municipalities(prefecture_code: str):
        """List active municipalities for a prefecture using mv_municipality_options."""
        pref = _validate_pref(prefecture_code)
        if not pref:
            raise HTTPException(status_code=400, detail="prefecture_code is required")

        def _load():
            rows: List[Dict[str, Any]]
            try:
                rows = run_query(
                    """
                    SELECT municipality_code AS code, name
                    FROM mv_municipality_options
                    WHERE prefecture_code = ?
                    ORDER BY name
                    """,
                    (pref,),
                    reraise_schema_errors=True,
                )
            except SCHEMA_ERRORS:
                logger.warning("mv_municipality_options unavailable; falling back to municipalities")
                rows = run_query(
                    """
                    SELECT DISTINCT m.code, COALESCE(m.name_en, m.name_ja) as name
                    FROM municipalities m
                    WHERE m.prefecture_code = ?
                      AND EXISTS (SELECT 1 FROM transactions t WHERE t.municipality_code = m.code)
                    ORDER BY name
                    """,
                    (pref,),
                )
            return {
                "prefecture_code": pref,
                "has_municipality_data": bool(rows),
                "municipalities": [{"code": r["code"], "name": r["name"]} for r in rows],
            }

        return cached(f"dashboard:munis:{pref}", _load)

    @router.get("/districts")
    def get_dashboard_districts(
        municipality_codes: Optional[str] = None,
        prefecture_code: Optional[str] = None,
        search: Optional[str] = None,
    ):
        """List districts for selected municipalities, no-municipality prefectures, or prefix search."""
        munis = _parse_muni_codes(municipality_codes) if municipality_codes else []
        pref = _validate_pref(prefecture_code) if prefecture_code else None
        term = search.strip() if search else ""

        if munis:
            sorted_munis = tuple(sorted(munis))
            cache_key = f"dashboard:districts:munis:{','.join(sorted_munis)}"

            def _load_munis():
                muni_list = list(sorted_munis)
                muni_ph = _in_placeholders(muni_list)
                try:
                    rows = run_query(
                        f"""
                        SELECT district_name, SUM(tx_count)::BIGINT AS tx_count
                        FROM mv_district_options
                        WHERE municipality_code IN ({muni_ph})
                        GROUP BY district_name
                        ORDER BY district_name
                        """,
                        tuple(muni_list),
                        reraise_schema_errors=True,
                    )
                except SCHEMA_ERRORS:
                    logger.warning("mv_district_options unavailable; falling back to transactions")
                    rows = run_query(
                        f"""
                        SELECT district_name, COUNT(*) as tx_count
                        FROM transactions
                        WHERE municipality_code IN ({muni_ph})
                          AND district_name IS NOT NULL
                          AND district_name != ''
                        GROUP BY district_name
                        ORDER BY district_name
                        """,
                        tuple(muni_list),
                    )
                return {
                    "districts": [
                        {"district_name": r["district_name"], "tx_count": int(r["tx_count"])}
                        for r in rows
                    ]
                }

            return _district_cached(cache_key, _load_munis)

        if pref and term:
            non_wild = re.sub(r"[%_\\]+", "", term)
            if len(non_wild) < 2:
                raise HTTPException(
                    status_code=400,
                    detail="search must contain at least 2 non-wildcard characters",
                )
            like_pattern = f"%{_escape_like(term)}%"
            try:
                rows = run_query(
                    """
                    SELECT district_name, SUM(tx_count)::BIGINT AS tx_count
                    FROM mv_district_options
                    WHERE prefecture_code = ?
                      AND district_name ILIKE ? ESCAPE '\\'
                    GROUP BY district_name
                    ORDER BY tx_count DESC
                    LIMIT 50
                    """,
                    (pref, like_pattern),
                    reraise_schema_errors=True,
                )
            except SCHEMA_ERRORS:
                logger.warning("mv_district_options unavailable; falling back to transactions")
                rows = run_query(
                    """
                    SELECT district_name, COUNT(*) as tx_count
                    FROM transactions
                    WHERE prefecture_code = ?
                      AND district_name IS NOT NULL
                      AND district_name != ''
                      AND district_name ILIKE ? ESCAPE '\\'
                    GROUP BY district_name
                    ORDER BY tx_count DESC
                    LIMIT 50
                    """,
                    (pref, like_pattern),
                )
            return {
                "districts": [
                    {"district_name": r["district_name"], "tx_count": int(r["tx_count"])}
                    for r in rows
                ]
            }

        if pref and not term:
            cache_key = f"dashboard:districts:pref_null:{pref}"

            def _load_pref():
                try:
                    rows = run_query(
                        """
                        SELECT district_name, tx_count
                        FROM mv_district_options
                        WHERE prefecture_code = ?
                          AND municipality_code IS NULL
                        ORDER BY district_name
                        LIMIT 500
                        """,
                        (pref,),
                        reraise_schema_errors=True,
                    )
                except SCHEMA_ERRORS:
                    logger.warning("mv_district_options unavailable; falling back to transactions")
                    rows = run_query(
                        """
                        SELECT district_name, COUNT(*) as tx_count
                        FROM transactions
                        WHERE prefecture_code = ?
                          AND municipality_code IS NULL
                          AND district_name IS NOT NULL
                          AND district_name != ''
                        GROUP BY district_name
                        ORDER BY district_name
                        LIMIT 500
                        """,
                        (pref,),
                    )
                return {
                    "districts": [
                        {"district_name": r["district_name"], "tx_count": int(r["tx_count"])}
                        for r in rows
                    ]
                }

            return _district_cached(cache_key, _load_pref)

        raise HTTPException(
            status_code=400,
            detail="Provide municipality_codes, prefecture_code, or prefecture_code + search (min 2 chars)",
        )

    # -------------------------------------------------------------------------
    # 2. TOP KPI SUMMARY BANNER
    # -------------------------------------------------------------------------

    @router.get("/summary")
    def get_dashboard_summary(
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
        building_year_min: YearInt = None,
        building_year_max: YearInt = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
    ):
        """Top KPI strip: matching count, period median, and TTM YoY change."""
        filters = _parse_filters(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            no_municipality_data=no_municipality_data,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            price_min=price_min,
            price_max=price_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            area_min=area_min,
            area_max=area_max,
            quality_filter=quality_filter,
        )

        conds, params = _build_where_conditions(filters, table_alias="t.")
        period_rows = run_query(
            f"""
            SELECT
                COUNT(*) as count,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as median_unit_price
            FROM transactions t
            WHERE {" AND ".join(conds)}
            """,
            tuple(params),
        )
        matching_count = int(period_rows[0]["count"] or 0) if period_rows else 0
        period_med = (
            float(period_rows[0]["median_unit_price"])
            if period_rows and period_rows[0].get("median_unit_price") is not None
            else 0.0
        )

        latest_year, latest_quarter = _resolve_latest_quarter(filters)
        if latest_year is None or latest_quarter is None:
            return {
                "matching_transactions": matching_count,
                "period_median_price_m2": period_med,
                "ttm_median_price_m2": None,
                "ttm_prev_median_price_m2": None,
                "ttm_window": None,
                "ttm_prev_window": None,
                "latest_year": None,
                "latest_quarter": None,
                "yoy_pct": None,
            }

        end_q = _to_q_idx(latest_year, latest_quarter)
        cur_lo, cur_hi = end_q - 3, end_q
        prev_lo, prev_hi = end_q - 7, end_q - 4
        min_yr = _from_q_idx(prev_lo)[0]

        no_yr_conds, no_yr_params = _build_where_conditions(
            filters, table_alias="t.", exclude=("year_range",)
        )
        no_yr_conds.append("t.transaction_quarter IS NOT NULL")
        no_yr_conds.append("t.transaction_year BETWEEN ? AND ?")
        no_yr_params.extend([min_yr, latest_year])

        q_expr = "(t.transaction_year * 4 + t.transaction_quarter - 1)"
        yoy_rows = run_query(
            f"""
            SELECT
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN ? AND ?) as cur_median,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN ? AND ?) as prev_median
            FROM transactions t
            WHERE {" AND ".join(no_yr_conds)}
            """,
            (cur_lo, cur_hi, prev_lo, prev_hi, *no_yr_params),
        )

        cur_med = (
            float(yoy_rows[0]["cur_median"])
            if yoy_rows and yoy_rows[0].get("cur_median") is not None
            else None
        )
        prev_med = (
            float(yoy_rows[0]["prev_median"])
            if yoy_rows and yoy_rows[0].get("prev_median") is not None
            else None
        )
        yoy_pct = (
            ((cur_med - prev_med) / prev_med * 100.0)
            if cur_med is not None and prev_med is not None and prev_med > 0
            else None
        )
        return {
            "matching_transactions": matching_count,
            "period_median_price_m2": period_med,
            "ttm_median_price_m2": cur_med,
            "ttm_prev_median_price_m2": prev_med,
            "ttm_window": _format_ttm_window(latest_year, latest_quarter),
            "ttm_prev_window": _format_ttm_window(*_from_q_idx(prev_hi)),
            "latest_year": latest_year,
            "latest_quarter": latest_quarter,
            "yoy_pct": round(yoy_pct, 4) if yoy_pct is not None else None,
        }

    # -------------------------------------------------------------------------
    # 3. CHARTS TAB (TRENDS, HISTOGRAM, SCATTER)
    # -------------------------------------------------------------------------

    @router.get("/charts/trends")
    def get_dashboard_trends(
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
        building_year_min: YearInt = None,
        building_year_max: YearInt = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
        frequency: Literal["Quarterly", "Yearly"] = "Quarterly",
        by_municipality: bool = False,
    ):
        """Time-series price & volume trends (MV-accelerated when possible)."""
        filters = _parse_filters(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            no_municipality_data=no_municipality_data,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            price_min=price_min,
            price_max=price_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            area_min=area_min,
            area_max=area_max,
            quality_filter=quality_filter,
        )

        pref = filters.get("prefecture_code")
        rows: Optional[List[Dict[str, Any]]] = None

        if frequency == "Quarterly" and _has_no_advanced_filters(filters) and pref:
            yr_lo, yr_hi = filters["effective_year_range"]
            munis = filters.get("municipality_codes") or []
            props = filters.get("property_types") or []
            no_muni = bool(filters.get("no_municipality_data"))
            try:
                if len(props) == 1 and (
                    len(munis) == 1
                    or (len(munis) >= 2 and by_municipality)
                    or (no_muni and not munis and not by_municipality)
                ):
                    muni_cols = (
                        "t.municipality_code, COALESCE(m.name_en, m.name_ja) as ward, "
                        if by_municipality
                        else ""
                    )
                    muni_join = (
                        "LEFT JOIN municipalities m ON t.municipality_code = m.code "
                        if by_municipality
                        else ""
                    )
                    order_by = "t.transaction_year, t.transaction_quarter" + (
                        ", ward" if by_municipality else ""
                    )
                    if munis:
                        muni_ph = _in_placeholders(munis)
                        rows = run_query(
                            f"""
                            SELECT
                                {muni_cols}
                                t.transaction_year,
                                t.transaction_quarter,
                                t.transaction_count,
                                ROUND(t.avg_price_m2) as avg_price_m2,
                                t.median_price_m2::DOUBLE PRECISION as median_price_m2,
                                ROUND(t.avg_price) as avg_price
                            FROM mv_price_trends t
                            {muni_join}
                            WHERE t.prefecture_code = ?
                              AND t.municipality_code IN ({muni_ph})
                              AND t.property_type_raw = ?
                              AND t.property_type_key IS NOT NULL
                              AND t.transaction_year BETWEEN ? AND ?
                            ORDER BY {order_by}
                            """,
                            (pref, *munis, props[0], yr_lo, yr_hi),
                            reraise_schema_errors=True,
                        )
                    else:
                        rows = run_query(
                            """
                            SELECT
                                t.transaction_year,
                                t.transaction_quarter,
                                t.transaction_count,
                                ROUND(t.avg_price_m2) as avg_price_m2,
                                t.median_price_m2::DOUBLE PRECISION as median_price_m2,
                                ROUND(t.avg_price) as avg_price
                            FROM mv_price_trends t
                            WHERE t.prefecture_code = ?
                              AND t.municipality_code IS NULL
                              AND t.property_type_raw = ?
                              AND t.property_type_key IS NOT NULL
                              AND t.transaction_year BETWEEN ? AND ?
                            ORDER BY t.transaction_year, t.transaction_quarter
                            """,
                            (pref, props[0], yr_lo, yr_hi),
                            reraise_schema_errors=True,
                        )
                elif not munis and not no_muni and not by_municipality and len(props) <= 1:
                    if not props:
                        rows = run_query(
                            """
                            SELECT
                                transaction_year,
                                transaction_quarter,
                                transaction_count,
                                ROUND(avg_price_m2) as avg_price_m2,
                                median_price_m2::DOUBLE PRECISION as median_price_m2,
                                ROUND(avg_price) as avg_price
                            FROM mv_prefecture_trends
                            WHERE prefecture_code = ?
                              AND is_all_types = TRUE
                              AND transaction_year BETWEEN ? AND ?
                            ORDER BY transaction_year, transaction_quarter
                            """,
                            (pref, yr_lo, yr_hi),
                            reraise_schema_errors=True,
                        )
                    else:
                        rows = run_query(
                            """
                            SELECT
                                transaction_year,
                                transaction_quarter,
                                transaction_count,
                                ROUND(avg_price_m2) as avg_price_m2,
                                median_price_m2::DOUBLE PRECISION as median_price_m2,
                                ROUND(avg_price) as avg_price
                            FROM mv_prefecture_trends
                            WHERE prefecture_code = ?
                              AND is_all_types = FALSE
                              AND property_type_raw = ?
                              AND transaction_year BETWEEN ? AND ?
                            ORDER BY transaction_year, transaction_quarter
                            """,
                            (pref, props[0], yr_lo, yr_hi),
                            reraise_schema_errors=True,
                        )
            except SCHEMA_ERRORS:
                logger.warning("MV fast path unavailable in /dashboard/charts/trends; falling back")
                rows = None

        if rows is None:
            conds, params = _build_where_conditions(filters, table_alias="t.")
            muni_cols = (
                "t.municipality_code, COALESCE(m.name_en, m.name_ja) as ward, "
                if by_municipality
                else ""
            )
            muni_join = (
                "LEFT JOIN municipalities m ON t.municipality_code = m.code "
                if by_municipality
                else ""
            )
            muni_group = (
                "t.municipality_code, COALESCE(m.name_en, m.name_ja), "
                if by_municipality
                else ""
            )
            if frequency == "Yearly":
                select = f"""
                    {muni_cols}
                    t.transaction_year,
                    COUNT(*) as transaction_count,
                    ROUND(AVG(t.unit_price)) as avg_price_m2,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as median_price_m2,
                    ROUND(AVG(t.trade_price)) as avg_price
                """
                group_by = f"{muni_group}t.transaction_year"
                order_by = "t.transaction_year" + (", ward" if by_municipality else "")
            else:
                conds.append("t.transaction_quarter IS NOT NULL")
                select = f"""
                    {muni_cols}
                    t.transaction_year,
                    t.transaction_quarter,
                    COUNT(*) as transaction_count,
                    ROUND(AVG(t.unit_price)) as avg_price_m2,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as median_price_m2,
                    ROUND(AVG(t.trade_price)) as avg_price
                """
                group_by = f"{muni_group}t.transaction_year, t.transaction_quarter"
                order_by = "t.transaction_year, t.transaction_quarter" + (
                    ", ward" if by_municipality else ""
                )
            rows = run_query(
                f"""
                SELECT {select}
                FROM transactions t
                {muni_join}
                WHERE {" AND ".join(conds)}
                GROUP BY {group_by}
                ORDER BY {order_by}
                """,
                tuple(params),
            )

        cleaned = []
        for r in rows:
            item: Dict[str, Any] = {
                "transaction_year": int(r["transaction_year"]),
                "transaction_quarter": _to_int(r.get("transaction_quarter")),
                "transaction_count": int(r["transaction_count"] or 0),
                "avg_price_m2": _to_float(r.get("avg_price_m2")),
                "median_price_m2": _to_float(r.get("median_price_m2")),
                "avg_price": _to_float(r.get("avg_price")),
            }
            if by_municipality:
                item["municipality_code"] = r.get("municipality_code")
                item["ward"] = r.get("ward")
            cleaned.append(item)

        return {"frequency": frequency, "by_municipality": by_municipality, "rows": cleaned}

    @router.get("/charts/histogram")
    def get_dashboard_histogram(
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
        building_year_min: YearInt = None,
        building_year_max: YearInt = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
        bins: Annotated[int, Query(ge=10, le=100)] = 50,
        limit: Annotated[int, Query(ge=100, le=50000)] = 50000,
        currency: CurrencyCode = "JPY",
        use_tsubo: bool = False,
    ):
        """Server-side FX/tsubo-converted unit-price histogram & summary metrics."""
        filters = _parse_filters(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            no_municipality_data=no_municipality_data,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            price_min=price_min,
            price_max=price_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            area_min=area_min,
            area_max=area_max,
            quality_filter=quality_filter,
        )
        conds, params = _build_where_conditions(filters, table_alias="t.")

        fx_cur = 1.0
        if currency != "JPY":
            fx_data = _load_fx_rates_data()
            fx_cur = float(fx_data.get("current", {}).get(currency, 1.0))

        tsubo_mult = TSUBO_TO_M2 if use_tsubo else 1.0

        # Everything is computed in SQL over the (deterministically sampled)
        # filtered set rather than pulled into Python and re-sorted:
        # * the FX rate is joined per (currency, year, COALESCE(quarter, 2)) and
        #   falls back to the currency's latest rate when a quarter is missing --
        #   exactly what the old Python loop did with fx_hist / fx_cur;
        # * quantile_cont interpolates the same way as _quantile (pandas linear);
        # * stddev_samp is NULL for a single row, so COALESCE to 0.0 to preserve
        #   the previous n>1 -> sqrt(...), else 0.0 behavior;
        # * bin index is LEAST(bins-1, FLOOR((v-min)/step)) so the maximum value
        #   lands in the last bin instead of one past it.
        # Placeholder order follows the SQL text: join currency, WHERE params,
        # LIMIT, then the FX fallback rate (which appears later, in ``vals``).
        sql_params: List[Any] = []
        if currency != "JPY":
            sql_params.append(currency)
            sql_params.extend(params)
            sql_params.append(limit)
            sql_params.append(fx_cur)
            rate_expr = "COALESCE(s.fx_rate, ?)"
            fx_cols = ", fx.rate AS fx_rate"
            fx_join = (
                "LEFT JOIN fx_rates fx"
                " ON fx.currency = ?"
                " AND fx.year = t.transaction_year"
                " AND fx.quarter = COALESCE(t.transaction_quarter, 2)"
            )
        else:
            sql_params.extend(params)
            sql_params.append(limit)
            rate_expr = "1.0"
            fx_cols = ""
            fx_join = ""

        rows = run_query(
            f"""
            WITH sample AS (
                SELECT t.unit_price, t.transaction_year, t.transaction_quarter{fx_cols}
                FROM transactions t
                {fx_join}
                WHERE {" AND ".join(conds)}
                ORDER BY HASH(t.id)
                LIMIT ?
            ),
            vals AS (
                SELECT (s.unit_price * {rate_expr} * {tsubo_mult}) AS v
                FROM sample s
            ),
            stats AS (
                SELECT
                    COUNT(*) AS n,
                    quantile_cont(v, 0.5) AS median,
                    avg(v) AS mean,
                    COALESCE(stddev_samp(v), 0.0) AS std,
                    min(v) AS min_v,
                    max(v) AS max_v
                FROM vals
            ),
            binned AS (
                SELECT
                    LEAST({bins - 1}, CAST(FLOOR((v - st.min_v) / ((st.max_v - st.min_v) / {bins})) AS BIGINT)) AS idx,
                    COUNT(*) AS c
                FROM vals, stats st
                WHERE st.max_v > st.min_v
                GROUP BY idx
            )
            SELECT
                st.n, st.median, st.mean, st.std, st.min_v, st.max_v,
                b.idx, b.c
            FROM stats st
            LEFT JOIN binned b ON TRUE
            ORDER BY b.idx NULLS FIRST
            """,
            tuple(sql_params),
        )

        if not rows or not rows[0].get("n"):
            return {
                "sample_size": 0,
                "currency": currency,
                "use_tsubo": use_tsubo,
                "median": None,
                "mean": None,
                "std": None,
                "min": None,
                "max": None,
                "bins": [],
            }

        head = rows[0]
        n = int(head["n"])
        min_v = float(head["min_v"])
        max_v = float(head["max_v"])
        median_v = float(head["median"]) if head["median"] is not None else 0.0
        mean_v = float(head["mean"]) if head["mean"] is not None else 0.0
        std_v = float(head["std"]) if head["std"] is not None else 0.0

        if min_v == max_v:
            bin_rows = [{"x0": min_v, "x1": max_v, "count": n}]
        else:
            step = (max_v - min_v) / bins
            counts = [0] * bins
            for r in rows:
                idx = r.get("idx")
                if idx is None:
                    continue
                counts[max(0, min(bins - 1, int(idx)))] += int(r["c"] or 0)
            bin_rows = [
                {"x0": min_v + i * step, "x1": min_v + (i + 1) * step, "count": counts[i]}
                for i in range(bins)
            ]

        return {
            "sample_size": n,
            "currency": currency,
            "use_tsubo": use_tsubo,
            "median": median_v,
            "mean": mean_v,
            "std": std_v,
            "min": min_v,
            "max": max_v,
            "bins": bin_rows,
        }

    @router.get("/charts/scatter")
    def get_dashboard_scatter(
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
        building_year_min: YearInt = None,
        building_year_max: YearInt = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
        limit: Annotated[int, Query(ge=100, le=5000)] = 5000,
        total_matching: Optional[Annotated[int, Query(ge=0)]] = None,
    ):
        """Scatter data sampled deterministically with ORDER BY HASH(t.id)."""
        # ``total_matching`` is accepted for frontend compatibility only: it is
        # client-supplied and no longer drives sampling. A deterministic hash
        # order gives an unbiased, stable sample without a scan-order LIMIT.
        _ = total_matching
        filters = _parse_filters(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            no_municipality_data=no_municipality_data,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            price_min=price_min,
            price_max=price_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            area_min=area_min,
            area_max=area_max,
            quality_filter=quality_filter,
        )
        conds, params = _build_where_conditions(filters, table_alias="t.")
        conds.append("t.transaction_quarter IS NOT NULL")

        select = """
            t.transaction_year,
            t.transaction_quarter,
            t.unit_price,
            t.trade_price,
            t.area_m2,
            t.building_year,
            (t.transaction_year - t.building_year) as building_age,
            t.floor_plan,
            t.municipality_code,
            t.structure
        """
        params.append(limit)
        rows = run_query(
            f"""
            SELECT {select}
            FROM transactions t
            WHERE {" AND ".join(conds)}
            ORDER BY HASH(t.id)
            LIMIT ?
            """,
            tuple(params),
        )
        cleaned = [
            {
                "transaction_year": int(r["transaction_year"]),
                "transaction_quarter": _to_int(r.get("transaction_quarter")),
                "unit_price": _to_float(r.get("unit_price")),
                "trade_price": _to_float(r.get("trade_price")),
                "area_m2": _to_float(r.get("area_m2")),
                "building_year": _to_int(r.get("building_year")),
                "building_age": _to_int(r.get("building_age")),
                "floor_plan": r.get("floor_plan"),
                "municipality_code": r.get("municipality_code"),
                "structure": r.get("structure"),
            }
            for r in rows
        ]
        return {"count": len(cleaned), "rows": cleaned}

    # -------------------------------------------------------------------------
    # 4. AREA COMPARISON TAB
    # -------------------------------------------------------------------------

    @router.get("/areas/comparison")
    def get_dashboard_area_comparison(
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
        building_year_min: YearInt = None,
        building_year_max: YearInt = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
        scope: Literal["prefecture", "tokyo23", "national"] = "prefecture",
        latest_only: bool = True,
    ):
        """Area comparison (prefecture munis, Tokyo 23 wards, or 47 prefectures) with TTM YoY."""
        eff_pref = "13" if scope == "tokyo23" else prefecture_code
        filters = _parse_filters(
            prefecture_code=eff_pref,
            municipality_codes=municipality_codes,
            no_municipality_data=no_municipality_data,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            price_min=price_min,
            price_max=price_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            area_min=area_min,
            area_max=area_max,
            quality_filter=quality_filter,
        )

        if scope == "prefecture" and not filters.get("prefecture_code"):
            raise HTTPException(
                status_code=400,
                detail="prefecture_code is required unless scope=national or tokyo23",
            )

        exclude = (
            ("prefecture_code", "municipality_codes", "districts")
            if scope == "national"
            else ("municipality_codes", "districts")
        )
        end_yr, end_qtr = _resolve_latest_quarter(filters, exclude=exclude)
        if end_yr is None or end_qtr is None:
            return {
                "scope": scope,
                "latest_only": latest_only,
                "ttm_window": None,
                "ttm_prev_window": None,
                "rows": [],
            }

        end_q = _to_q_idx(end_yr, end_qtr)
        cur_lo, cur_hi = end_q - 3, end_q
        prev_lo, prev_hi = end_q - 7, end_q - 4
        prev_min_yr = _from_q_idx(prev_lo)[0]
        ttm_window = _format_ttm_window(end_yr, end_qtr)
        ttm_prev_window = _format_ttm_window(*_from_q_idx(prev_hi))
        yr_start, yr_end = filters["effective_year_range"]
        props = filters.get("property_types") or []
        pref = filters.get("prefecture_code")

        rows: Optional[List[Dict[str, Any]]] = None

        if scope == "national":
            if latest_only and end_qtr == 4 and _has_no_advanced_filters(filters) and len(props) <= 1:
                prev_year = end_yr - 1
                try:
                    prop_filter = (
                        "is_all_types = TRUE"
                        if not props
                        else "is_all_types = FALSE AND property_type_raw = ?"
                    )
                    mv_params: List[Any] = [end_yr, end_yr, end_yr, end_yr, prev_year]
                    if props:
                        mv_params.append(props[0])
                    mv_params.extend([end_yr, prev_year, end_yr])
                    rows = run_query(
                        f"""
                        SELECT
                            prefecture_code as code,
                            name,
                            COALESCE(MAX(transactions) FILTER (WHERE transaction_year = ?), 0)::BIGINT as transactions,
                            ROUND(MAX(avg_price_m2) FILTER (WHERE transaction_year = ?)) as avg_price_m2,
                            MAX(median_price_m2) FILTER (WHERE transaction_year = ?) as median_price_m2,
                            MAX(median_price_m2) FILTER (WHERE transaction_year = ?) as latest_median_m2,
                            MAX(median_price_m2) FILTER (WHERE transaction_year = ?) as prev_median_m2
                        FROM mv_prefecture_yearly
                        WHERE {prop_filter}
                          AND transaction_year IN (?, ?)
                        GROUP BY prefecture_code, name
                        HAVING COALESCE(MAX(transactions) FILTER (WHERE transaction_year = ?), 0) >= 10
                        ORDER BY median_price_m2 DESC NULLS LAST
                        """,
                        tuple(mv_params),
                        reraise_schema_errors=True,
                    )
                except SCHEMA_ERRORS:
                    logger.warning("mv_prefecture_yearly unavailable in /areas/comparison; falling back")
                    rows = None

            if rows is None:
                conds, params = _build_where_conditions(
                    filters,
                    table_alias="t.",
                    exclude=("prefecture_code", "municipality_codes", "districts", "year_range"),
                )
                conds.append("t.transaction_quarter IS NOT NULL")
                q_expr = "(t.transaction_year * 4 + t.transaction_quarter - 1)"
                if latest_only:
                    conds.append("t.transaction_year BETWEEN ? AND ?")
                    params.extend([prev_min_yr, end_yr])
                    rows = run_query(
                        f"""
                        SELECT
                            p.code as code,
                            p.name_en as name,
                            COUNT(*) FILTER (WHERE {q_expr} BETWEEN ? AND ?) as transactions,
                            ROUND(AVG(t.unit_price) FILTER (WHERE {q_expr} BETWEEN ? AND ?)) as avg_price_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as median_price_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as latest_median_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as prev_median_m2
                        FROM transactions t
                        JOIN prefectures p ON t.prefecture_code = p.code
                        WHERE {" AND ".join(conds)}
                        GROUP BY p.code, p.name_en
                        HAVING COUNT(*) FILTER (WHERE {q_expr} BETWEEN ? AND ?) >= 10
                        ORDER BY median_price_m2 DESC NULLS LAST
                        """,
                        (
                            cur_lo, cur_hi, cur_lo, cur_hi, cur_lo, cur_hi,
                            cur_lo, cur_hi, prev_lo, prev_hi, *params, cur_lo, cur_hi,
                        ),
                    )
                else:
                    conds.append("t.transaction_year BETWEEN ? AND ?")
                    params.extend([min(yr_start, prev_min_yr), max(yr_end, end_yr)])
                    rows = run_query(
                        f"""
                        SELECT
                            p.code as code,
                            p.name_en as name,
                            COUNT(*) FILTER (WHERE t.transaction_year BETWEEN ? AND ?) as transactions,
                            ROUND(AVG(t.unit_price) FILTER (WHERE t.transaction_year BETWEEN ? AND ?)) as avg_price_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE t.transaction_year BETWEEN ? AND ?)::INTEGER as median_price_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as latest_median_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as prev_median_m2
                        FROM transactions t
                        JOIN prefectures p ON t.prefecture_code = p.code
                        WHERE {" AND ".join(conds)}
                        GROUP BY p.code, p.name_en
                        HAVING COUNT(*) FILTER (WHERE t.transaction_year BETWEEN ? AND ?) >= 10
                        ORDER BY median_price_m2 DESC NULLS LAST
                        """,
                        (
                            yr_start, yr_end, yr_start, yr_end, yr_start, yr_end,
                            cur_lo, cur_hi, prev_lo, prev_hi, *params, yr_start, yr_end,
                        ),
                    )
        else:
            if not pref:
                raise HTTPException(
                    status_code=400,
                    detail="prefecture_code is required unless scope=national or tokyo23",
                )
            if latest_only and end_qtr == 4 and _has_no_advanced_filters(filters) and len(props) == 1:
                prev_year = end_yr - 1
                try:
                    rows = run_query(
                        """
                        SELECT
                            municipality_code as code,
                            name,
                            COALESCE(MAX(transactions) FILTER (WHERE transaction_year = ?), 0)::BIGINT as transactions,
                            ROUND(MAX(avg_price_m2) FILTER (WHERE transaction_year = ?)) as avg_price_m2,
                            MAX(median_price_m2) FILTER (WHERE transaction_year = ?) as median_price_m2,
                            MAX(median_price_m2) FILTER (WHERE transaction_year = ?) as latest_median_m2,
                            MAX(median_price_m2) FILTER (WHERE transaction_year = ?) as prev_median_m2
                        FROM mv_ward_stats
                        WHERE prefecture_code = ?
                          AND property_type_raw = ?
                          AND transaction_year IN (?, ?)
                        GROUP BY municipality_code, name
                        HAVING COALESCE(MAX(transactions) FILTER (WHERE transaction_year = ?), 0) >= 5
                        ORDER BY median_price_m2 DESC NULLS LAST
                        """,
                        (
                            end_yr, end_yr, end_yr, end_yr, prev_year,
                            pref, props[0], end_yr, prev_year, end_yr,
                        ),
                        reraise_schema_errors=True,
                    )
                except SCHEMA_ERRORS:
                    logger.warning("mv_ward_stats unavailable in /areas/comparison; falling back")
                    rows = None

            if rows is None:
                conds, params = _build_where_conditions(
                    filters,
                    table_alias="t.",
                    exclude=("municipality_codes", "districts", "year_range"),
                )
                conds.append("t.transaction_quarter IS NOT NULL")
                q_expr = "(t.transaction_year * 4 + t.transaction_quarter - 1)"
                if latest_only:
                    conds.append("t.transaction_year BETWEEN ? AND ?")
                    params.extend([prev_min_yr, end_yr])
                    rows = run_query(
                        f"""
                        SELECT
                            m.code as code,
                            COALESCE(m.name_en, m.name_ja) as name,
                            COUNT(*) FILTER (WHERE {q_expr} BETWEEN ? AND ?) as transactions,
                            ROUND(AVG(t.unit_price) FILTER (WHERE {q_expr} BETWEEN ? AND ?)) as avg_price_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as median_price_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as latest_median_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as prev_median_m2
                        FROM transactions t
                        JOIN municipalities m ON t.municipality_code = m.code
                        WHERE {" AND ".join(conds)}
                        GROUP BY m.code, m.name_en, m.name_ja
                        HAVING COUNT(*) FILTER (WHERE {q_expr} BETWEEN ? AND ?) >= 5
                        ORDER BY median_price_m2 DESC NULLS LAST
                        """,
                        (
                            cur_lo, cur_hi, cur_lo, cur_hi, cur_lo, cur_hi,
                            cur_lo, cur_hi, prev_lo, prev_hi, *params, cur_lo, cur_hi,
                        ),
                    )
                else:
                    conds.append("t.transaction_year BETWEEN ? AND ?")
                    params.extend([min(yr_start, prev_min_yr), max(yr_end, end_yr)])
                    rows = run_query(
                        f"""
                        SELECT
                            m.code as code,
                            COALESCE(m.name_en, m.name_ja) as name,
                            COUNT(*) FILTER (WHERE t.transaction_year BETWEEN ? AND ?) as transactions,
                            ROUND(AVG(t.unit_price) FILTER (WHERE t.transaction_year BETWEEN ? AND ?)) as avg_price_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE t.transaction_year BETWEEN ? AND ?)::INTEGER as median_price_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as latest_median_m2,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                                FILTER (WHERE {q_expr} BETWEEN ? AND ?)::INTEGER as prev_median_m2
                        FROM transactions t
                        JOIN municipalities m ON t.municipality_code = m.code
                        WHERE {" AND ".join(conds)}
                        GROUP BY m.code, m.name_en, m.name_ja
                        HAVING COUNT(*) FILTER (WHERE t.transaction_year BETWEEN ? AND ?) >= 5
                        ORDER BY median_price_m2 DESC NULLS LAST
                        """,
                        (
                            yr_start, yr_end, yr_start, yr_end, yr_start, yr_end,
                            cur_lo, cur_hi, prev_lo, prev_hi, *params, yr_start, yr_end,
                        ),
                    )

        cleaned = []
        for r in rows or []:
            code_val = str(r["code"]).strip()
            if scope == "tokyo23" and not ("13101" <= code_val <= "13123"):
                continue
            cur = _to_float(r.get("latest_median_m2"))
            prev = _to_float(r.get("prev_median_m2"))
            yoy_pct = (
                ((cur - prev) / prev * 100.0)
                if cur is not None and prev is not None and prev > 0
                else None
            )
            cleaned.append(
                {
                    "code": code_val,
                    "name": r["name"],
                    "transactions": int(r["transactions"] or 0),
                    "avg_price_m2": _to_float(r.get("avg_price_m2")),
                    "median_price_m2": _to_float(r.get("median_price_m2")),
                    "latest_median_m2": cur,
                    "prev_median_m2": prev,
                    "yoy_pct": round(yoy_pct, 4) if yoy_pct is not None else None,
                }
            )

        return {
            "scope": scope,
            "latest_only": latest_only,
            "ttm_window": ttm_window,
            "ttm_prev_window": ttm_prev_window,
            "rows": cleaned,
        }

    # -------------------------------------------------------------------------
    # 5. COHORTS TAB
    # -------------------------------------------------------------------------

    @router.get("/cohorts")
    def get_dashboard_cohorts(
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
        building_year_min: YearInt = None,
        building_year_max: YearInt = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
        cohort_type: Literal["Building Age", "Property Size", "Total Price"] = "Building Age",
        cohorts: Optional[str] = None,
    ):
        """SQL-aggregated Building Age, Property Size, or Total Price cohorts."""
        filters = _parse_filters(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            no_municipality_data=no_municipality_data,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            price_min=price_min,
            price_max=price_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            area_min=area_min,
            area_max=area_max,
            quality_filter=quality_filter,
        )

        conds, params = _build_where_conditions(filters, table_alias="t.")
        conds.append("t.transaction_quarter IS NOT NULL")

        case_parts: List[str] = []
        case_params: List[Any] = []

        if cohort_type == "Building Age":
            if cohorts:
                ages: List[int] = []
                for token in cohorts.split(","):
                    tok = token.strip()
                    if not tok:
                        continue
                    try:
                        age = int(tok)
                    except ValueError:
                        raise HTTPException(
                            status_code=400, detail=f"Invalid age cohort '{tok}'"
                        )
                    if age not in _AGE_COHORT_OPTIONS:
                        raise HTTPException(
                            status_code=400,
                            detail=f"Unsupported age cohort '{age}'. Valid: {_AGE_COHORT_OPTIONS}",
                        )
                    if age not in ages:
                        ages.append(age)
            else:
                ages = [10, 20, 30]

            if not ages:
                return {"cohort_type": cohort_type, "low_volume_cohorts": [], "rows": []}

            conds.append("t.building_year IS NOT NULL")
            age_expr = "(t.transaction_year - t.building_year)"
            for bucket in sorted(ages):
                case_parts.append(f"WHEN {age_expr} BETWEEN ? AND ? THEN ?")
                case_params.extend([bucket - 2, bucket + 2, f"{bucket}yr"])
        else:
            presets = (
                _SIZE_COHORT_PRESETS
                if cohort_type == "Property Size"
                else _PRICE_COHORT_PRESETS
            )
            lookup: Dict[str, Tuple[str, int, int]] = {}
            for short_k, label, lo, hi in presets:
                lookup[short_k.lower()] = (label, lo, hi)
                lookup[label.lower()] = (label, lo, hi)

            chosen: List[Tuple[str, int, int]] = []
            if cohorts:
                for token in cohorts.split(","):
                    tok = token.strip()
                    if not tok:
                        continue
                    match = lookup.get(tok.lower())
                    if not match:
                        raise HTTPException(
                            status_code=400,
                            detail=f"Unknown {cohort_type} cohort '{tok}'",
                        )
                    if match not in chosen:
                        chosen.append(match)
            else:
                chosen = [(label, lo, hi) for _, label, lo, hi in presets]

            if not chosen:
                return {"cohort_type": cohort_type, "low_volume_cohorts": [], "rows": []}

            if cohort_type == "Property Size":
                conds.append("t.area_m2 IS NOT NULL")
                for name, low, high in chosen:
                    if low == 0:
                        case_parts.append("WHEN t.area_m2 <= ? THEN ?")
                        case_params.extend([high, name])
                    else:
                        case_parts.append("WHEN t.area_m2 > ? AND t.area_m2 <= ? THEN ?")
                        case_params.extend([low, high, name])
            else:
                conds.append("t.trade_price IS NOT NULL")
                for name, low, high in chosen:
                    if low == 0:
                        case_parts.append("WHEN t.trade_price <= ? THEN ?")
                        case_params.extend([high * 1_000_000, name])
                    else:
                        case_parts.append("WHEN t.trade_price > ? AND t.trade_price <= ? THEN ?")
                        case_params.extend([low * 1_000_000, high * 1_000_000, name])

        cohort_expr = "CASE " + " ".join(case_parts) + " ELSE NULL END"
        rows = run_query(
            f"""
            WITH bucketed AS (
                SELECT
                    t.transaction_year,
                    t.transaction_quarter,
                    {cohort_expr} as cohort,
                    t.unit_price
                FROM transactions t
                WHERE {" AND ".join(conds)}
            )
            SELECT
                transaction_year,
                transaction_quarter,
                cohort,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price) as median_price,
                ROUND(AVG(unit_price)) as avg_price,
                COUNT(*) as count
            FROM bucketed
            WHERE cohort IS NOT NULL
            GROUP BY transaction_year, transaction_quarter, cohort
            ORDER BY transaction_year, transaction_quarter, cohort
            """,
            (*case_params, *params),
        )

        volumes: Dict[str, int] = {}
        cleaned = []
        for r in rows:
            cohort_name = r["cohort"]
            cnt = int(r["count"] or 0)
            volumes[cohort_name] = volumes.get(cohort_name, 0) + cnt
            cleaned.append(
                {
                    "transaction_year": int(r["transaction_year"]),
                    "transaction_quarter": int(r["transaction_quarter"]),
                    "cohort": cohort_name,
                    "median_price": _to_float(r.get("median_price")),
                    "avg_price": _to_float(r.get("avg_price")),
                    "count": cnt,
                }
            )

        low_volume = sorted(name for name, tot in volumes.items() if tot < 50)
        return {
            "cohort_type": cohort_type,
            "low_volume_cohorts": low_volume,
            "rows": cleaned,
        }

    # -------------------------------------------------------------------------
    # 6. DISTRICT TAB (RANKINGS & TRENDS)
    # -------------------------------------------------------------------------

    @router.get("/districts/rankings")
    def get_dashboard_district_rankings(
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
        building_year_min: YearInt = None,
        building_year_max: YearInt = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ):
        """Top districts ranked by median unit price (min 5 transactions)."""
        filters = _parse_filters(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            no_municipality_data=no_municipality_data,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            price_min=price_min,
            price_max=price_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            area_min=area_min,
            area_max=area_max,
            quality_filter=quality_filter,
        )
        conds, params = _build_where_conditions(
            filters, table_alias="t.", exclude=("districts",)
        )
        conds.extend(["t.district_name IS NOT NULL", "t.district_name != ''"])
        rows = run_query(
            f"""
            SELECT
                t.district_name,
                COUNT(*) as transaction_count,
                ROUND(AVG(t.unit_price)) as avg_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price_m2
            FROM transactions t
            WHERE {" AND ".join(conds)}
            GROUP BY t.district_name
            HAVING COUNT(*) >= 5
            ORDER BY median_price_m2 DESC
            LIMIT ?
            """,
            (*params, limit),
        )
        return {
            "rows": [
                {
                    "district_name": r["district_name"],
                    "transaction_count": int(r["transaction_count"] or 0),
                    "avg_price_m2": _to_float(r.get("avg_price_m2")),
                    "median_price_m2": _to_float(r.get("median_price_m2")),
                }
                for r in rows
            ]
        }

    @router.get("/districts/trends")
    def get_dashboard_district_trends(
        districts: str,
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        no_municipality_data: bool = False,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
        building_year_min: YearInt = None,
        building_year_max: YearInt = None,
        price_min: FiniteOptFloat = None,
        price_max: FiniteOptFloat = None,
        unit_price_min: FiniteOptFloat = None,
        unit_price_max: FiniteOptFloat = None,
        area_min: FiniteOptFloat = None,
        area_max: FiniteOptFloat = None,
        quality_filter: QualityFilter = "exclude_critical",
        frequency: Literal["Quarterly", "Yearly"] = "Quarterly",
    ):
        """Time-series price trends for 1–8 selected districts (min 3 transactions/period)."""
        district_list = parse_csv_values(districts) or []
        if not district_list:
            raise HTTPException(status_code=400, detail="districts parameter is required")
        if len(district_list) > 8:
            raise HTTPException(status_code=400, detail="Select at most 8 districts")

        filters = _parse_filters(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            no_municipality_data=no_municipality_data,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            price_min=price_min,
            price_max=price_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            area_min=area_min,
            area_max=area_max,
            quality_filter=quality_filter,
        )
        conds, params = _build_where_conditions(
            filters, table_alias="t.", exclude=("districts",)
        )
        conds.append(f"t.district_name IN ({_in_placeholders(district_list)})")
        params.extend(district_list)

        if frequency == "Yearly":
            select = """
                t.district_name,
                t.transaction_year,
                COUNT(*) as transaction_count,
                ROUND(AVG(t.unit_price)) as avg_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as median_price_m2
            """
            group_by = "t.district_name, t.transaction_year"
            order_by = "t.transaction_year, t.district_name"
        else:
            conds.append("t.transaction_quarter IS NOT NULL")
            select = """
                t.district_name,
                t.transaction_year,
                t.transaction_quarter,
                COUNT(*) as transaction_count,
                ROUND(AVG(t.unit_price)) as avg_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as median_price_m2
            """
            group_by = "t.district_name, t.transaction_year, t.transaction_quarter"
            order_by = "t.transaction_year, t.transaction_quarter, t.district_name"

        rows = run_query(
            f"""
            SELECT {select}
            FROM transactions t
            WHERE {" AND ".join(conds)}
            GROUP BY {group_by}
            HAVING COUNT(*) >= 3
            ORDER BY {order_by}
            """,
            tuple(params),
        )
        return {
            "frequency": frequency,
            "rows": [
                {
                    "district_name": r["district_name"],
                    "transaction_year": int(r["transaction_year"]),
                    "transaction_quarter": _to_int(r.get("transaction_quarter")),
                    "transaction_count": int(r["transaction_count"] or 0),
                    "avg_price_m2": _to_float(r.get("avg_price_m2")),
                    "median_price_m2": _to_float(r.get("median_price_m2")),
                }
                for r in rows
            ],
        }

    # -------------------------------------------------------------------------
    # 7. VALUATION TAB (ESTIMATE / LISTING CHECK & DEPRECIATION TRACKER)
    # -------------------------------------------------------------------------

    @router.get("/valuation/estimate")
    def get_dashboard_valuation_estimate(
        municipality_code: str,
        area_m2: Annotated[float, Query(ge=10, le=5000, allow_inf_nan=False)],
        property_type: str = CONDO_PROPERTY_TYPE,
        building_year: Optional[Annotated[int, Query(ge=1950, le=2035)]] = None,
        floor_plan: Optional[str] = None,
        district_name: Optional[str] = None,
        listing_price: Optional[Annotated[float, Query(gt=0, allow_inf_nan=False)]] = None,
    ):
        """Time-adjusted IQR property valuation, listing check, and optional hedonic OLS."""
        code = municipality_code.strip()
        if not _MUNI_CODE_RE.fullmatch(code):
            raise HTTPException(
                status_code=400, detail="Invalid municipality_code (expected 5 digits)"
            )

        yr_info = get_year_range() or {}
        max_year = int(yr_info.get("max_year") or datetime.now().year)
        min_year = max_year - 3

        comp_conds = [
            "t.municipality_code = ?",
            "t.property_type_raw = ?",
            "t.unit_price IS NOT NULL",
            "t.unit_price > 0",
            "t.unit_price < 50000000",
            "t.area_m2 NOT IN (9999, 8888)",
            "t.trade_price >= 1000",
            "t.transaction_year BETWEEN ? AND ?",
            "t.area_m2 BETWEEN ? AND ?",
        ]
        comp_params: List[Any] = [
            code,
            property_type,
            min_year,
            max_year,
            float(area_m2) * 0.7,
            float(area_m2) * 1.3,
        ]
        if building_year is not None and building_year > 0:
            building_age = max(0, max_year - int(building_year))
            comp_conds.append("t.building_year IS NOT NULL")
            comp_conds.append("(t.transaction_year - t.building_year) BETWEEN ? AND ?")
            comp_params.extend([max(0, building_age - 10), building_age + 10])
        if floor_plan and floor_plan.strip():
            comp_conds.append("t.floor_plan = ?")
            comp_params.append(floor_plan.strip())
        if district_name and district_name.strip():
            comp_conds.append("t.district_name = ?")
            comp_params.append(district_name.strip())

        comparables = run_query(
            f"""
            SELECT
                t.trade_price,
                t.unit_price,
                t.area_m2,
                t.building_year,
                (t.transaction_year - t.building_year) as building_age,
                t.floor_plan,
                t.district_name,
                t.renovation,
                t.transaction_year,
                t.transaction_quarter
            FROM transactions t
            WHERE {" AND ".join(comp_conds)}
            ORDER BY t.transaction_year DESC, t.transaction_quarter DESC NULLS LAST, t.id DESC
            LIMIT 200
            """,
            tuple(comp_params),
        )

        if len(comparables) < 3:
            return {
                "municipality_code": code,
                "property_type": property_type,
                "area_m2": float(area_m2),
                "year_window": [min_year, max_year],
                "comparable_count": len(comparables),
                "insufficient_data": True,
                "low_estimate": None,
                "estimated_value": None,
                "high_estimate": None,
                "comparables": [],
                "adj_unit_prices": [],
                "hedonic_ols": None,
            }

        ward_idx: List[Dict[str, Any]]
        try:
            ward_idx = run_query(
                """
                SELECT
                    transaction_year,
                    transaction_quarter,
                    median_price_m2 as ward_median
                FROM mv_price_trends
                WHERE municipality_code = ?
                  AND property_type_raw = ?
                  AND property_type_key IS NOT NULL
                  AND transaction_year BETWEEN ? AND ?
                ORDER BY transaction_year DESC, transaction_quarter DESC NULLS LAST
                """,
                (code, property_type, min_year, max_year),
                reraise_schema_errors=True,
            )
        except SCHEMA_ERRORS:
            logger.warning("mv_price_trends unavailable in valuation ward index; falling back")
            ward_idx = run_query(
                """
                SELECT
                    t.transaction_year,
                    t.transaction_quarter,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as ward_median
                FROM transactions t
                WHERE t.municipality_code = ?
                  AND t.property_type_raw = ?
                  AND t.unit_price IS NOT NULL AND t.unit_price > 0 AND t.unit_price < 50000000
                  AND t.transaction_year BETWEEN ? AND ?
                  AND t.transaction_quarter IS NOT NULL
                GROUP BY t.transaction_year, t.transaction_quarter
                ORDER BY t.transaction_year DESC, t.transaction_quarter DESC NULLS LAST
                """,
                (code, property_type, min_year, max_year),
            )

        idx_map: Dict[Tuple[int, int], float] = {}
        latest_ward_med: Optional[float] = None
        if ward_idx and ward_idx[0].get("ward_median"):
            latest_ward_med = float(ward_idx[0]["ward_median"])
            for r in ward_idx:
                wm = r.get("ward_median")
                qtr = r.get("transaction_quarter")
                if wm and qtr is not None:
                    idx_map[(int(r["transaction_year"]), int(qtr))] = float(wm)

        enriched: List[Dict[str, Any]] = []
        adj_prices: List[float] = []
        for r in comparables:
            up = float(r["unit_price"])
            yr = r.get("transaction_year")
            qtr = r.get("transaction_quarter")
            factor = 1.0
            if latest_ward_med and yr is not None and qtr is not None:
                base_med = idx_map.get((int(yr), int(qtr)))
                if base_med and base_med > 0:
                    factor = latest_ward_med / base_med
            adj_up = up * factor
            adj_prices.append(adj_up)
            enriched.append(
                {
                    "transaction_year": _to_int(yr),
                    "transaction_quarter": _to_int(qtr),
                    "district_name": r.get("district_name"),
                    "area_m2": _to_float(r.get("area_m2")),
                    "building_year": _to_int(r.get("building_year")),
                    "building_age": _to_int(r.get("building_age")),
                    "floor_plan": r.get("floor_plan"),
                    "renovation": r.get("renovation"),
                    "trade_price": _to_float(r.get("trade_price")),
                    "unit_price": up,
                    "adj_unit_price": round(adj_up, 1),
                }
            )

        sorted_adj = sorted(adj_prices)
        p25 = _quantile(sorted_adj, 0.25)
        p50 = _quantile(sorted_adj, 0.50)
        p75 = _quantile(sorted_adj, 0.75)

        est = p50 * float(area_m2)
        low = p25 * float(area_m2)
        high = p75 * float(area_m2)

        payload: Dict[str, Any] = {
            "municipality_code": code,
            "property_type": property_type,
            "area_m2": float(area_m2),
            "year_window": [min_year, max_year],
            "comparable_count": len(enriched),
            "insufficient_data": False,
            "unit_price_p25": round(p25, 1),
            "unit_price_p50": round(p50, 1),
            "unit_price_p75": round(p75, 1),
            "low_estimate": round(low),
            "estimated_value": round(est),
            "high_estimate": round(high),
            "comparables": enriched[:10],
            "adj_unit_prices": [round(v, 1) for v in adj_prices],
            "hedonic_ols": _hedonic_ols(enriched) if len(enriched) >= 25 else None,
        }

        if listing_price is not None and est > 0:
            listing_unit = float(listing_price) / float(area_m2)
            diff = float(listing_price) - est
            diff_pct = (diff / est) * 100.0
            percentile = sum(1 for v in adj_prices if v < listing_unit) / len(adj_prices) * 100.0

            if diff_pct < -15:
                verdict, detail, v_class = "UNDERPRICED", "Significantly below market value", "good"
            elif diff_pct < -5:
                verdict, detail, v_class = "GOOD VALUE", "Below market median", "good"
            elif diff_pct < 5:
                verdict, detail, v_class = "FAIR PRICE", "Around market value", "fair"
            elif diff_pct < 15:
                verdict, detail, v_class = "ABOVE MARKET", "Above market median", "fair"
            else:
                verdict, detail, v_class = "OVERPRICED", "Significantly above market value", "high"

            payload["listing_analysis"] = {
                "listing_price": float(listing_price),
                "listing_unit_price": round(listing_unit),
                "price_diff": round(diff),
                "price_diff_pct": round(diff_pct, 1),
                "percentile": round(percentile, 1),
                "verdict": verdict,
                "verdict_detail": detail,
                "verdict_class": v_class,
            }

        return payload

    @router.get("/valuation/depreciation")
    def get_dashboard_valuation_depreciation(
        municipality_code: str,
        area_m2: Annotated[float, Query(ge=10, le=5000, allow_inf_nan=False)],
        building_year: Annotated[int, Query(ge=1950, le=2035)],
        purchase_year: Annotated[int, Query(ge=2005, le=2035)],
        purchase_price: Annotated[float, Query(gt=0, allow_inf_nan=False)],
    ):
        """Track condo value change combining market trend and empirical aging."""
        code = municipality_code.strip()
        if not _MUNI_CODE_RE.fullmatch(code):
            raise HTTPException(
                status_code=400, detail="Invalid municipality_code (expected 5 digits)"
            )

        yr_info = get_year_range() or {}
        max_year = int(yr_info.get("max_year") or datetime.now().year)
        age_at_purchase = max(0, int(purchase_year) - int(building_year))
        age_now = max(0, max_year - int(building_year))

        dep_rows = run_query(
            """
            SELECT
                t.transaction_year,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price_m2,
                COUNT(*) as count
            FROM transactions t
            WHERE t.municipality_code = ?
              AND t.property_type_raw = ?
              AND t.unit_price IS NOT NULL AND t.unit_price > 0 AND t.unit_price < 50000000
              AND t.area_m2 BETWEEN ? AND ?
              AND t.area_m2 NOT IN (9999, 8888) AND t.trade_price >= 1000
              AND t.building_year IS NOT NULL
              AND (t.transaction_year - t.building_year) BETWEEN ? AND ?
            GROUP BY t.transaction_year
            HAVING COUNT(*) >= 5
            ORDER BY t.transaction_year
            """,
            (
                code,
                CONDO_PROPERTY_TYPE,
                float(area_m2) * 0.7,
                float(area_m2) * 1.3,
                max(0, age_at_purchase - 7),
                age_at_purchase + 7,
            ),
        )

        by_year = {int(r["transaction_year"]): float(r["median_price_m2"]) for r in dep_rows}
        if len(dep_rows) < 2 or int(purchase_year) not in by_year or max_year not in by_year:
            return {
                "municipality_code": code,
                "insufficient_data": True,
                "purchase_year": int(purchase_year),
                "latest_year": max_year,
                "trend": [
                    {
                        "transaction_year": int(r["transaction_year"]),
                        "median_price_m2": float(r["median_price_m2"]),
                        "count": int(r["count"]),
                    }
                    for r in dep_rows
                ],
            }

        aging_rows = run_query(
            """
            SELECT
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE (t.transaction_year - t.building_year) BETWEEN ? AND ?) as price_at_purchase_age,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE (t.transaction_year - t.building_year) BETWEEN ? AND ?) as price_at_current_age
            FROM transactions t
            WHERE t.municipality_code = ?
              AND t.property_type_raw = ?
              AND t.transaction_year >= ?
              AND t.unit_price IS NOT NULL AND t.unit_price > 0 AND t.unit_price < 50000000
              AND t.area_m2 NOT IN (9999, 8888) AND t.trade_price >= 1000
              AND t.building_year IS NOT NULL
            """,
            (
                max(0, age_at_purchase - 4),
                age_at_purchase + 4,
                max(0, age_now - 4),
                age_now + 4,
                code,
                CONDO_PROPERTY_TYPE,
                max_year - 3,
            ),
        )

        purchase_mkt = by_year[int(purchase_year)]
        current_mkt = by_year[max_year]
        market_factor = current_mkt / purchase_mkt

        aging_factor = 1.0
        if aging_rows:
            p_old = aging_rows[0].get("price_at_purchase_age")
            p_new = aging_rows[0].get("price_at_current_age")
            if p_old and p_new and float(p_old) > 0:
                aging_factor = float(p_new) / float(p_old)

        combined_factor = market_factor * aging_factor
        estimated_current = float(purchase_price) * combined_factor
        value_change = estimated_current - float(purchase_price)

        return {
            "municipality_code": code,
            "insufficient_data": False,
            "purchase_price": float(purchase_price),
            "estimated_current_value": round(estimated_current),
            "value_change": round(value_change),
            "value_change_pct": round((combined_factor - 1.0) * 100.0, 2),
            "market_factor": round(market_factor, 4),
            "market_pct": round((market_factor - 1.0) * 100.0, 2),
            "aging_factor": round(aging_factor, 4),
            "aging_pct": round((aging_factor - 1.0) * 100.0, 2),
            "age_at_purchase": age_at_purchase,
            "age_now": age_now,
            "purchase_year": int(purchase_year),
            "latest_year": max_year,
            "purchase_cohort_median_m2": purchase_mkt,
            "current_cohort_median_m2": current_mkt,
            "trend": [
                {
                    "transaction_year": int(r["transaction_year"]),
                    "median_price_m2": float(r["median_price_m2"]),
                    "count": int(r["count"]),
                }
                for r in dep_rows
            ],
        }

    # -------------------------------------------------------------------------
    # 8. INSIGHTS TAB (15 ANALYSES)
    # -------------------------------------------------------------------------

    @router.get("/insights/{insight_key}")
    def get_dashboard_insight(
        insight_key: str,
        quality_filter: QualityFilter = "exclude_critical",
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        year_min: YearInt = None,
        year_max: YearInt = None,
    ):
        """Run one of the 15 curated macro/micro Insights queries."""
        if insight_key not in INSIGHT_KEYS:
            raise HTTPException(status_code=404, detail=f"Unknown insight: {insight_key}")

        pref = _validate_pref(prefecture_code)
        munis = _parse_muni_codes(municipality_codes)
        if munis and not pref:
            raise HTTPException(
                status_code=400,
                detail="prefecture_code is required when municipality_codes is provided",
            )

        def _execute() -> Dict[str, Any]:
            q_clause = _quality_clause_sql(quality_filter, table_alias="t.")
            loc_clause, loc_params = _location_clause_sql(pref, munis, table_alias="t.")

            if insight_key == "renovation":
                rows = run_query(
                    f"""
                    SELECT renovation,
                      ((building_age // 5) * 5) as age_bucket,
                      COUNT(*) as n,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
                    FROM transactions t
                    WHERE renovation IN ('Done', 'Not yet')
                      AND building_age BETWEEN 0 AND 55
                      AND unit_price > 0 AND unit_price < 50000000
                      AND property_type_raw = ?
                      {q_clause}
                      {loc_clause}
                    GROUP BY renovation, age_bucket
                    HAVING COUNT(*) >= 50
                    ORDER BY age_bucket, renovation
                    """,
                    (CONDO_PROPERTY_TYPE, *loc_params),
                )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "renovation": r["renovation"],
                            "age_bucket": int(r["age_bucket"]),
                            "n": int(r["n"]),
                            "median_price": int(r["median_price"]),
                        }
                        for r in rows
                    ],
                }

            if insight_key == "volume_price":
                rows = run_query(
                    f"""
                    SELECT transaction_year,
                      COUNT(*) FILTER (WHERE property_type_raw = ?) as condo_count,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)
                        FILTER (WHERE property_type_raw = ?)::INTEGER as median_price
                    FROM transactions t
                    WHERE unit_price > 0 AND unit_price < 50000000
                      AND transaction_year >= 2010
                      {q_clause}
                      {loc_clause}
                    GROUP BY transaction_year
                    ORDER BY transaction_year
                    """,
                    (CONDO_PROPERTY_TYPE, CONDO_PROPERTY_TYPE, *loc_params),
                )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "transaction_year": int(r["transaction_year"]),
                            "condo_count": int(r["condo_count"] or 0),
                            "median_price": _to_int(r.get("median_price")),
                        }
                        for r in rows
                    ],
                }

            if insight_key == "depreciation":
                rows = run_query(
                    f"""
                    SELECT building_age,
                      COUNT(*) as n,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
                    FROM transactions t
                    WHERE transaction_year >= 2022
                      AND building_age BETWEEN 0 AND 55
                      AND unit_price > 0 AND unit_price < 50000000
                      AND property_type_raw = ?
                      {q_clause}
                      {loc_clause}
                    GROUP BY building_age
                    HAVING COUNT(*) >= 20
                    ORDER BY building_age
                    """,
                    (CONDO_PROPERTY_TYPE, *loc_params),
                )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "building_age": int(r["building_age"]),
                            "n": int(r["n"]),
                            "median_price": int(r["median_price"]),
                        }
                        for r in rows
                    ],
                }

            if insight_key == "structure":
                rows = run_query(
                    f"""
                    SELECT transaction_year,
                      CASE structure
                        WHEN 'SRC' THEN 'RC/SRC'
                        WHEN 'RC'  THEN 'RC/SRC'
                        ELSE structure
                      END as structure_group,
                      COUNT(*) as n,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
                    FROM transactions t
                    WHERE structure IN ('W', 'RC', 'SRC', 'S', 'LS')
                      AND transaction_year >= 2010
                      AND unit_price > 0 AND unit_price < 50000000
                      AND property_type_raw = ?
                      {q_clause}
                      {loc_clause}
                    GROUP BY transaction_year, structure_group
                    HAVING COUNT(*) >= 30
                    ORDER BY transaction_year, structure_group
                    """,
                    ("Residential Land(Land and Building)", *loc_params),
                )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "transaction_year": int(r["transaction_year"]),
                            "structure_group": r["structure_group"],
                            "n": int(r["n"]),
                            "median_price": int(r["median_price"]),
                        }
                        for r in rows
                    ],
                }

            if insight_key == "seasonality":
                rows = run_query(
                    f"""
                    SELECT transaction_year, transaction_quarter,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price,
                      COUNT(*) as n
                    FROM transactions t
                    WHERE transaction_year >= 2015
                      AND transaction_quarter IS NOT NULL
                      AND unit_price > 0 AND unit_price < 50000000
                      {q_clause}
                    GROUP BY transaction_year, transaction_quarter
                    ORDER BY transaction_year, transaction_quarter
                    """
                )
                yr_vals: Dict[int, List[float]] = {}
                for r in rows:
                    yr = int(r["transaction_year"])
                    yr_vals.setdefault(yr, []).append(float(r["median_price"]))
                yr_mean = {yr: sum(vs) / len(vs) for yr, vs in yr_vals.items()}
                cleaned = []
                for r in rows:
                    yr = int(r["transaction_year"])
                    qtr = int(r["transaction_quarter"])
                    med = float(r["median_price"])
                    ann = yr_mean[yr]
                    pct_dev = ((med - ann) / ann * 100.0) if ann > 0 else 0.0
                    cleaned.append(
                        {
                            "transaction_year": yr,
                            "transaction_quarter": qtr,
                            "quarter_label": f"Q{qtr}",
                            "median_price": int(r["median_price"]),
                            "n": int(r["n"]),
                            "pct_deviation": round(pct_dev, 2),
                        }
                    )
                return {"insight": insight_key, "rows": cleaned}

            if insight_key == "auction":
                rows = run_query(
                    f"""
                    SELECT
                      CASE
                        WHEN remarks ILIKE ? OR remarks ILIKE ? THEN 'Auction/Court'
                        WHEN remarks ILIKE ? THEN 'Related Party'
                        WHEN remarks ILIKE ? THEN 'Adjacent Land'
                        ELSE 'Arms-length'
                      END as deal_type,
                      property_type_raw,
                      COUNT(*) as n,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
                    FROM transactions t
                    WHERE unit_price > 0 AND unit_price < 50000000
                      AND property_type_raw IN (?, ?)
                      {q_clause}
                      {loc_clause}
                    GROUP BY deal_type, property_type_raw
                    HAVING COUNT(*) >= 50
                    ORDER BY property_type_raw, deal_type
                    """,
                    (
                        "%auction%",
                        "%arbiter%",
                        "%related%",
                        "%adjacent%",
                        CONDO_PROPERTY_TYPE,
                        "Residential Land(Land and Building)",
                        *loc_params,
                    ),
                )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "deal_type": r["deal_type"],
                            "property_type_raw": r["property_type_raw"],
                            "n": int(r["n"]),
                            "median_price": int(r["median_price"]),
                        }
                        for r in rows
                    ],
                }

            if insight_key == "land_chars":
                shape_rows = run_query(
                    f"""
                    SELECT land_shape,
                      COUNT(*) as n,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
                    FROM transactions t
                    WHERE land_shape IS NOT NULL AND land_shape != ''
                      AND transaction_year >= 2020
                      AND unit_price > 0 AND unit_price < 50000000
                      AND property_type_raw = ?
                      {q_clause}
                      {loc_clause}
                    GROUP BY land_shape
                    HAVING COUNT(*) >= 100
                    ORDER BY median_price DESC
                    """,
                    ("Residential Land(Land Only)", *loc_params),
                )
                road_rows = run_query(
                    f"""
                    SELECT
                      CASE
                        WHEN road_width_m < 3  THEN '1. <3m'
                        WHEN road_width_m < 5  THEN '2. 3-5m'
                        WHEN road_width_m < 8  THEN '3. 5-8m'
                        WHEN road_width_m < 15 THEN '4. 8-15m'
                        ELSE                        '5. 15m+'
                      END as road_band,
                      COUNT(*) as n,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
                    FROM transactions t
                    WHERE road_width_m IS NOT NULL
                      AND transaction_year >= 2020
                      AND unit_price > 0 AND unit_price < 50000000
                      AND property_type_raw = ?
                      {q_clause}
                      {loc_clause}
                    GROUP BY road_band
                    HAVING COUNT(*) >= 100
                    ORDER BY road_band
                    """,
                    ("Residential Land(Land Only)", *loc_params),
                )
                return {
                    "insight": insight_key,
                    "land_shape": [
                        {
                            "land_shape": r["land_shape"],
                            "n": int(r["n"]),
                            "median_price": int(r["median_price"]),
                        }
                        for r in shape_rows
                    ],
                    "road_width": [
                        {
                            "road_band": r["road_band"],
                            "n": int(r["n"]),
                            "median_price": int(r["median_price"]),
                        }
                        for r in road_rows
                    ],
                }

            if insight_key == "ward_rankings":
                rows = None
                if quality_filter == "exclude_critical":
                    try:
                        rows = run_query(
                            """
                            SELECT
                                transaction_year,
                                name_en as ward,
                                median_price_m2 as median_price,
                                transactions as n
                            FROM mv_ward_stats
                            WHERE prefecture_code = '13'
                              AND property_type_raw = ?
                              AND transaction_year >= 2010
                              AND name_en LIKE ?
                              AND transactions >= 20
                            ORDER BY transaction_year, median_price DESC
                            """,
                            (CONDO_PROPERTY_TYPE, "%Ward%"),
                            reraise_schema_errors=True,
                        )
                    except SCHEMA_ERRORS:
                        logger.warning("mv_ward_stats unavailable in ward_rankings; falling back")
                        rows = None
                if rows is None:
                    rows = run_query(
                        f"""
                        SELECT t.transaction_year,
                          m.name_en as ward,
                          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price,
                          COUNT(*) as n
                        FROM transactions t
                        JOIN municipalities m ON t.municipality_code = m.code
                        WHERE t.prefecture_code = '13'
                          AND t.property_type_raw = ?
                          AND t.transaction_year >= 2010
                          AND t.unit_price > 0 AND t.unit_price < 50000000
                          AND m.name_en LIKE ?
                          {q_clause}
                        GROUP BY t.transaction_year, m.name_en
                        HAVING COUNT(*) >= 20
                        ORDER BY t.transaction_year, median_price DESC
                        """,
                        (CONDO_PROPERTY_TYPE, "%Ward%"),
                    )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "transaction_year": int(r["transaction_year"]),
                            "ward": r["ward"],
                            "median_price": int(r["median_price"]),
                            "n": int(r["n"]),
                        }
                        for r in rows
                    ],
                }

            if insight_key == "big_ticket":
                rows = run_query(
                    f"""
                    SELECT transaction_year,
                      COUNT(*) FILTER (WHERE trade_price < 10000000)                          as bracket_under_10m,
                      COUNT(*) FILTER (WHERE trade_price BETWEEN 10000000 AND 49999999)       as bracket_10_50m,
                      COUNT(*) FILTER (WHERE trade_price BETWEEN 50000000 AND 99999999)       as bracket_50_100m,
                      COUNT(*) FILTER (WHERE trade_price >= 100000000)                        as bracket_over_100m
                    FROM transactions t
                    WHERE trade_price IS NOT NULL
                      AND transaction_year >= 2010
                      AND unit_price > 0 AND unit_price < 50000000
                      {q_clause}
                      {loc_clause}
                    GROUP BY transaction_year
                    ORDER BY transaction_year
                    """,
                    tuple(loc_params),
                )
                cleaned = []
                for r in rows:
                    u10 = int(r["bracket_under_10m"] or 0)
                    b10 = int(r["bracket_10_50m"] or 0)
                    b50 = int(r["bracket_50_100m"] or 0)
                    o100 = int(r["bracket_over_100m"] or 0)
                    tot = u10 + b10 + b50 + o100
                    cleaned.append(
                        {
                            "transaction_year": int(r["transaction_year"]),
                            "bracket_under_10m": u10,
                            "bracket_10_50m": b10,
                            "bracket_50_100m": b50,
                            "bracket_over_100m": o100,
                            "total": tot,
                            "bracket_under_10m_pct": round(u10 / tot * 100.0, 2) if tot else 0.0,
                            "bracket_10_50m_pct": round(b10 / tot * 100.0, 2) if tot else 0.0,
                            "bracket_50_100m_pct": round(b50 / tot * 100.0, 2) if tot else 0.0,
                            "bracket_over_100m_pct": round(o100 / tot * 100.0, 2) if tot else 0.0,
                        }
                    )
                return {"insight": insight_key, "rows": cleaned}

            if insight_key == "zoning":
                rows = run_query(
                    f"""
                    SELECT
                      CASE
                        WHEN floor_area_ratio <= 80  THEN ?
                        WHEN floor_area_ratio <= 200 THEN ?
                        WHEN floor_area_ratio <= 400 THEN ?
                        ELSE                              ?
                      END as far_band,
                      COUNT(*) as n,
                      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
                    FROM transactions t
                    WHERE floor_area_ratio IS NOT NULL
                      AND transaction_year >= 2020
                      AND unit_price > 0 AND unit_price < 50000000
                      AND property_type_raw = ?
                      {q_clause}
                      {loc_clause}
                    GROUP BY far_band
                    HAVING COUNT(*) >= 100
                    ORDER BY far_band
                    """,
                    (
                        "1. ≤80% FAR",
                        "2. 100-200%",
                        "3. 200-400%",
                        "4. >400% FAR",
                        "Residential Land(Land Only)",
                        *loc_params,
                    ),
                )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "far_band": r["far_band"],
                            "n": int(r["n"]),
                            "median_price": int(r["median_price"]),
                        }
                        for r in rows
                    ],
                }

            if insight_key == "rural_surge":
                _, eff_max = _effective_year_range(year_min, year_max)
                rows = None
                if quality_filter == "exclude_critical":
                    try:
                        rows = run_query(
                            """
                            SELECT
                                name as prefecture,
                                transaction_year as year,
                                median_price_m2 as median_price
                            FROM mv_prefecture_yearly
                            WHERE is_all_types = TRUE
                              AND transaction_year BETWEEN 2016 AND ?
                              AND transactions >= 30
                            ORDER BY name, transaction_year
                            """,
                            (eff_max,),
                            reraise_schema_errors=True,
                        )
                    except SCHEMA_ERRORS:
                        logger.warning("mv_prefecture_yearly unavailable in rural_surge; falling back")
                        rows = None
                if rows is None:
                    rows = run_query(
                        f"""
                        SELECT
                            p.name_en as prefecture,
                            t.transaction_year as year,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price
                        FROM transactions t
                        JOIN prefectures p ON t.prefecture_code = p.code
                        WHERE t.unit_price IS NOT NULL
                          AND t.unit_price > 0
                          AND t.transaction_year BETWEEN 2016 AND ?
                          {q_clause}
                        GROUP BY p.name_en, t.transaction_year
                        HAVING COUNT(*) >= 30
                        ORDER BY p.name_en, t.transaction_year
                        """,
                        (eff_max,),
                    )

                prev_by_pref: Dict[str, Tuple[int, float]] = {}
                cleaned = []
                for r in rows:
                    pref_name = r["prefecture"]
                    yr = int(r["year"])
                    med = float(r["median_price"])
                    yoy_pct: Optional[float] = None
                    if pref_name in prev_by_pref:
                        prev_yr, prev_med = prev_by_pref[pref_name]
                        if yr == prev_yr + 1 and prev_med > 0:
                            yoy_pct = round((med - prev_med) / prev_med * 100.0, 2)
                    prev_by_pref[pref_name] = (yr, med)
                    cleaned.append(
                        {
                            "prefecture": pref_name,
                            "year": yr,
                            "median_price": int(r["median_price"]),
                            "yoy_pct": yoy_pct,
                        }
                    )
                return {"insight": insight_key, "rows": cleaned}

            if insight_key == "city_comparison":
                eff_min, eff_max = _effective_year_range(year_min, year_max)
                year_clause = ""
                yr_params: List[Any] = []
                if year_min is not None or year_max is not None:
                    year_clause = "AND t.transaction_year BETWEEN ? AND ?"
                    yr_params = [eff_min, eff_max]

                sapporo_likes = ["%Kita%jo%", "%Minami%jo%", "%Odori%", "%Sapporo%", "%Chuo%"]
                rows = run_query(
                    f"""
                    WITH labeled AS (
                        SELECT
                            CASE
                                WHEN t.municipality_code BETWEEN '13101' AND '13123' THEN 'Tokyo'
                                WHEN t.municipality_code BETWEEN '27102' AND '27128' THEN 'Osaka'
                                WHEN t.municipality_code BETWEEN '23101' AND '23116' THEN 'Nagoya'
                                WHEN t.municipality_code BETWEEN '40101' AND '40109' THEN 'Fukuoka'
                                WHEN t.municipality_code BETWEEN '26101' AND '26111' THEN 'Kyoto'
                                WHEN t.prefecture_code = '01' AND (
                                    t.district_name ILIKE ? OR
                                    t.district_name ILIKE ? OR
                                    t.district_name ILIKE ? OR
                                    t.district_name ILIKE ? OR
                                    t.district_name ILIKE ?
                                )
                                AND t.district_name NOT ILIKE ?
                                AND t.district_name NOT IN ('Chuo1jo', 'Chuo2jo', 'Omagarichuo')
                                AND t.district_name NOT IN ('Kyoeiodori', 'Minamiodori', 'Shimbashiodori', 'Kitaodori')
                                THEN 'Sapporo'
                            END as city,
                            t.transaction_year as year,
                            t.unit_price
                        FROM transactions t
                        WHERE (
                            t.municipality_code BETWEEN '13101' AND '13123'
                            OR t.municipality_code BETWEEN '27102' AND '27128'
                            OR t.municipality_code BETWEEN '23101' AND '23116'
                            OR t.municipality_code BETWEEN '40101' AND '40109'
                            OR t.municipality_code BETWEEN '26101' AND '26111'
                            OR (t.prefecture_code = '01' AND (
                                t.district_name ILIKE ? OR
                                t.district_name ILIKE ? OR
                                t.district_name ILIKE ? OR
                                t.district_name ILIKE ? OR
                                t.district_name ILIKE ?
                            ))
                        )
                          AND t.property_type_raw = ?
                          AND t.unit_price IS NOT NULL
                          AND t.unit_price > 0
                          {year_clause}
                          {q_clause}
                    )
                    SELECT city, year, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
                    FROM labeled
                    WHERE city IS NOT NULL
                    GROUP BY city, year
                    HAVING COUNT(*) >= 20
                    ORDER BY city, year
                    """,
                    (
                        *sapporo_likes,
                        "Kitago%",
                        *sapporo_likes,
                        CONDO_PROPERTY_TYPE,
                        *yr_params,
                    ),
                )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "city": r["city"],
                            "year": int(r["year"]),
                            "median_price": int(r["median_price"]),
                        }
                        for r in rows
                    ],
                }

            if insight_key == "tokyo_premium":
                rows = run_query(
                    f"""
                    SELECT
                        t.transaction_year as year,
                        CASE WHEN t.prefecture_code = '13' THEN 'Tokyo' ELSE 'National (ex-Tokyo)' END as segment,
                        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price
                    FROM transactions t
                    WHERE t.unit_price IS NOT NULL
                      AND t.unit_price > 0
                      {q_clause}
                    GROUP BY t.transaction_year, segment
                    HAVING COUNT(*) >= 100
                    ORDER BY t.transaction_year, segment
                    """
                )
                pivoted: Dict[int, Dict[str, Any]] = {}
                raw_rows = []
                for r in rows:
                    yr = int(r["year"])
                    seg = r["segment"]
                    med = int(r["median_price"])
                    raw_rows.append({"year": yr, "segment": seg, "median_price": med})
                    entry = pivoted.setdefault(yr, {"year": yr, "tokyo": None, "national_ex_tokyo": None})
                    if seg == "Tokyo":
                        entry["tokyo"] = med
                    else:
                        entry["national_ex_tokyo"] = med
                series = []
                for yr in sorted(pivoted):
                    entry = pivoted[yr]
                    tk = entry["tokyo"]
                    nat = entry["national_ex_tokyo"]
                    entry["ratio"] = round(tk / nat, 4) if tk and nat else None
                    series.append(entry)
                return {"insight": insight_key, "rows": raw_rows, "series": series}

            if insight_key == "fx_returns":
                rows = run_query(
                    f"""
                    WITH tx AS (
                        SELECT
                            t.transaction_year as year,
                            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::NUMERIC as median_jpy
                        FROM transactions t
                        WHERE t.property_type_raw = ?
                          AND t.transaction_year >= 2010
                          AND t.unit_price > 0 AND t.unit_price < 50000000
                          {q_clause}
                          {loc_clause}
                        GROUP BY t.transaction_year
                        HAVING COUNT(*) >= 30
                    ),
                    fx AS (
                        SELECT
                            year,
                            AVG(rate) FILTER (WHERE currency = 'USD') as usd_rate,
                            AVG(rate) FILTER (WHERE currency = 'EUR') as eur_rate,
                            AVG(rate) FILTER (WHERE currency = 'GBP') as gbp_rate
                        FROM fx_rates
                        GROUP BY year
                    )
                    SELECT tx.year, tx.median_jpy, fx.usd_rate, fx.eur_rate, fx.gbp_rate
                    FROM tx
                    JOIN fx ON fx.year = tx.year
                    ORDER BY tx.year
                    """,
                    (CONDO_PROPERTY_TYPE, *loc_params),
                )
                return {
                    "insight": insight_key,
                    "rows": [
                        {
                            "year": int(r["year"]),
                            "median_jpy": float(r["median_jpy"]),
                            "usd_rate": _to_float(r.get("usd_rate")),
                            "eur_rate": _to_float(r.get("eur_rate")),
                            "gbp_rate": _to_float(r.get("gbp_rate")),
                        }
                        for r in rows
                    ],
                }

            # property_type
            target_pref = pref or "13"
            eff_min, eff_max = _effective_year_range(year_min, year_max)
            prop_ph = _in_placeholders(INSIGHT_PROPERTY_TYPES)
            prop_params: List[Any] = [target_pref, *INSIGHT_PROPERTY_TYPES, eff_min, eff_max]
            muni_sql = ""
            if munis:
                muni_sql = f" AND t.municipality_code IN ({_in_placeholders(munis)})"
                prop_params.extend(munis)
            rows = run_query(
                f"""
                SELECT
                    t.property_type_raw as property_type,
                    t.transaction_year as year,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price
                FROM transactions t
                WHERE t.prefecture_code = ?
                  AND t.property_type_raw IN ({prop_ph})
                  AND t.transaction_year BETWEEN ? AND ?
                  AND t.unit_price IS NOT NULL
                  AND t.unit_price > 0
                  {q_clause}
                  {muni_sql}
                GROUP BY t.property_type_raw, t.transaction_year
                HAVING COUNT(*) >= 10
                ORDER BY t.property_type_raw, t.transaction_year
                """,
                tuple(prop_params),
            )
            counts_by_type: Dict[str, int] = {}
            cleaned = []
            for r in rows:
                pt = r["property_type"]
                counts_by_type[pt] = counts_by_type.get(pt, 0) + 1
                cleaned.append(
                    {
                        "property_type": pt,
                        "year": int(r["year"]),
                        "median_price": int(r["median_price"]),
                    }
                )
            sufficient = [pt for pt, cnt in counts_by_type.items() if cnt >= 3]
            return {
                "insight": insight_key,
                "sufficient_types": sufficient,
                "rows": cleaned,
            }

        is_national_unfiltered = (
            pref is None and not munis and year_min is None and year_max is None
        )
        if is_national_unfiltered:
            return cached(f"dashboard:insight:{insight_key}:{quality_filter}", _execute)
        return _execute()

    # -------------------------------------------------------------------------
    # 9. DATA AUDIT TAB
    # -------------------------------------------------------------------------

    @router.get("/audit/summary")
    def get_dashboard_audit_summary(response: Response):
        """Database coverage, quarterly counts, pipeline metadata, and quality breakdown."""
        response.headers["Cache-Control"] = "public, max-age=300"

        def _load():
            db_stats = _load_db_stats()
            metadata = _load_metadata()

            audit_rows: List[Dict[str, Any]] = []
            try:
                audit_rows = run_query("SELECT * FROM mv_db_summary", reraise_schema_errors=True)
            except SCHEMA_ERRORS:
                logger.warning("mv_db_summary unavailable in audit/summary; falling back")

            if not audit_rows or audit_rows[0].get("total_records") is None:
                audit_rows = run_query(
                    """
                    SELECT
                        COUNT(*) as total_records,
                        COUNT(*) FILTER (WHERE area_m2 = 9999) as sentinel_9999,
                        COUNT(*) FILTER (WHERE area_m2 = 8888) as sentinel_8888,
                        COUNT(*) FILTER (WHERE area_m2 <= 0) as invalid_area,
                        COUNT(*) FILTER (WHERE trade_price < 1000) as extreme_low_price,
                        COUNT(*) FILTER (
                            WHERE area_m2 IN (9999, 8888) OR area_m2 <= 0 OR trade_price < 1000
                        ) as flagged_count
                    FROM transactions
                    """
                )

            audit = audit_rows[0] if audit_rows else {}
            total_count = int(audit.get("total_records") or 0)
            flagged_count = int(audit.get("flagged_count") or 0)
            issues = [
                {
                    "code": key,
                    "label": label,
                    "count": int(audit.get(key) or 0),
                }
                for key, (label, _) in _AUDIT_ISSUE_CONDITIONS.items()
            ]
            return {
                "db_stats": db_stats,
                "metadata": metadata,
                "quality": {
                    "total_records": total_count,
                    "flagged_count": flagged_count,
                    "clean_count": max(0, total_count - flagged_count),
                    "issues": issues,
                },
            }

        return cached("dashboard:audit:summary", _load, ttl=300)

    @router.get("/audit/suspicious")
    def get_dashboard_audit_suspicious(
        response: Response,
        issues: Optional[str] = None,
        limit: Annotated[int, Query(ge=10, le=1000)] = 50,
    ):
        """Browse suspicious records flagged by critical data quality rules."""
        response.headers["Cache-Control"] = "public, max-age=300"

        chosen_conds: List[str] = []
        if issues:
            for token in issues.split(","):
                code = token.strip()
                if not code:
                    continue
                if code not in _AUDIT_ISSUE_CONDITIONS:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Invalid issue code '{code}'. Valid: {list(_AUDIT_ISSUE_CONDITIONS)}",
                    )
                sql_cond = _AUDIT_ISSUE_CONDITIONS[code][1]
                if sql_cond not in chosen_conds:
                    chosen_conds.append(sql_cond)

        if not chosen_conds:
            chosen_conds = [
                "t.area_m2 IN (9999, 8888)",
                "t.area_m2 <= 0",
                "t.trade_price < 1000",
            ]

        where_sql = "WHERE (" + " OR ".join(chosen_conds) + ")"
        rows = run_query(
            f"""
            SELECT
                t.id,
                t.prefecture_code,
                t.district_name,
                t.property_type_raw,
                t.trade_price,
                t.unit_price,
                t.area_m2,
                t.building_year,
                CASE
                    WHEN t.area_m2 = 9999 THEN 'Sentinel area (9999)'
                    WHEN t.area_m2 = 8888 THEN 'Sentinel area (8888)'
                    WHEN t.area_m2 <= 0 THEN 'Invalid area (<= 0)'
                    WHEN t.trade_price < 1000 THEN 'Extreme low price (< 1000 JPY)'
                END as issue_code
            FROM transactions t
            {where_sql}
            ORDER BY t.id DESC
            LIMIT ?
            """,
            (limit,),
        )
        return {
            "count": len(rows),
            "rows": [
                {
                    "id": int(r["id"]),
                    "prefecture_code": r.get("prefecture_code"),
                    "district_name": r.get("district_name"),
                    "property_type_raw": r.get("property_type_raw"),
                    "trade_price": _to_float(r.get("trade_price")),
                    "unit_price": _to_float(r.get("unit_price")),
                    "area_m2": _to_float(r.get("area_m2")),
                    "building_year": _to_int(r.get("building_year")),
                    "issue_code": r.get("issue_code"),
                }
                for r in rows
            ],
        }

    return router
