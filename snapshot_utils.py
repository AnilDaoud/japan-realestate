"""
Area Snapshot Shared SQL Helpers
================================
Shared query builders for the Area Snapshot feature. Used by both the FastAPI
backend (``api.py``) and the Streamlit dashboard (``app.py``) so the REST
endpoint and the dashboard tab compute identical distributions:
p25/p50/p75/p90 for total price and unit price per municipality, broken down
by property segment and condominium size band, plus top districts ranked by
median unit price.

All builders return ``(query, params)`` tuples suitable for psycopg2. The
``params`` list is ordered exactly like the ``%s`` placeholders appear in the
query text (municipality codes first, then feature-specific values, then any
``extra_params`` from the caller's shared filter conditions).
"""

import re

# =============================================================================
# SNAPSHOT CONSTANTS
# =============================================================================

MAX_SNAPSHOT_MUNICIPALITIES = 3

SNAPSHOT_DISTRICT_LIMIT_DEFAULT = 10
SNAPSHOT_DISTRICT_LIMIT_MAX = 50

SNAPSHOT_LOW_SAMPLE_COUNT = 10

CONDO_PROPERTY_TYPE = "Pre-owned Condominiums, etc."

SNAPSHOT_MUNICIPALITY_KEYS = (
    "municipality_code",
    "municipality_name",
    "transaction_count",
    "total_price_p25",
    "total_price_p50",
    "total_price_p75",
    "total_price_p90",
    "unit_price_p25",
    "unit_price_p50",
    "unit_price_p75",
    "unit_price_p90",
    "earliest_year",
    "latest_year",
    "avg_area_m2",
)

_MUNICIPALITY_CODE_RE = re.compile(r"^\d{1,5}$")

_BASE_CONDITIONS = [
    "t.trade_price IS NOT NULL",
    "t.trade_price >= 1000",
    "t.unit_price IS NOT NULL",
    "t.unit_price > 0",
    "t.unit_price < 50000000",
    "t.area_m2 IS NOT NULL",
    "t.area_m2 > 0",
    "t.area_m2 NOT IN (9999, 8888)",
]


# =============================================================================
# VALIDATION
# =============================================================================

def parse_municipality_codes(value):
    """Validate and normalize the ``municipality_codes`` snapshot parameter."""
    if value is None or not str(value).strip():
        raise ValueError(
            "municipality_codes is required (comma-separated codes, "
            f"1-{MAX_SNAPSHOT_MUNICIPALITIES} codes, e.g. '47201')"
        )

    codes = []
    for item in str(value).split(","):
        item = item.strip()
        if not item:
            continue
        if not _MUNICIPALITY_CODE_RE.match(item):
            raise ValueError(
                f"Invalid municipality code: '{item}' (expected 1-5 digits, e.g. '47201')"
            )
        if item not in codes:
            codes.append(item)

    if not codes:
        raise ValueError(
            "municipality_codes is required (comma-separated codes, "
            f"1-{MAX_SNAPSHOT_MUNICIPALITIES} codes, e.g. '47201')"
        )
    if len(codes) > MAX_SNAPSHOT_MUNICIPALITIES:
        raise ValueError(
            f"Too many municipality codes: got {len(codes)}, "
            f"maximum is {MAX_SNAPSHOT_MUNICIPALITIES}"
        )
    return codes


def empty_snapshot_municipality(code):
    """Build the stable empty-state entry for one requested municipality."""
    entry = {key: None for key in SNAPSHOT_MUNICIPALITY_KEYS}
    entry["municipality_code"] = code
    entry["transaction_count"] = 0
    entry["segments"] = []
    entry["size_bands"] = []
    return entry


# =============================================================================
# SQL FRAGMENTS
# =============================================================================

def _percentile_agg_columns():
    """Compute p25/p50/p75/p90 for trade_price and unit_price with 2 sorts instead of 8."""
    return """
        COUNT(*) as transaction_count,
        PERCENTILE_CONT(ARRAY[0.25, 0.5, 0.75, 0.9]) WITHIN GROUP (ORDER BY t.trade_price) as tp,
        PERCENTILE_CONT(ARRAY[0.25, 0.5, 0.75, 0.9]) WITHIN GROUP (ORDER BY t.unit_price) as up
    """


def _percentile_select_columns():
    """Unpack the 2 percentile arrays produced by ``_percentile_agg_columns``."""
    return """
        transaction_count,
        tp[1]::BIGINT as total_price_p25,
        tp[2]::BIGINT as total_price_p50,
        tp[3]::BIGINT as total_price_p75,
        tp[4]::BIGINT as total_price_p90,
        up[1]::BIGINT as unit_price_p25,
        up[2]::BIGINT as unit_price_p50,
        up[3]::BIGINT as unit_price_p75,
        up[4]::BIGINT as unit_price_p90
    """


def _size_band_expr():
    """Condo size bands matching the dashboard's Property Size cohorts."""
    return """
        CASE
            WHEN t.area_m2 <= 30 THEN 'Compact (<=30m2)'
            WHEN t.area_m2 <= 50 THEN 'Small (>30-50m2)'
            WHEN t.area_m2 <= 70 THEN 'Medium (>50-70m2)'
            WHEN t.area_m2 <= 100 THEN 'Large (>70-100m2)'
            ELSE 'XL (>100m2)'
        END
    """


def _size_band_order_expr():
    """Sort key that keeps size bands in ascending size order."""
    return """
        CASE
            WHEN t.area_m2 <= 30 THEN 1
            WHEN t.area_m2 <= 50 THEN 2
            WHEN t.area_m2 <= 70 THEN 3
            WHEN t.area_m2 <= 100 THEN 4
            ELSE 5
        END
    """


def _snapshot_where(codes, extra_conditions=None, extra_params=None,
                    extra_first_conditions=None, extra_first_params=None):
    """Build the shared WHERE clause preserving parameter placeholder order."""
    placeholders = ",".join(["%s"] * len(codes))
    conditions = [f"t.municipality_code IN ({placeholders})"] + _BASE_CONDITIONS
    params = list(codes)
    if extra_first_conditions:
        conditions.extend(extra_first_conditions)
        params.extend(extra_first_params or [])
    if extra_conditions:
        conditions.extend(extra_conditions)
        params.extend(extra_params or [])
    return " WHERE " + " AND ".join(conditions), params


# =============================================================================
# QUERY BUILDERS
# =============================================================================

def build_snapshot_overall_query(codes, extra_conditions=None, extra_params=None):
    """One row per municipality: overall distribution + span facts."""
    where, params = _snapshot_where(codes, extra_conditions, extra_params)
    query = f"""
    WITH agg AS (
        SELECT
            t.municipality_code,
            COALESCE(m.name_en, m.name_ja) as municipality_name,
            {_percentile_agg_columns()},
            MIN(t.transaction_year) as earliest_year,
            MAX(t.transaction_year) as latest_year,
            ROUND(AVG(t.area_m2), 1) as avg_area_m2
        FROM transactions t
        JOIN municipalities m ON m.code = t.municipality_code
        {where}
        GROUP BY t.municipality_code, COALESCE(m.name_en, m.name_ja)
    )
    SELECT
        municipality_code,
        municipality_name,
        {_percentile_select_columns()},
        earliest_year,
        latest_year,
        avg_area_m2
    FROM agg
    ORDER BY municipality_code
    """
    return query, params


def build_snapshot_segment_query(codes, extra_conditions=None, extra_params=None):
    """One row per municipality x property segment (property type label)."""
    where, params = _snapshot_where(codes, extra_conditions, extra_params)
    segment_expr = "COALESCE(NULLIF(t.property_type_raw, ''), 'Unspecified')"
    query = f"""
    WITH agg AS (
        SELECT
            t.municipality_code,
            COALESCE(m.name_en, m.name_ja) as municipality_name,
            {segment_expr} as segment,
            {_percentile_agg_columns()}
        FROM transactions t
        JOIN municipalities m ON m.code = t.municipality_code
        {where}
        GROUP BY t.municipality_code, COALESCE(m.name_en, m.name_ja), {segment_expr}
    )
    SELECT
        municipality_code,
        municipality_name,
        segment,
        {_percentile_select_columns()}
    FROM agg
    ORDER BY municipality_code, transaction_count DESC
    """
    return query, params


def build_snapshot_size_band_query(codes, extra_conditions=None, extra_params=None):
    """One row per municipality x condo size band (direct indexed predicate)."""
    where, params = _snapshot_where(
        codes,
        extra_conditions,
        extra_params,
        extra_first_conditions=[
            "t.property_type_raw = %s",
        ],
        extra_first_params=[CONDO_PROPERTY_TYPE],
    )
    band_expr = _size_band_expr()
    order_expr = _size_band_order_expr()
    query = f"""
    WITH agg AS (
        SELECT
            t.municipality_code,
            COALESCE(m.name_en, m.name_ja) as municipality_name,
            {band_expr} as size_band,
            {order_expr} as band_order,
            {_percentile_agg_columns()}
        FROM transactions t
        JOIN municipalities m ON m.code = t.municipality_code
        {where}
        GROUP BY t.municipality_code, COALESCE(m.name_en, m.name_ja), {band_expr}, {order_expr}
    )
    SELECT
        municipality_code,
        municipality_name,
        size_band,
        {_percentile_select_columns()}
    FROM agg
    ORDER BY municipality_code, band_order
    """
    return query, params


def build_snapshot_district_query(codes, district_limit=SNAPSHOT_DISTRICT_LIMIT_DEFAULT,
                                  extra_conditions=None, extra_params=None):
    """Top districts across the selected municipalities, ranked by median unit price."""
    where, params = _snapshot_where(
        codes,
        extra_conditions,
        extra_params,
        extra_first_conditions=[
            "t.district_name IS NOT NULL",
            "t.district_name != ''",
        ],
    )
    query = f"""
    WITH agg AS (
        SELECT
            t.municipality_code,
            COALESCE(m.name_en, m.name_ja) as municipality_name,
            t.district_name as district_name,
            {_percentile_agg_columns()}
        FROM transactions t
        JOIN municipalities m ON m.code = t.municipality_code
        {where}
        GROUP BY t.municipality_code, COALESCE(m.name_en, m.name_ja), t.district_name
    )
    SELECT
        municipality_code,
        municipality_name,
        district_name,
        {_percentile_select_columns()}
    FROM agg
    ORDER BY unit_price_p50 DESC NULLS LAST
    LIMIT %s
    """
    params.append(district_limit)
    return query, params
