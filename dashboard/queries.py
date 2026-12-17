"""Domain query functions for KPIs, Charts, Area Comparison, Cohorts, Districts, and Insights."""

import logging
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
from psycopg2.errors import UndefinedColumn, UndefinedTable
import streamlit as st

from dashboard.config import INSIGHT_PROPERTY_TYPES
from dashboard.db import (
    build_location_clause,
    build_query,
    build_where_conditions,
    get_data_quality_filter,
    run_query,
)
from snapshot_utils import (
    SNAPSHOT_LOW_SAMPLE_COUNT,
    build_snapshot_district_query,
    build_snapshot_overall_query,
    build_snapshot_segment_query,
    build_snapshot_size_band_query,
    empty_snapshot_municipality,
)

logger = logging.getLogger(__name__)


def _has_no_advanced_filters(filters: Dict[str, Any]) -> bool:
    """Return True when only default quality + location + property type + year range filters apply."""
    if filters.get("quality_filter", "exclude_critical") != "exclude_critical":
        return False
    return not any(
        filters.get(k)
        for k in (
            "districts",
            "structures",
            "floor_plans",
            "building_year_range",
            "price_range",
            "price_m2_range",
            "area_range",
        )
    )


# =============================================================================
# TOP KPI STRIP (UNIFIED FILTERS)
# =============================================================================

def get_period_summary_stats(filters: Dict[str, Any]) -> Tuple[int, float]:
    """Fetch matching transaction count and period median unit price in ONE query."""
    query, params = build_query(
        """
        COUNT(*) as count,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as median_unit_price
        """,
        filters,
    )
    df = run_query(query, params)
    if df.empty:
        return 0, 0.0
    cnt = int(df["count"].iloc[0] or 0)
    med = float(df["median_unit_price"].iloc[0] or 0.0)
    return cnt, med


def _to_q_idx(year: int, quarter: int) -> int:
    return int(year) * 4 + (int(quarter) - 1)


def _from_q_idx(q_idx: int) -> Tuple[int, int]:
    return (q_idx // 4, (q_idx % 4) + 1)


def _format_ttm_window(end_year: int, end_quarter: int) -> str:
    start_yr, start_q = _from_q_idx(_to_q_idx(end_year, end_quarter) - 3)
    return f"{start_yr} Q{start_q}–{end_year} Q{end_quarter}"


def _resolve_latest_quarter(
    filters: Dict[str, Any],
    exclude: Tuple[str, ...] = (),
) -> Tuple[Optional[int], Optional[int]]:
    """Resolve the latest (year, quarter) matching filters within year_range."""
    excluded = set(exclude)
    pref = None if "prefecture_code" in excluded else filters.get("prefecture_code")
    munis = [] if "municipality_codes" in excluded else (filters.get("municipality_codes") or [])
    no_muni = False if "municipality_codes" in excluded else bool(filters.get("no_municipality_data"))
    props = filters.get("property_types") or []
    yr_lo, yr_hi = filters.get("year_range", (2005, 2026))

    mv_check_ok = (
        filters.get("quality_filter", "exclude_critical") == "exclude_critical"
        and not any(
            filters.get(k)
            for k in (
                "structures",
                "floor_plans",
                "building_year_range",
                "price_range",
                "price_m2_range",
                "area_range",
            )
        )
        and ("districts" in excluded or not filters.get("districts"))
    )

    if mv_check_ok:
        try:
            mv_df = None
            if "prefecture_code" in excluded and len(props) <= 1:
                if not props:
                    mv_df = run_query(
                        """
                        SELECT transaction_year, transaction_quarter
                        FROM mv_prefecture_trends
                        WHERE is_all_types = TRUE
                          AND transaction_year BETWEEN %s AND %s
                        ORDER BY transaction_year DESC, transaction_quarter DESC
                        LIMIT 1
                        """,
                        (int(yr_lo), int(yr_hi)),
                    )
                else:
                    mv_df = run_query(
                        """
                        SELECT transaction_year, transaction_quarter
                        FROM mv_prefecture_trends
                        WHERE is_all_types = FALSE
                          AND property_type_raw = %s
                          AND transaction_year BETWEEN %s AND %s
                        ORDER BY transaction_year DESC, transaction_quarter DESC
                        LIMIT 1
                        """,
                        (props[0], int(yr_lo), int(yr_hi)),
                    )
            elif pref and len(props) == 1 and len(munis) == 1:
                mv_df = run_query(
                    """
                    SELECT transaction_year, transaction_quarter
                    FROM mv_price_trends
                    WHERE prefecture_code = %s
                      AND municipality_code = %s
                      AND property_type_raw = %s
                      AND property_type_key IS NOT NULL
                      AND transaction_year BETWEEN %s AND %s
                    ORDER BY transaction_year DESC, transaction_quarter DESC
                    LIMIT 1
                    """,
                    (pref, munis[0], props[0], int(yr_lo), int(yr_hi)),
                )
            elif pref and len(props) == 1 and no_muni and not munis:
                mv_df = run_query(
                    """
                    SELECT transaction_year, transaction_quarter
                    FROM mv_price_trends
                    WHERE prefecture_code = %s
                      AND municipality_code IS NULL
                      AND property_type_raw = %s
                      AND property_type_key IS NOT NULL
                      AND transaction_year BETWEEN %s AND %s
                    ORDER BY transaction_year DESC, transaction_quarter DESC
                    LIMIT 1
                    """,
                    (pref, props[0], int(yr_lo), int(yr_hi)),
                )
            elif pref and not munis and not no_muni and len(props) <= 1:
                if not props:
                    mv_df = run_query(
                        """
                        SELECT transaction_year, transaction_quarter
                        FROM mv_prefecture_trends
                        WHERE prefecture_code = %s
                          AND is_all_types = TRUE
                          AND transaction_year BETWEEN %s AND %s
                        ORDER BY transaction_year DESC, transaction_quarter DESC
                        LIMIT 1
                        """,
                        (pref, int(yr_lo), int(yr_hi)),
                    )
                else:
                    mv_df = run_query(
                        """
                        SELECT transaction_year, transaction_quarter
                        FROM mv_prefecture_trends
                        WHERE prefecture_code = %s
                          AND is_all_types = FALSE
                          AND property_type_raw = %s
                          AND transaction_year BETWEEN %s AND %s
                        ORDER BY transaction_year DESC, transaction_quarter DESC
                        LIMIT 1
                        """,
                        (pref, props[0], int(yr_lo), int(yr_hi)),
                    )

            if mv_df is not None:
                if mv_df.empty:
                    return None, None
                return int(mv_df["transaction_year"].iloc[0]), int(mv_df["transaction_quarter"].iloc[0])
        except (UndefinedTable, UndefinedColumn):
            logger.warning("MV fast path unavailable in _resolve_latest_quarter; falling back to transactions")

    conditions, params = build_where_conditions(filters, table_alias="t.", exclude=exclude)
    conditions.append("t.transaction_quarter IS NOT NULL")
    latest_sql = (
        f"SELECT t.transaction_year, t.transaction_quarter FROM transactions t "
        f"WHERE {' AND '.join(conditions)} "
        f"ORDER BY t.transaction_year DESC, t.transaction_quarter DESC NULLS LAST LIMIT 1"
    )
    latest_df = run_query(latest_sql, params)
    if latest_df.empty:
        return None, None
    return int(latest_df["transaction_year"].iloc[0]), int(latest_df["transaction_quarter"].iloc[0])


def get_latest_median_and_yoy(
    filters: Dict[str, Any],
) -> Tuple[Optional[float], Optional[str], Optional[int], Optional[int], Optional[float]]:
    """Get trailing-4-quarter (TTM) median unit price and YoY % vs prior 4 quarters."""
    latest_year, latest_quarter = _resolve_latest_quarter(filters)
    if latest_year is None or latest_quarter is None:
        return None, None, None, None, None

    end_q = _to_q_idx(latest_year, latest_quarter)
    cur_lo, cur_hi = end_q - 3, end_q
    prev_lo, prev_hi = end_q - 7, end_q - 4
    min_yr = _from_q_idx(prev_lo)[0]

    no_year_conds, no_year_params = build_where_conditions(
        filters, table_alias="t.", exclude=("year_range",)
    )
    no_year_conds.append("t.transaction_quarter IS NOT NULL")
    no_year_conds.append("t.transaction_year BETWEEN %s AND %s")
    no_year_params.extend([min_yr, latest_year])

    q_expr = "(t.transaction_year * 4 + t.transaction_quarter - 1)"
    yoy_sql = f"""
        SELECT
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                FILTER (WHERE {q_expr} BETWEEN %s AND %s) as cur_median,
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                FILTER (WHERE {q_expr} BETWEEN %s AND %s) as prev_median
        FROM transactions t
        WHERE {" AND ".join(no_year_conds)}
    """
    yoy_params = [cur_lo, cur_hi, prev_lo, prev_hi, *no_year_params]
    res = run_query(yoy_sql, yoy_params)
    if res.empty or res["cur_median"].iloc[0] is None:
        return None, None, None, None, None

    cur_med = float(res["cur_median"].iloc[0])
    prev_med = float(res["prev_median"].iloc[0]) if res["prev_median"].iloc[0] else None
    yoy_pct = ((cur_med - prev_med) / prev_med * 100.0) if prev_med and prev_med > 0 else None
    return cur_med, _format_ttm_window(latest_year, latest_quarter), latest_year, latest_quarter, yoy_pct


# =============================================================================
# CHARTS TAB
# =============================================================================

def get_price_trends(
    filters: Dict[str, Any],
    frequency: str = "Quarterly",
    by_municipality: bool = False,
) -> pd.DataFrame:
    pref = filters.get("prefecture_code")
    if frequency == "Quarterly" and _has_no_advanced_filters(filters) and pref:
        yr_lo, yr_hi = filters.get("year_range", (2005, 2026))
        munis = filters.get("municipality_codes") or []
        props = filters.get("property_types") or []
        no_muni = bool(filters.get("no_municipality_data"))
        try:
            # Case 1: Municipality-level or no_municipality_data with 1 property type
            if len(props) == 1 and (
                len(munis) == 1
                or (len(munis) >= 2 and by_municipality)
                or (no_muni and not munis and not by_municipality)
            ):
                muni_cols = "t.municipality_code, COALESCE(m.name_en, m.name_ja) as ward, " if by_municipality else ""
                muni_join = "LEFT JOIN municipalities m ON t.municipality_code = m.code " if by_municipality else ""
                order_by = "t.transaction_year, t.transaction_quarter" + (", ward" if by_municipality else "")
                if munis:
                    return run_query(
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
                        WHERE t.prefecture_code = %s
                          AND t.municipality_code = ANY(%s::bpchar[])
                          AND t.property_type_raw = %s
                          AND t.property_type_key IS NOT NULL
                          AND t.transaction_year BETWEEN %s AND %s
                        ORDER BY {order_by}
                        """,
                        (pref, list(munis), props[0], int(yr_lo), int(yr_hi)),
                    )
                return run_query(
                    f"""
                    SELECT
                        t.transaction_year,
                        t.transaction_quarter,
                        t.transaction_count,
                        ROUND(t.avg_price_m2) as avg_price_m2,
                        t.median_price_m2::DOUBLE PRECISION as median_price_m2,
                        ROUND(t.avg_price) as avg_price
                    FROM mv_price_trends t
                    WHERE t.prefecture_code = %s
                      AND t.municipality_code IS NULL
                      AND t.property_type_raw = %s
                      AND t.property_type_key IS NOT NULL
                      AND t.transaction_year BETWEEN %s AND %s
                    ORDER BY t.transaction_year, t.transaction_quarter
                    """,
                    (pref, props[0], int(yr_lo), int(yr_hi)),
                )

            # Case 2: Prefecture-wide (0 or 1 property type)
            if not munis and not no_muni and not by_municipality and len(props) <= 1:
                if not props:
                    return run_query(
                        """
                        SELECT
                            transaction_year,
                            transaction_quarter,
                            transaction_count,
                            ROUND(avg_price_m2) as avg_price_m2,
                            median_price_m2::DOUBLE PRECISION as median_price_m2,
                            ROUND(avg_price) as avg_price
                        FROM mv_prefecture_trends
                        WHERE prefecture_code = %s
                          AND is_all_types = TRUE
                          AND transaction_year BETWEEN %s AND %s
                        ORDER BY transaction_year, transaction_quarter
                        """,
                        (pref, int(yr_lo), int(yr_hi)),
                    )
                return run_query(
                    """
                    SELECT
                        transaction_year,
                        transaction_quarter,
                        transaction_count,
                        ROUND(avg_price_m2) as avg_price_m2,
                        median_price_m2::DOUBLE PRECISION as median_price_m2,
                        ROUND(avg_price) as avg_price
                    FROM mv_prefecture_trends
                    WHERE prefecture_code = %s
                      AND is_all_types = FALSE
                      AND property_type_raw = %s
                      AND transaction_year BETWEEN %s AND %s
                    ORDER BY transaction_year, transaction_quarter
                    """,
                    (pref, props[0], int(yr_lo), int(yr_hi)),
                )
        except (UndefinedTable, UndefinedColumn):
            logger.warning("MV fast path unavailable in get_price_trends; falling back to transactions")

    muni_cols = "t.municipality_code, COALESCE(m.name_en, m.name_ja) as ward, " if by_municipality else ""
    muni_group = "t.municipality_code, COALESCE(m.name_en, m.name_ja), " if by_municipality else ""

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
        order_by = "t.transaction_year, t.transaction_quarter" + (", ward" if by_municipality else "")

    query, params = build_query(select, filters, group_by=group_by, order_by=order_by)
    return run_query(query, params)


def get_histogram_data(filters: Dict[str, Any], limit: int = 50000) -> pd.DataFrame:
    select = "t.unit_price, t.transaction_year, t.transaction_quarter"
    query, params = build_query(select, filters, limit=limit)
    return run_query(query, params)


def get_scatter_data(
    filters: Dict[str, Any],
    total_matching: Optional[int] = None,
    limit: int = 5000,
) -> pd.DataFrame:
    """Fast scatter sample without full-table ORDER BY RANDOM() sort on large sets."""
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
    conditions, params = build_where_conditions(filters, table_alias="t.")
    conditions.append("t.transaction_quarter IS NOT NULL")
    # Deterministic modulo stride sampling avoids sorting hundreds of thousands of rows
    if total_matching is not None and total_matching > limit * 3:
        stride = max(2, int(total_matching // limit))
        conditions.append("MOD(t.id, %s) = 0")
        params.append(stride)
        query = f"SELECT {select} FROM transactions t WHERE {' AND '.join(conditions)} LIMIT %s"
        params.append(limit)
    else:
        query = (
            f"SELECT {select} FROM transactions t WHERE {' AND '.join(conditions)} "
            f"ORDER BY RANDOM() LIMIT %s"
        )
        params.append(limit)
    return run_query(query, params)


# =============================================================================
# AREA COMPARISON TAB
# =============================================================================

def get_area_comparison_data(filters: Dict[str, Any], latest_only: bool = False) -> pd.DataFrame:
    """Municipality comparison within active prefecture using consistent TTM YoY."""
    end_yr, end_qtr = _resolve_latest_quarter(filters, exclude=("municipality_codes", "districts"))
    if end_yr is None or end_qtr is None:
        return pd.DataFrame()

    end_q = _to_q_idx(end_yr, end_qtr)
    cur_lo, cur_hi = end_q - 3, end_q
    prev_lo, prev_hi = end_q - 7, end_q - 4
    prev_min_yr = _from_q_idx(prev_lo)[0]
    ttm_window = _format_ttm_window(end_yr, end_qtr)
    ttm_prev_window = _format_ttm_window(*_from_q_idx(prev_hi))

    year_start, year_end = filters.get("year_range", (2005, 2026))
    pref = filters.get("prefecture_code")
    props = filters.get("property_types") or []
    if latest_only and end_qtr == 4 and _has_no_advanced_filters(filters) and pref and len(props) == 1:
        prev_year = end_yr - 1
        try:
            df = run_query(
                """
                SELECT
                    municipality_code,
                    name,
                    COALESCE(MAX(transactions) FILTER (WHERE transaction_year = %s), 0)::BIGINT as transactions,
                    ROUND(MAX(avg_price_m2) FILTER (WHERE transaction_year = %s)) as avg_price_m2,
                    MAX(median_price_m2) FILTER (WHERE transaction_year = %s) as median_price_m2,
                    MAX(median_price_m2) FILTER (WHERE transaction_year = %s) as latest_median_m2,
                    MAX(median_price_m2) FILTER (WHERE transaction_year = %s) as prev_median_m2
                FROM mv_ward_stats
                WHERE prefecture_code = %s
                  AND property_type_raw = %s
                  AND transaction_year IN (%s, %s)
                GROUP BY municipality_code, name
                HAVING COALESCE(MAX(transactions) FILTER (WHERE transaction_year = %s), 0) >= 5
                ORDER BY median_price_m2 DESC NULLS LAST
                """,
                (
                    end_yr,
                    end_yr,
                    end_yr,
                    end_yr,
                    prev_year,
                    pref,
                    props[0],
                    end_yr,
                    prev_year,
                    end_yr,
                ),
            )
            if not df.empty:
                cur = pd.to_numeric(df["latest_median_m2"], errors="coerce")
                prev = pd.to_numeric(df["prev_median_m2"], errors="coerce")
                df["yoy_pct"] = ((cur - prev) / prev * 100.0).where(prev > 0)
            df.attrs["ttm_window"] = ttm_window
            df.attrs["ttm_prev_window"] = ttm_prev_window
            return df
        except (UndefinedTable, UndefinedColumn):
            logger.warning("mv_ward_stats unavailable in get_area_comparison_data; falling back to transactions")

    conditions, params = build_where_conditions(
        filters, table_alias="t.", exclude=("municipality_codes", "districts", "year_range")
    )
    conditions.append("t.transaction_quarter IS NOT NULL")
    q_expr = "(t.transaction_year * 4 + t.transaction_quarter - 1)"

    if latest_only:
        conditions.append("t.transaction_year BETWEEN %s AND %s")
        params.extend([prev_min_yr, end_yr])
        query = f"""
            SELECT
                m.code as municipality_code,
                COALESCE(m.name_en, m.name_ja) as name,
                COUNT(*) FILTER (WHERE {q_expr} BETWEEN %s AND %s) as transactions,
                ROUND(AVG(t.unit_price) FILTER (WHERE {q_expr} BETWEEN %s AND %s)) as avg_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN %s AND %s)::INTEGER as median_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN %s AND %s)::INTEGER as prev_median_m2
            FROM transactions t
            JOIN municipalities m ON t.municipality_code = m.code
            WHERE {" AND ".join(conditions)}
            GROUP BY m.code, m.name_en, m.name_ja
            HAVING COUNT(*) FILTER (WHERE {q_expr} BETWEEN %s AND %s) >= 5
            ORDER BY median_price_m2 DESC NULLS LAST
        """
        full_params = [
            cur_lo, cur_hi, cur_lo, cur_hi, cur_lo, cur_hi,
            prev_lo, prev_hi, *params, cur_lo, cur_hi,
        ]
        df = run_query(query, full_params)
        if not df.empty:
            df["latest_median_m2"] = df["median_price_m2"]
    else:
        conditions.append("t.transaction_year BETWEEN %s AND %s")
        params.extend([min(year_start, prev_min_yr), max(year_end, end_yr)])
        query = f"""
            SELECT
                m.code as municipality_code,
                COALESCE(m.name_en, m.name_ja) as name,
                COUNT(*) FILTER (WHERE t.transaction_year BETWEEN %s AND %s) as transactions,
                ROUND(AVG(t.unit_price) FILTER (WHERE t.transaction_year BETWEEN %s AND %s)) as avg_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE t.transaction_year BETWEEN %s AND %s)::INTEGER as median_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN %s AND %s)::INTEGER as latest_median_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN %s AND %s)::INTEGER as prev_median_m2
            FROM transactions t
            JOIN municipalities m ON t.municipality_code = m.code
            WHERE {" AND ".join(conditions)}
            GROUP BY m.code, m.name_en, m.name_ja
            HAVING COUNT(*) FILTER (WHERE t.transaction_year BETWEEN %s AND %s) >= 5
            ORDER BY median_price_m2 DESC NULLS LAST
        """
        full_params = [
            year_start, year_end, year_start, year_end, year_start, year_end,
            cur_lo, cur_hi, prev_lo, prev_hi, *params, year_start, year_end,
        ]
        df = run_query(query, full_params)

    if not df.empty:
        cur = pd.to_numeric(df["latest_median_m2"], errors="coerce")
        prev = pd.to_numeric(df["prev_median_m2"], errors="coerce")
        df["yoy_pct"] = ((cur - prev) / prev * 100.0).where(prev > 0)
    df.attrs["ttm_window"] = ttm_window
    df.attrs["ttm_prev_window"] = ttm_prev_window
    return df


def get_prefecture_comparison_data(filters: Dict[str, Any], latest_only: bool = False) -> pd.DataFrame:
    """All-Japan 47-prefecture comparison using consistent TTM YoY."""
    end_yr, end_qtr = _resolve_latest_quarter(
        filters, exclude=("prefecture_code", "municipality_codes", "districts")
    )
    if end_yr is None or end_qtr is None:
        return pd.DataFrame()

    end_q = _to_q_idx(end_yr, end_qtr)
    cur_lo, cur_hi = end_q - 3, end_q
    prev_lo, prev_hi = end_q - 7, end_q - 4
    prev_min_yr = _from_q_idx(prev_lo)[0]
    ttm_window = _format_ttm_window(end_yr, end_qtr)
    ttm_prev_window = _format_ttm_window(*_from_q_idx(prev_hi))

    year_start, year_end = filters.get("year_range", (2005, 2026))
    props = filters.get("property_types") or []
    if latest_only and end_qtr == 4 and _has_no_advanced_filters(filters) and len(props) <= 1:
        prev_year = end_yr - 1
        try:
            prop_filter = "is_all_types = TRUE" if not props else "is_all_types = FALSE AND property_type_raw = %s"
            params: List[Any] = [
                end_yr,
                end_yr,
                end_yr,
                end_yr,
                prev_year,
            ]
            if props:
                params.append(props[0])
            params.extend([end_yr, prev_year, end_yr])
            df = run_query(
                f"""
                SELECT
                    prefecture_code,
                    name,
                    COALESCE(MAX(transactions) FILTER (WHERE transaction_year = %s), 0)::BIGINT as transactions,
                    ROUND(MAX(avg_price_m2) FILTER (WHERE transaction_year = %s)) as avg_price_m2,
                    MAX(median_price_m2) FILTER (WHERE transaction_year = %s) as median_price_m2,
                    MAX(median_price_m2) FILTER (WHERE transaction_year = %s) as latest_median_m2,
                    MAX(median_price_m2) FILTER (WHERE transaction_year = %s) as prev_median_m2
                FROM mv_prefecture_yearly
                WHERE {prop_filter}
                  AND transaction_year IN (%s, %s)
                GROUP BY prefecture_code, name
                HAVING COALESCE(MAX(transactions) FILTER (WHERE transaction_year = %s), 0) >= 10
                ORDER BY median_price_m2 DESC NULLS LAST
                """,
                params,
            )
            if not df.empty:
                cur = pd.to_numeric(df["latest_median_m2"], errors="coerce")
                prev = pd.to_numeric(df["prev_median_m2"], errors="coerce")
                df["yoy_pct"] = ((cur - prev) / prev * 100.0).where(prev > 0)
            df.attrs["ttm_window"] = ttm_window
            df.attrs["ttm_prev_window"] = ttm_prev_window
            return df
        except (UndefinedTable, UndefinedColumn):
            logger.warning("mv_prefecture_yearly unavailable in get_prefecture_comparison_data; falling back to transactions")

    conditions, params = build_where_conditions(
        filters,
        table_alias="t.",
        exclude=("prefecture_code", "municipality_codes", "districts", "year_range"),
    )
    conditions.append("t.transaction_quarter IS NOT NULL")
    q_expr = "(t.transaction_year * 4 + t.transaction_quarter - 1)"

    if latest_only:
        conditions.append("t.transaction_year BETWEEN %s AND %s")
        params.extend([prev_min_yr, end_yr])
        query = f"""
            SELECT
                p.code as prefecture_code,
                p.name_en as name,
                COUNT(*) FILTER (WHERE {q_expr} BETWEEN %s AND %s) as transactions,
                ROUND(AVG(t.unit_price) FILTER (WHERE {q_expr} BETWEEN %s AND %s)) as avg_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN %s AND %s)::INTEGER as median_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN %s AND %s)::INTEGER as prev_median_m2
            FROM transactions t
            JOIN prefectures p ON t.prefecture_code = p.code
            WHERE {" AND ".join(conditions)}
            GROUP BY p.code, p.name_en
            HAVING COUNT(*) FILTER (WHERE {q_expr} BETWEEN %s AND %s) >= 10
            ORDER BY median_price_m2 DESC NULLS LAST
        """
        full_params = [
            cur_lo, cur_hi, cur_lo, cur_hi, cur_lo, cur_hi,
            prev_lo, prev_hi, *params, cur_lo, cur_hi,
        ]
        df = run_query(query, full_params)
        if not df.empty:
            df["latest_median_m2"] = df["median_price_m2"]
    else:
        conditions.append("t.transaction_year BETWEEN %s AND %s")
        params.extend([min(year_start, prev_min_yr), max(year_end, end_yr)])
        query = f"""
            SELECT
                p.code as prefecture_code,
                p.name_en as name,
                COUNT(*) FILTER (WHERE t.transaction_year BETWEEN %s AND %s) as transactions,
                ROUND(AVG(t.unit_price) FILTER (WHERE t.transaction_year BETWEEN %s AND %s)) as avg_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE t.transaction_year BETWEEN %s AND %s)::INTEGER as median_price_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN %s AND %s)::INTEGER as latest_median_m2,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                    FILTER (WHERE {q_expr} BETWEEN %s AND %s)::INTEGER as prev_median_m2
            FROM transactions t
            JOIN prefectures p ON t.prefecture_code = p.code
            WHERE {" AND ".join(conditions)}
            GROUP BY p.code, p.name_en
            HAVING COUNT(*) FILTER (WHERE t.transaction_year BETWEEN %s AND %s) >= 10
            ORDER BY median_price_m2 DESC NULLS LAST
        """
        full_params = [
            year_start, year_end, year_start, year_end, year_start, year_end,
            cur_lo, cur_hi, prev_lo, prev_hi, *params, year_start, year_end,
        ]
        df = run_query(query, full_params)

    if not df.empty:
        cur = pd.to_numeric(df["latest_median_m2"], errors="coerce")
        prev = pd.to_numeric(df["prev_median_m2"], errors="coerce")
        df["yoy_pct"] = ((cur - prev) / prev * 100.0).where(prev > 0)
    df.attrs["ttm_window"] = ttm_window
    df.attrs["ttm_prev_window"] = ttm_prev_window
    return df


# =============================================================================
# AREA SNAPSHOT TAB
# =============================================================================

@st.cache_data(ttl=3600)
def get_area_snapshot_data(
    codes: List[str],
    extra_conditions: List[str],
    extra_params: List[Any],
    district_limit: int,
) -> Dict[str, Any]:
    codes = list(codes)
    conds = list(extra_conditions) or None
    params = list(extra_params) or None

    overall = run_query(*build_snapshot_overall_query(codes, conds, params))
    segments = run_query(*build_snapshot_segment_query(codes, conds, params))
    size_bands = run_query(*build_snapshot_size_band_query(codes, conds, params))
    top_districts = run_query(*build_snapshot_district_query(codes, district_limit, conds, params))

    by_municipality = {
        row["municipality_code"]: {**row, "segments": [], "size_bands": []}
        for row in overall.to_dict("records")
    }
    for code in codes:
        by_municipality.setdefault(code, empty_snapshot_municipality(code))
    for row in segments.to_dict("records"):
        entry = by_municipality.get(row["municipality_code"])
        if entry is not None:
            entry["segments"].append(row)
    for row in size_bands.to_dict("records"):
        entry = by_municipality.get(row["municipality_code"])
        if entry is not None:
            entry["size_bands"].append(row)

    return {
        "parameters": {
            "municipality_codes": codes,
            "district_limit": district_limit,
            "low_sample_threshold": SNAPSHOT_LOW_SAMPLE_COUNT,
        },
        "municipalities": [by_municipality[code] for code in codes],
        "top_districts": top_districts.to_dict("records"),
    }


# =============================================================================
# COHORTS TAB (SQL AGGREGATION)
# =============================================================================

def get_cohort_trends(
    filters: Dict[str, Any],
    cohort_type: str,
    selected_cohorts: List[Any],
    selected_names: Optional[List[str]] = None,
) -> pd.DataFrame:
    """Bucket and aggregate cohorts inside PostgreSQL instead of fetching raw rows."""
    if not selected_cohorts:
        return pd.DataFrame()

    conditions, params = build_where_conditions(filters, table_alias="t.")
    conditions.append("t.transaction_quarter IS NOT NULL")
    case_parts: List[str] = []
    case_params: List[Any] = []

    if cohort_type == "Building Age":
        conditions.append("t.building_year IS NOT NULL")
        age_expr = "(t.transaction_year - t.building_year)"
        for bucket in sorted(selected_cohorts):
            case_parts.append(f"WHEN {age_expr} BETWEEN %s AND %s THEN %s")
            case_params.extend([bucket - 2, bucket + 2, f"{bucket}yr"])
    elif cohort_type == "Property Size":
        conditions.append("t.area_m2 IS NOT NULL")
        for name, (low, high) in zip(selected_names or [], selected_cohorts):
            if low == 0:
                case_parts.append("WHEN t.area_m2 <= %s THEN %s")
                case_params.extend([high, name])
            else:
                case_parts.append("WHEN t.area_m2 > %s AND t.area_m2 <= %s THEN %s")
                case_params.extend([low, high, name])
    else:  # Total Price (millions of JPY)
        conditions.append("t.trade_price IS NOT NULL")
        for name, (low, high) in zip(selected_names or [], selected_cohorts):
            if low == 0:
                case_parts.append("WHEN t.trade_price <= %s THEN %s")
                case_params.extend([high * 1_000_000, name])
            else:
                case_parts.append("WHEN t.trade_price > %s AND t.trade_price <= %s THEN %s")
                case_params.extend([low * 1_000_000, high * 1_000_000, name])

    if not case_parts:
        return pd.DataFrame()

    cohort_expr = "CASE " + " ".join(case_parts) + " ELSE NULL END"
    query = f"""
        WITH bucketed AS (
            SELECT
                t.transaction_year,
                t.transaction_quarter,
                {cohort_expr} as cohort,
                t.unit_price
            FROM transactions t
            WHERE {" AND ".join(conditions)}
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
    """
    return run_query(query, [*case_params, *params])


# =============================================================================
# DISTRICT TAB
# =============================================================================

def get_district_rankings(filters: Dict[str, Any], limit: int = 50) -> pd.DataFrame:
    conditions, params = build_where_conditions(filters, table_alias="t.", exclude=("districts",))
    conditions.extend(["t.district_name IS NOT NULL", "t.district_name != ''"])
    query = f"""
        SELECT
            t.district_name,
            COUNT(*) as transaction_count,
            ROUND(AVG(t.unit_price)) as avg_price_m2,
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price_m2
        FROM transactions t
        WHERE {" AND ".join(conditions)}
        GROUP BY t.district_name
        HAVING COUNT(*) >= 5
        ORDER BY median_price_m2 DESC
        LIMIT %s
    """
    return run_query(query, [*params, int(limit)])


def get_district_price_trends(
    districts: List[str],
    filters: Dict[str, Any],
    frequency: str = "Quarterly",
) -> pd.DataFrame:
    if not districts:
        return pd.DataFrame()
    conditions, params = build_where_conditions(filters, table_alias="t.", exclude=("districts",))
    conditions.append("t.district_name = ANY(%s)")
    params.append(districts)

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

    query = f"""
        SELECT {select}
        FROM transactions t
        WHERE {" AND ".join(conditions)}
        GROUP BY {group_by}
        HAVING COUNT(*) >= 3
        ORDER BY {order_by}
    """
    return run_query(query, params)


# =============================================================================
# INSIGHTS DATA FUNCTIONS
# =============================================================================

@st.cache_data(ttl=86400)
def get_rural_surge_data(quality_filter: str = "exclude_critical", max_year: int = 2026) -> pd.DataFrame:
    if quality_filter == "exclude_critical":
        try:
            return run_query(
                """
                SELECT
                    name as prefecture,
                    transaction_year as year,
                    median_price_m2 as median_price
                FROM mv_prefecture_yearly
                WHERE is_all_types = TRUE
                  AND transaction_year BETWEEN 2016 AND %s
                  AND transactions >= 30
                ORDER BY name, transaction_year
                """,
                (int(max_year),),
            )
        except (UndefinedTable, UndefinedColumn):
            logger.warning("mv_prefecture_yearly unavailable in get_rural_surge_data; falling back to transactions")

    quality_clause, _ = get_data_quality_filter(quality_filter)
    query = f"""
        SELECT
            p.name_en as prefecture,
            t.transaction_year as year,
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price
        FROM transactions t
        JOIN prefectures p ON t.prefecture_code = p.code
        WHERE t.unit_price IS NOT NULL
          AND t.unit_price > 0
          AND t.transaction_year BETWEEN 2016 AND %s
          {quality_clause}
        GROUP BY p.name_en, t.transaction_year
        HAVING COUNT(*) >= 30
        ORDER BY p.name_en, t.transaction_year
    """
    return run_query(query, (int(max_year),))


@st.cache_data(ttl=86400)
def get_city_comparison_data(
    quality_filter: str = "exclude_critical",
    year_range: Optional[Tuple[int, int]] = None,
) -> pd.DataFrame:
    quality_clause, _ = get_data_quality_filter(quality_filter)
    params: List[Any] = []
    year_clause = ""
    if year_range:
        year_clause = "AND t.transaction_year BETWEEN %s AND %s"
        params.extend(year_range)

    query = f"""
        WITH labeled AS (
            SELECT
                CASE
                    WHEN t.municipality_code BETWEEN '13101' AND '13123' THEN 'Tokyo'
                    WHEN t.municipality_code BETWEEN '27102' AND '27128' THEN 'Osaka'
                    WHEN t.municipality_code BETWEEN '23101' AND '23116' THEN 'Nagoya'
                    WHEN t.municipality_code BETWEEN '40101' AND '40109' THEN 'Fukuoka'
                    WHEN t.municipality_code BETWEEN '26101' AND '26111' THEN 'Kyoto'
                    WHEN t.prefecture_code = '01' AND (
                        t.district_name ILIKE '%%Kita%%jo%%' OR
                        t.district_name ILIKE '%%Minami%%jo%%' OR
                        t.district_name ILIKE '%%Odori%%' OR
                        t.district_name ILIKE '%%Sapporo%%' OR
                        t.district_name ILIKE '%%Chuo%%'
                    )
                    AND t.district_name NOT ILIKE 'Kitago%%'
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
                    t.district_name ILIKE '%%Kita%%jo%%' OR
                    t.district_name ILIKE '%%Minami%%jo%%' OR
                    t.district_name ILIKE '%%Odori%%' OR
                    t.district_name ILIKE '%%Sapporo%%' OR
                    t.district_name ILIKE '%%Chuo%%'
                ))
            )
              AND t.property_type_raw = 'Pre-owned Condominiums, etc.'
              AND t.unit_price IS NOT NULL
              AND t.unit_price > 0
              {year_clause}
              {quality_clause}
        )
        SELECT city, year, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
        FROM labeled
        WHERE city IS NOT NULL
        GROUP BY city, year
        HAVING COUNT(*) >= 20
        ORDER BY city, year
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_tokyo_premium_data(quality_filter: str = "exclude_critical") -> pd.DataFrame:
    quality_clause, _ = get_data_quality_filter(quality_filter)
    query = f"""
        SELECT
            t.transaction_year as year,
            CASE WHEN t.prefecture_code = '13' THEN 'Tokyo' ELSE 'National (ex-Tokyo)' END as segment,
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price
        FROM transactions t
        WHERE t.unit_price IS NOT NULL
          AND t.unit_price > 0
          {quality_clause}
        GROUP BY t.transaction_year, segment
        HAVING COUNT(*) >= 100
        ORDER BY t.transaction_year, segment
    """
    return run_query(query)


@st.cache_data(ttl=86400)
def get_renovation_premium_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
        SELECT renovation,
          (building_age / 5 * 5) as age_bucket,
          COUNT(*) as n,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
        FROM transactions t
        WHERE renovation IN ('Done', 'Not yet')
          AND building_age BETWEEN 0 AND 55
          AND unit_price > 0 AND unit_price < 50000000
          AND property_type_raw = 'Pre-owned Condominiums, etc.'
          {quality_clause}
          {location_clause}
        GROUP BY renovation, age_bucket
        HAVING COUNT(*) >= 50
        ORDER BY age_bucket, renovation
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_volume_price_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
        SELECT transaction_year,
          COUNT(*) FILTER (WHERE property_type_raw = 'Pre-owned Condominiums, etc.') as condo_count,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)
            FILTER (WHERE property_type_raw = 'Pre-owned Condominiums, etc.')::INTEGER as median_price
        FROM transactions t
        WHERE unit_price > 0 AND unit_price < 50000000
          AND transaction_year >= 2010
          {quality_clause}
          {location_clause}
        GROUP BY transaction_year
        ORDER BY transaction_year
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_condo_depreciation_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
        SELECT building_age,
          COUNT(*) as n,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
        FROM transactions t
        WHERE transaction_year >= 2022
          AND building_age BETWEEN 0 AND 55
          AND unit_price > 0 AND unit_price < 50000000
          AND property_type_raw = 'Pre-owned Condominiums, etc.'
          {quality_clause}
          {location_clause}
        GROUP BY building_age
        HAVING COUNT(*) >= 20
        ORDER BY building_age
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_structure_type_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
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
          AND property_type_raw = 'Residential Land(Land and Building)'
          {quality_clause}
          {location_clause}
        GROUP BY transaction_year, structure_group
        HAVING COUNT(*) >= 30
        ORDER BY transaction_year, structure_group
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_seasonal_index_data(quality_filter="exclude_critical"):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    query = f"""
        SELECT transaction_year, transaction_quarter,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price,
          COUNT(*) as n
        FROM transactions t
        WHERE transaction_year >= 2015
          AND transaction_quarter IS NOT NULL
          AND unit_price > 0 AND unit_price < 50000000
          {quality_clause}
        GROUP BY transaction_year, transaction_quarter
        ORDER BY transaction_year, transaction_quarter
    """
    return run_query(query)


@st.cache_data(ttl=86400)
def get_auction_discount_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
        SELECT
          CASE
            WHEN remarks ILIKE '%%auction%%' OR remarks ILIKE '%%arbiter%%' THEN 'Auction/Court'
            WHEN remarks ILIKE '%%related%%' THEN 'Related Party'
            WHEN remarks ILIKE '%%adjacent%%' THEN 'Adjacent Land'
            ELSE 'Arms-length'
          END as deal_type,
          property_type_raw,
          COUNT(*) as n,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
        FROM transactions t
        WHERE unit_price > 0 AND unit_price < 50000000
          AND property_type_raw IN ('Pre-owned Condominiums, etc.', 'Residential Land(Land and Building)')
          {quality_clause}
          {location_clause}
        GROUP BY deal_type, property_type_raw
        HAVING COUNT(*) >= 50
        ORDER BY property_type_raw, deal_type
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_land_shape_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
        SELECT land_shape,
          COUNT(*) as n,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
        FROM transactions t
        WHERE land_shape IS NOT NULL AND land_shape != ''
          AND transaction_year >= 2020
          AND unit_price > 0 AND unit_price < 50000000
          AND property_type_raw = 'Residential Land(Land Only)'
          {quality_clause}
          {location_clause}
        GROUP BY land_shape
        HAVING COUNT(*) >= 100
        ORDER BY median_price DESC
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_road_width_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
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
          AND property_type_raw = 'Residential Land(Land Only)'
          {quality_clause}
          {location_clause}
        GROUP BY road_band
        HAVING COUNT(*) >= 100
        ORDER BY road_band
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_tokyo_ward_rankings_data(quality_filter="exclude_critical"):
    if quality_filter == "exclude_critical":
        try:
            return run_query(
                """
                SELECT
                    transaction_year,
                    name_en as ward,
                    median_price_m2 as median_price,
                    transactions as n
                FROM mv_ward_stats
                WHERE prefecture_code = '13'
                  AND property_type_raw = 'Pre-owned Condominiums, etc.'
                  AND transaction_year >= 2010
                  AND name_en LIKE '%%Ward%%'
                  AND transactions >= 20
                ORDER BY transaction_year, median_price DESC
                """
            )
        except (UndefinedTable, UndefinedColumn):
            logger.warning("mv_ward_stats unavailable in get_tokyo_ward_rankings_data; falling back to transactions")

    quality_clause, _ = get_data_quality_filter(quality_filter)
    query = f"""
        SELECT t.transaction_year,
          m.name_en as ward,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price,
          COUNT(*) as n
        FROM transactions t
        JOIN municipalities m ON t.municipality_code = m.code
        WHERE t.prefecture_code = '13'
          AND t.property_type_raw = 'Pre-owned Condominiums, etc.'
          AND t.transaction_year >= 2010
          AND t.unit_price > 0 AND t.unit_price < 50000000
          AND m.name_en LIKE '%%Ward%%'
          {quality_clause}
        GROUP BY t.transaction_year, m.name_en
        HAVING COUNT(*) >= 20
        ORDER BY t.transaction_year, median_price DESC
    """
    return run_query(query)


@st.cache_data(ttl=86400)
def get_big_ticket_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
        SELECT transaction_year,
          COUNT(*) FILTER (WHERE trade_price < 10000000)                          as bracket_under_10m,
          COUNT(*) FILTER (WHERE trade_price BETWEEN 10000000 AND 49999999)       as bracket_10_50m,
          COUNT(*) FILTER (WHERE trade_price BETWEEN 50000000 AND 99999999)       as bracket_50_100m,
          COUNT(*) FILTER (WHERE trade_price >= 100000000)                        as bracket_over_100m
        FROM transactions t
        WHERE trade_price IS NOT NULL
          AND transaction_year >= 2010
          AND unit_price > 0 AND unit_price < 50000000
          {quality_clause}
          {location_clause}
        GROUP BY transaction_year
        ORDER BY transaction_year
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_zoning_density_data(quality_filter="exclude_critical", prefecture_code=None, municipality_codes=None):
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
        SELECT
          CASE
            WHEN floor_area_ratio <= 80  THEN '1. ≤80%% FAR'
            WHEN floor_area_ratio <= 200 THEN '2. 100-200%%'
            WHEN floor_area_ratio <= 400 THEN '3. 200-400%%'
            ELSE                              '4. >400%% FAR'
          END as far_band,
          COUNT(*) as n,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER as median_price
        FROM transactions t
        WHERE floor_area_ratio IS NOT NULL
          AND transaction_year >= 2020
          AND unit_price > 0 AND unit_price < 50000000
          AND property_type_raw = 'Residential Land(Land Only)'
          {quality_clause}
          {location_clause}
        GROUP BY far_band
        HAVING COUNT(*) >= 100
        ORDER BY far_band
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_fx_returns_data(
    quality_filter: str = "exclude_critical",
    prefecture_code: Optional[str] = None,
    municipality_codes: Optional[List[str]] = None,
) -> pd.DataFrame:
    """Yearly condo median price in JPY alongside annual average FX rates for USD/EUR/GBP."""
    quality_clause, _ = get_data_quality_filter(quality_filter)
    location_clause, params = build_location_clause(prefecture_code, municipality_codes)
    query = f"""
        WITH tx AS (
            SELECT
                t.transaction_year as year,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::NUMERIC as median_jpy
            FROM transactions t
            WHERE t.property_type_raw = 'Pre-owned Condominiums, etc.'
              AND t.transaction_year >= 2010
              AND t.unit_price > 0 AND t.unit_price < 50000000
              {quality_clause}
              {location_clause}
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
    """
    return run_query(query, params)


@st.cache_data(ttl=86400)
def get_property_type_trends(filters: Dict[str, Any]) -> pd.DataFrame:
    prefecture_code = filters.get("prefecture_code", "13")
    municipality_codes = filters.get("municipality_codes") or []
    year_start, year_end = filters.get("year_range", (2016, 2026))
    quality_filter = filters.get("quality_filter", "exclude_critical")

    quality_clause, _ = get_data_quality_filter(quality_filter)
    query = f"""
        SELECT
            t.property_type_raw as property_type,
            t.transaction_year as year,
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price
        FROM transactions t
        WHERE t.prefecture_code = %s
          AND t.property_type_raw = ANY(%s)
          AND t.transaction_year BETWEEN %s AND %s
          AND t.unit_price IS NOT NULL
          AND t.unit_price > 0
          {quality_clause}
    """
    params: List[Any] = [prefecture_code, INSIGHT_PROPERTY_TYPES, year_start, year_end]

    if municipality_codes:
        query += " AND t.municipality_code = ANY(%s::bpchar[])"
        params.append(list(municipality_codes))

    query += """
        GROUP BY t.property_type_raw, t.transaction_year
        HAVING COUNT(*) >= 10
        ORDER BY t.property_type_raw, t.transaction_year
    """
    return run_query(query, params)
