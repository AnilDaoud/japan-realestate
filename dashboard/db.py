"""Database connection pooling, query execution, unified filters, and MV-backed lookups."""

import logging
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pandas as pd
import psycopg2
from psycopg2 import InterfaceError, OperationalError
from psycopg2.errors import QueryCanceled, UndefinedColumn, UndefinedTable
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool
import streamlit as st

from dashboard.config import DATABASE_URL, DB_STATEMENT_TIMEOUT_MS

logger = logging.getLogger(__name__)


@st.cache_resource
def get_pool() -> ThreadedConnectionPool:
    """Create a thread-safe PostgreSQL connection pool shared across Streamlit sessions."""
    return ThreadedConnectionPool(
        minconn=1,
        maxconn=10,
        dsn=DATABASE_URL,
        options=f"-c statement_timeout={DB_STATEMENT_TIMEOUT_MS}",
    )


def _execute_raw(query: str, params: Optional[Iterable[Any]] = None) -> List[Dict[str, Any]]:
    pool = get_pool()
    param_tuple = tuple(params) if params else ()
    for attempt in range(2):
        conn = None
        broken = False
        try:
            conn = pool.getconn()
            conn.autocommit = True
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(query, param_tuple)
                return [dict(row) for row in cur.fetchall()]
        except QueryCanceled:
            logger.exception("Streamlit DB query timed out")
            raise
        except (OperationalError, InterfaceError):
            broken = True
            if attempt == 0:
                logger.warning("Stale Streamlit DB connection; retrying once")
                continue
            raise
        finally:
            if conn is not None:
                pool.putconn(conn, close=broken)
    return []


@st.cache_data(ttl=86400)
def run_query(query: str, params: Optional[Any] = None) -> pd.DataFrame:
    """Execute a read query via the pooled DB connection and return a DataFrame."""
    rows = _execute_raw(query, params)
    return pd.DataFrame(rows)


def has_transactions() -> bool:
    """Fast uncached empty-database guard (<1ms)."""
    try:
        rows = _execute_raw("SELECT 1 AS ok FROM transactions LIMIT 1")
        return bool(rows)
    except Exception as exc:
        err = str(exc)
        if "does not exist" in err or "relation" in err:
            return False
        logger.exception("Failed to check transactions table")
        raise


@st.cache_data(ttl=3600)
def get_total_transactions() -> int:
    """Get approximate/MV-backed total transactions count."""
    try:
        df = run_query("SELECT total_records FROM mv_db_summary")
        if not df.empty and df["total_records"].iloc[0] is not None:
            return int(df["total_records"].iloc[0])
    except Exception:
        pass
    df = run_query("SELECT COUNT(*) AS count FROM transactions")
    return int(df["count"].iloc[0]) if not df.empty else 0


def get_data_quality_filter(quality_mode: str = "exclude_critical") -> Tuple[str, List[Any]]:
    """Return WHERE clause fragment (leading AND) for data quality filtering."""
    if quality_mode == "exclude_critical":
        return (
            """
            AND t.area_m2 IS NOT NULL
            AND t.area_m2 NOT IN (9999, 8888)
            AND t.area_m2 > 0
            AND t.trade_price >= 1000
            """,
            [],
        )
    if quality_mode == "only_suspicious":
        return (
            """
            AND (t.area_m2 IN (9999, 8888) OR t.area_m2 <= 0 OR t.trade_price < 1000)
            """,
            [],
        )
    return "", []


def build_location_clause(
    prefecture_code: Optional[str],
    municipality_codes: Optional[List[str]],
) -> Tuple[str, List[Any]]:
    """Build optional location WHERE fragment for Insights queries."""
    params: List[Any] = []
    clause = ""
    if prefecture_code:
        clause += " AND t.prefecture_code = %s"
        params.append(prefecture_code)
        if municipality_codes:
            clause += " AND t.municipality_code = ANY(%s::bpchar[])"
            params.append(list(municipality_codes))
    return clause, params


def build_where_conditions(
    filters: Dict[str, Any],
    table_alias: str = "t.",
    exclude: Iterable[str] = (),
) -> Tuple[List[str], List[Any]]:
    """Build unified WHERE conditions + params shared across all dashboard tabs."""
    excluded = set(exclude)
    col = lambda name: f"{table_alias}{name}"

    conditions = [
        f"{col('unit_price')} IS NOT NULL",
        f"{col('unit_price')} > 0",
        f"{col('unit_price')} < 50000000",
    ]
    params: List[Any] = []

    if "prefecture_code" not in excluded and filters.get("prefecture_code"):
        conditions.append(f"{col('prefecture_code')} = %s")
        params.append(filters["prefecture_code"])

    if "municipality_codes" not in excluded:
        if filters.get("municipality_codes"):
            conditions.append(f"{col('municipality_code')} = ANY(%s::bpchar[])")
            params.append(list(filters["municipality_codes"]))
        elif filters.get("no_municipality_data"):
            conditions.append(f"{col('municipality_code')} IS NULL")

    if "districts" not in excluded and filters.get("districts"):
        conditions.append(f"{col('district_name')} = ANY(%s)")
        params.append(filters["districts"])

    if "property_types" not in excluded and filters.get("property_types"):
        conditions.append(f"{col('property_type_raw')} = ANY(%s)")
        params.append(filters["property_types"])

    if "structures" not in excluded and filters.get("structures"):
        conditions.append(f"{col('structure')} = ANY(%s)")
        params.append(filters["structures"])

    if "floor_plans" not in excluded and filters.get("floor_plans"):
        conditions.append(f"{col('floor_plan')} = ANY(%s)")
        params.append(filters["floor_plans"])

    if "year_range" not in excluded and filters.get("year_range"):
        conditions.append(f"{col('transaction_year')} BETWEEN %s AND %s")
        params.extend(filters["year_range"])

    if "building_year_range" not in excluded and filters.get("building_year_range"):
        conditions.append(f"{col('building_year')} BETWEEN %s AND %s")
        params.extend(filters["building_year_range"])

    if "price_range" not in excluded and filters.get("price_range"):
        conditions.append(f"{col('trade_price')} BETWEEN %s AND %s")
        params.extend([filters["price_range"][0] * 1_000_000, filters["price_range"][1] * 1_000_000])

    if "price_m2_range" not in excluded and filters.get("price_m2_range"):
        conditions.append(f"{col('unit_price')} BETWEEN %s AND %s")
        params.extend([filters["price_m2_range"][0] * 10_000, filters["price_m2_range"][1] * 10_000])

    if "area_range" not in excluded and filters.get("area_range"):
        conditions.append(f"{col('area_m2')} BETWEEN %s AND %s")
        params.extend(filters["area_range"])

    if "quality_filter" not in excluded:
        quality_filter = filters.get("quality_filter", "exclude_critical")
        if quality_filter == "exclude_critical":
            conditions.append(
                f"{col('area_m2')} IS NOT NULL AND {col('area_m2')} NOT IN (9999, 8888) "
                f"AND {col('area_m2')} > 0 AND {col('trade_price')} >= 1000"
            )
        elif quality_filter == "only_suspicious":
            conditions.append(
                f"({col('area_m2')} IN (9999, 8888) OR {col('area_m2')} <= 0 OR {col('trade_price')} < 1000)"
            )

    return conditions, params


def build_query(
    select_clause: str,
    filters: Dict[str, Any],
    group_by: Optional[str] = None,
    order_by: Optional[str] = None,
    limit: Optional[int] = None,
    exclude: Iterable[str] = (),
) -> Tuple[str, List[Any]]:
    """Build parameterized SQL query from unified filter dict."""
    query = f"SELECT {select_clause} FROM transactions t"
    if "ward" in select_clause.lower() or "m.name_en" in select_clause:
        query += " LEFT JOIN municipalities m ON t.municipality_code = m.code"

    conditions, params = build_where_conditions(filters, table_alias="t.", exclude=exclude)
    query += " WHERE " + " AND ".join(conditions)

    if group_by:
        query += f" GROUP BY {group_by}"
    if order_by:
        query += f" ORDER BY {order_by}"
    if limit is not None:
        query += " LIMIT %s"
        params.append(int(limit))

    return query, params


# =============================================================================
# REFERENCE DATA & MV-BACKED METADATA
# =============================================================================

@st.cache_data(ttl=86400)
def get_prefectures() -> pd.DataFrame:
    try:
        df = run_query(
            """
            SELECT code, name as name_en
            FROM mv_filter_options
            WHERE filter_type = 'prefecture'
            ORDER BY code
            """
        )
        if not df.empty:
            return df
    except Exception:
        pass
    return run_query(
        """
        SELECT DISTINCT p.code, p.name_en
        FROM prefectures p
        JOIN transactions t ON t.prefecture_code = p.code
        ORDER BY p.code
        """
    )


@st.cache_data(ttl=86400)
def get_municipalities(prefecture_code: str) -> pd.DataFrame:
    try:
        return run_query(
            """
            SELECT municipality_code AS code, name
            FROM mv_municipality_options
            WHERE prefecture_code = %s
            ORDER BY name
            """,
            (prefecture_code,),
        )
    except (UndefinedTable, UndefinedColumn):
        logger.warning("mv_municipality_options unavailable; falling back to transactions")
    return run_query(
        """
        SELECT DISTINCT m.code, COALESCE(m.name_en, m.name_ja) as name
        FROM municipalities m
        WHERE m.prefecture_code = %s
          AND EXISTS (SELECT 1 FROM transactions t WHERE t.municipality_code = m.code)
        ORDER BY name
        """,
        (prefecture_code,),
    )


@st.cache_data(ttl=86400)
def get_districts(municipality_codes: Optional[List[str]]) -> pd.DataFrame:
    if not municipality_codes:
        return pd.DataFrame(columns=["district_name"])
    muni_list = list(municipality_codes)
    try:
        return run_query(
            """
            SELECT DISTINCT district_name
            FROM mv_district_options
            WHERE municipality_code = ANY(%s::bpchar[])
            ORDER BY district_name
            """,
            (muni_list,),
        )
    except (UndefinedTable, UndefinedColumn):
        logger.warning("mv_district_options unavailable; falling back to transactions")
    return run_query(
        """
        SELECT DISTINCT district_name
        FROM transactions
        WHERE municipality_code = ANY(%s::bpchar[])
          AND district_name IS NOT NULL
          AND district_name != ''
        ORDER BY district_name
        """,
        (muni_list,),
    )


@st.cache_data(ttl=86400)
def get_districts_by_prefecture(prefecture_code: str) -> pd.DataFrame:
    try:
        return run_query(
            """
            SELECT district_name
            FROM mv_district_options
            WHERE prefecture_code = %s
              AND municipality_code IS NULL
            ORDER BY district_name
            LIMIT 500
            """,
            (prefecture_code,),
        )
    except (UndefinedTable, UndefinedColumn):
        logger.warning("mv_district_options unavailable; falling back to transactions")
    return run_query(
        """
        SELECT DISTINCT district_name
        FROM transactions
        WHERE prefecture_code = %s
          AND municipality_code IS NULL
          AND district_name IS NOT NULL
          AND district_name != ''
        ORDER BY district_name
        LIMIT 500
        """,
        (prefecture_code,),
    )


@st.cache_data(ttl=86400)
def search_districts(prefecture_code: str, search_term: str) -> pd.DataFrame:
    if not search_term or len(search_term) < 2:
        return pd.DataFrame(columns=["district_name", "tx_count"])
    try:
        return run_query(
            """
            SELECT district_name, SUM(tx_count)::BIGINT AS tx_count
            FROM mv_district_options
            WHERE prefecture_code = %s
              AND district_name ILIKE %s
            GROUP BY district_name
            ORDER BY tx_count DESC
            LIMIT 50
            """,
            (prefecture_code, f"%{search_term}%"),
        )
    except (UndefinedTable, UndefinedColumn):
        logger.warning("mv_district_options unavailable; falling back to transactions")
    return run_query(
        """
        SELECT district_name, COUNT(*) as tx_count
        FROM transactions
        WHERE prefecture_code = %s
          AND district_name IS NOT NULL
          AND district_name != ''
          AND district_name ILIKE %s
        GROUP BY district_name
        ORDER BY tx_count DESC
        LIMIT 50
        """,
        (prefecture_code, f"%{search_term}%"),
    )


@st.cache_data(ttl=86400)
def get_property_types() -> pd.DataFrame:
    try:
        df = run_query(
            """
            SELECT name as property_type_raw
            FROM mv_filter_options
            WHERE filter_type = 'property_type' AND name IS NOT NULL AND name != ''
            ORDER BY name
            """
        )
        if not df.empty:
            return df
    except Exception:
        pass
    return run_query(
        """
        SELECT DISTINCT property_type_raw
        FROM transactions
        WHERE property_type_raw IS NOT NULL AND property_type_raw != ''
        ORDER BY property_type_raw
        """
    )


@st.cache_data(ttl=86400)
def get_structures() -> pd.DataFrame:
    try:
        df = run_query(
            """
            SELECT name as structure
            FROM mv_filter_options
            WHERE filter_type = 'structure' AND name IS NOT NULL AND name != ''
            ORDER BY name
            """
        )
        if not df.empty:
            return df
    except Exception:
        pass
    return run_query(
        """
        SELECT DISTINCT structure
        FROM transactions
        WHERE structure IS NOT NULL AND structure != ''
        ORDER BY structure
        """
    )


@st.cache_data(ttl=86400)
def get_floor_plans() -> pd.DataFrame:
    try:
        df = run_query(
            """
            SELECT name as floor_plan
            FROM mv_filter_options
            WHERE filter_type = 'floor_plan' AND name IS NOT NULL AND name != ''
            ORDER BY name
            """
        )
        if not df.empty:
            return df
    except Exception:
        pass
    return run_query(
        """
        SELECT DISTINCT floor_plan
        FROM transactions
        WHERE floor_plan IS NOT NULL AND floor_plan != ''
        ORDER BY floor_plan
        """
    )


@st.cache_data(ttl=86400)
def get_year_range() -> Tuple[Optional[int], Optional[int]]:
    try:
        mv = run_query("SELECT min_transaction_year as min_year, max_transaction_year as max_year FROM mv_year_ranges")
        if not mv.empty and mv["min_year"].iloc[0] is not None:
            return int(mv["min_year"].iloc[0]), int(mv["max_year"].iloc[0])
    except Exception:
        pass
    result = run_query("SELECT MIN(transaction_year) as min_year, MAX(transaction_year) as max_year FROM transactions")
    if result.empty or result["min_year"].iloc[0] is None:
        return None, None
    return int(result["min_year"].iloc[0]), int(result["max_year"].iloc[0])


@st.cache_data(ttl=86400)
def get_building_year_range() -> Tuple[Optional[int], Optional[int]]:
    try:
        mv = run_query("SELECT min_building_year as min_year, max_building_year as max_year FROM mv_year_ranges")
        if not mv.empty and mv["min_year"].iloc[0] is not None:
            return int(mv["min_year"].iloc[0]), int(mv["max_year"].iloc[0])
    except Exception:
        pass
    result = run_query(
        """
        SELECT MIN(building_year) as min_year, MAX(building_year) as max_year
        FROM transactions
        WHERE building_year IS NOT NULL AND building_year > 1900
        """
    )
    if result.empty or result["min_year"].iloc[0] is None:
        return None, None
    return int(result["min_year"].iloc[0]), int(result["max_year"].iloc[0])


@st.cache_data(ttl=300)
def get_db_stats() -> Optional[Dict[str, Any]]:
    """Get database statistics: record counts by year, latest quarter, total records."""
    df = pd.DataFrame()
    try:
        df = run_query(
            """
            SELECT transaction_year, transaction_quarter, count
            FROM mv_quarterly_counts
            WHERE transaction_quarter IS NOT NULL
            ORDER BY transaction_year DESC, transaction_quarter DESC NULLS LAST
            """
        )
    except Exception:
        pass
    if df.empty:
        df = run_query(
            """
            SELECT transaction_year, transaction_quarter, COUNT(*) as count
            FROM transactions
            WHERE transaction_quarter IS NOT NULL
            GROUP BY transaction_year, transaction_quarter
            ORDER BY transaction_year DESC, transaction_quarter DESC NULLS LAST
            """
        )
    if df.empty:
        return None

    latest = df.iloc[0]
    yearly = (
        df.groupby("transaction_year")["count"]
        .sum()
        .reset_index()
        .sort_values("transaction_year", ascending=False)
    )
    return {
        "latest_year": int(latest["transaction_year"]),
        "latest_quarter": int(latest["transaction_quarter"]),
        "latest_count": int(latest["count"]),
        "total_records": int(yearly["count"].sum()),
        "yearly": yearly.to_dict("records"),
        "quarterly": df.to_dict("records"),
    }


@st.cache_data(ttl=300)
def get_audit_summary() -> Dict[str, Any]:
    """Single-row summary + quality breakdown backed by mv_db_summary (1 scan fallback)."""
    try:
        df = run_query("SELECT * FROM mv_db_summary")
        if not df.empty and df["total_records"].iloc[0] is not None:
            return {k: int(v) if isinstance(v, (int, float)) else v for k, v in df.iloc[0].to_dict().items()}
    except Exception:
        pass
    df = run_query(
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
    return df.iloc[0].to_dict() if not df.empty else {}


@st.cache_data(ttl=300)
def get_db_metadata() -> Dict[str, str]:
    try:
        df = run_query("SELECT key, value FROM metadata")
        if not df.empty:
            return dict(zip(df["key"], df["value"]))
    except Exception:
        pass
    return {}


@st.cache_data(ttl=86400)
def get_historical_fx_rates(start_year: int, end_year: int, target_currency: str = "USD") -> Dict[Tuple[int, int], float]:
    """Fetch historical quarterly FX rates from database."""
    result = run_query(
        """
        SELECT year, quarter, rate
        FROM fx_rates
        WHERE currency = %s
          AND year BETWEEN %s AND %s
        ORDER BY year, quarter
        """,
        (target_currency, start_year, end_year),
    )
    rates: Dict[Tuple[int, int], float] = {}
    if not result.empty:
        for yr, qtr, rt in zip(result["year"], result["quarter"], result["rate"]):
            rates[(int(yr), int(qtr))] = float(rt)
    return rates


@st.cache_data(ttl=86400)
def get_current_fx_rate(target_currency: str = "USD") -> Optional[float]:
    """Get the most recent FX rate for display purposes."""
    result = run_query(
        """
        SELECT rate
        FROM fx_rates
        WHERE currency = %s
        ORDER BY year DESC, quarter DESC
        LIMIT 1
        """,
        (target_currency,),
    )
    if not result.empty:
        return float(result["rate"].iloc[0])
    return None
