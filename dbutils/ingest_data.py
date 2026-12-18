"""
MLIT Data Ingestion Pipeline
=============================
Fetches transaction data from MLIT API and loads into DuckDB.

Usage:
    python dbutils/ingest_data.py --year 2023 --prefecture 13
    python dbutils/ingest_data.py --full --prefecture 13
    python dbutils/ingest_data.py --recent-years 2
    python dbutils/ingest_data.py --incremental
    python dbutils/ingest_data.py --incremental --lookback-quarters 3
    python dbutils/ingest_data.py --refresh-fx-only
    python dbutils/ingest_data.py --refresh-views
    python dbutils/ingest_data.py --validate BUILD.duckdb --baseline BACKUP.duckdb
"""

import argparse
from datetime import date, datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Dict, List, Optional

import duckdb
import requests

# Ensure repo root is importable when invoked as `python dbutils/ingest_data.py`
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dbutils.duckdb_schema import (  # noqa: E402
    configure_utc_logging,
    create_base_tables,
    refresh_summary_tables,
)


# =============================================================================
# MLIT API CLIENT
# =============================================================================

MLIT_API_BASE = "https://www.reinfolib.mlit.go.jp/ex-api/external"

PREFECTURE_CODES = {
    "Hokkaido": "01", "北海道": "01",
    "Aomori": "02", "青森県": "02",
    "Iwate": "03", "岩手県": "03",
    "Miyagi": "04", "宮城県": "04",
    "Akita": "05", "秋田県": "05",
    "Yamagata": "06", "山形県": "06",
    "Fukushima": "07", "福島県": "07",
    "Ibaraki": "08", "茨城県": "08",
    "Tochigi": "09", "栃木県": "09",
    "Gunma": "10", "群馬県": "10",
    "Saitama": "11", "埼玉県": "11",
    "Chiba": "12", "千葉県": "12",
    "Tokyo": "13", "東京都": "13",
    "Kanagawa": "14", "神奈川県": "14",
    "Niigata": "15", "新潟県": "15",
    "Toyama": "16", "富山県": "16",
    "Ishikawa": "17", "石川県": "17",
    "Fukui": "18", "福井県": "18",
    "Yamanashi": "19", "山梨県": "19",
    "Nagano": "20", "長野県": "20",
    "Gifu": "21", "岐阜県": "21",
    "Shizuoka": "22", "静岡県": "22",
    "Aichi": "23", "愛知県": "23",
    "Mie": "24", "三重県": "24",
    "Shiga": "25", "滋賀県": "25",
    "Kyoto": "26", "京都府": "26",
    "Osaka": "27", "大阪府": "27",
    "Hyogo": "28", "兵庫県": "28",
    "Nara": "29", "奈良県": "29",
    "Wakayama": "30", "和歌山県": "30",
    "Tottori": "31", "鳥取県": "31",
    "Shimane": "32", "島根県": "32",
    "Okayama": "33", "岡山県": "33",
    "Hiroshima": "34", "広島県": "34",
    "Yamaguchi": "35", "山口県": "35",
    "Tokushima": "36", "徳島県": "36",
    "Kagawa": "37", "香川県": "37",
    "Ehime": "38", "愛媛県": "38",
    "Kochi": "39", "高知県": "39",
    "Fukuoka": "40", "福岡県": "40",
    "Saga": "41", "佐賀県": "41",
    "Nagasaki": "42", "長崎県": "42",
    "Kumamoto": "43", "熊本県": "43",
    "Oita": "44", "大分県": "44",
    "Miyazaki": "45", "宮崎県": "45",
    "Kagoshima": "46", "鹿児島県": "46",
    "Okinawa": "47", "沖縄県": "47",
}


class MLITApiClient:
    """Client for MLIT Real Estate Information Library API."""

    def __init__(self, api_key: str):
        self.api_key = api_key
        self.session = requests.Session()
        self.session.headers.update({"Ocp-Apim-Subscription-Key": api_key})

    def get_transactions(
        self,
        year: int,
        area: str,
        quarter: Optional[int] = None,
        city: Optional[str] = None,
        station: Optional[str] = None,
        price_classification: str = "01",
        language: str = "en"
    ) -> List[Dict[str, Any]]:
        """
        Fetch real estate transactions from MLIT API.

        Args:
            year: Transaction year (e.g., 2023)
            area: Prefecture code (e.g., "13" for Tokyo)
            quarter: Quarter 1-4 (optional, fetches all if not specified)
            city: Municipality code (e.g., "13103" for Minato-ku)
            station: Station code
            price_classification: "01" for transaction prices, "02" for contract prices
            language: "en" or "ja"

        Returns:
            List of transaction records
        """
        params = {
            "year": year,
            "area": area,
            "priceClassification": price_classification,
            "language": language,
        }

        if quarter:
            params["quarter"] = quarter
        if city:
            params["city"] = city
        if station:
            params["station"] = station

        try:
            resp = self.session.get(
                f"{MLIT_API_BASE}/XIT001",
                params=params,
                timeout=30
            )
            if resp.status_code in (400, 404):
                # Data not available for this period (400 = invalid period, 404 = not yet published)
                return None
            resp.raise_for_status()
            data = resp.json()
            return data.get("data", [])
        except requests.RequestException as e:
            raise Exception(f"API request failed: {e}")

DUCKDB_PATH = os.environ.get("DUCKDB_PATH", "/app/data/mlit.duckdb")
_MEMORY_LIMIT_RE = re.compile(r"^\d+(?:B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)$")


def _validated_ingest_memory_limit() -> str:
    raw = os.environ.get("DUCKDB_INGEST_MEMORY_LIMIT", "1GB").strip()
    if not _MEMORY_LIMIT_RE.match(raw):
        raise ValueError(f"Invalid DUCKDB_INGEST_MEMORY_LIMIT: {raw!r}")
    return raw


DUCKDB_INGEST_MEMORY_LIMIT = _validated_ingest_memory_limit()
DUCKDB_INGEST_THREADS = max(1, int(os.environ.get("DUCKDB_INGEST_THREADS", "2")))

API_KEY = os.environ.get("MLIT_API_KEY", "YOUR_API_KEY_HERE")

REQUESTS_PER_SECOND = 2
MIN_REQUEST_INTERVAL = 1.0 / REQUESTS_PER_SECOND

# Count of fetch failures (network/API errors). "Not yet available" is not an error.
FETCH_ERRORS = 0
FX_FETCH_ERRORS = 0

# Replace-quarter guard: skip the delete when the fetch looks suspiciously small.
REPLACE_GUARD_MIN_EXISTING = 20
REPLACE_GUARD_MIN_RATIO = 0.5
# Retry a transient MLIT error rather than discarding a multi-hour build.
REPLACE_FETCH_ATTEMPTS = 5
REPLACE_FETCH_RETRY_SLEEP = 10

# metadata key holding the (year, quarter) pairs this run replaced wholesale, so
# validate_build (a separate process over the build file) can exempt exactly those
# quarters instead of guessing from row-count deltas.
METADATA_REPLACED_QUARTERS_KEY = "replaced_quarters"

PROPERTY_TYPE_MAP = {
    "Pre-owned Condominiums": 1,
    "Pre-owned Condominiums, etc.": 1,
    "Residential Land": 2,
    "Residential Land(Land Only)": 2,
    "Residential Land and Building": 3,
    "Residential Land(Land and Building)": 3,
    "Agricultural Land": 4,
    "Forest Land": 5,
    "Pre-owned House": 6,
    "Office": 7,
    "Shop": 8,
    "Warehouse": 9,
    "Factory": 10,
}


def clean_text(value: Any) -> Optional[str]:
    """Normalize text values: convert full-width spaces, strip, and map empty to None."""
    if value is None:
        return None
    cleaned = str(value).replace("\u3000", " ").strip()
    return cleaned if cleaned else None


def parse_building_year(year_str: str) -> Optional[int]:
    if not year_str:
        return None
    year_s = str(year_str).strip()
    if not year_s or "戦前" in year_s or "pre-war" in year_s.lower():
        return None
    try:
        year = int(year_s)
        if 1900 <= year <= 2100:
            return year
    except (ValueError, TypeError):
        pass

    era_bases = [
        (("令和", "Reiwa"), 2018),
        (("平成", "Heisei"), 1988),
        (("昭和", "Showa"), 1925),
    ]
    for tokens, base in era_bases:
        if any(tok in year_s for tok in tokens):
            if "元年" in year_s:
                return base + 1
            digits = "".join(filter(str.isdigit, year_s))
            if digits:
                return base + int(digits)
            return None
    return None


def parse_quarter_from_period(period: str) -> Optional[int]:
    """Parse quarter number from Period field like '1st quarter 2024'."""
    if not period:
        return None
    period_lower = period.lower()
    if '1st' in period_lower or 'first' in period_lower:
        return 1
    elif '2nd' in period_lower or 'second' in period_lower:
        return 2
    elif '3rd' in period_lower or 'third' in period_lower:
        return 3
    elif '4th' in period_lower or 'fourth' in period_lower:
        return 4
    return None


def parse_numeric(value: Any) -> Optional[float]:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        cleaned = str(value).replace(",", "").strip()
        if cleaned:
            return float(cleaned)
    except (ValueError, TypeError):
        pass
    return None


def generate_record_hash(record: Dict[str, Any]) -> str:
    key_fields = [
        record.get("MunicipalityCode"),
        record.get("DistrictName"),
        record.get("TradePrice"),
        record.get("Area"),
        record.get("Period"),
        record.get("BuildingYear"),
        record.get("Type"),
    ]
    key_string = "|".join(str(f) for f in key_fields)
    return hashlib.sha256(key_string.encode()).hexdigest()[:32]


def categorize_price(price: Optional[int]) -> Optional[str]:
    """Bucket a total price (JPY) into the band labels used by mv_* summaries."""
    if price is None:
        return None
    if price < 10_000_000:
        return "<10M"
    if price < 20_000_000:
        return "10-20M"
    if price < 30_000_000:
        return "20-30M"
    if price < 50_000_000:
        return "30-50M"
    if price < 80_000_000:
        return "50-80M"
    if price < 100_000_000:
        return "80-100M"
    if price < 200_000_000:
        return "100-200M"
    return "200M+"


def categorize_area(area: Optional[float]) -> Optional[str]:
    """Bucket a floor area (m²) into the size bands used by mv_* summaries."""
    if area is None:
        return None
    if area < 30:
        return "<30m2"
    if area < 50:
        return "30-50m2"
    if area < 70:
        return "50-70m2"
    if area < 100:
        return "70-100m2"
    if area < 150:
        return "100-150m2"
    return "150m2+"


def categorize_age(age: Optional[int]) -> Optional[str]:
    """Bucket a building age (years) into the age bands used by mv_* summaries."""
    if age is None:
        return None
    if age < 5:
        return "<5yr"
    if age < 10:
        return "5-10yr"
    if age < 20:
        return "10-20yr"
    if age < 30:
        return "20-30yr"
    return "30yr+"


def transform_record(
    record: Dict[str, Any],
    prefecture_code: str,
    year: int,
    quarter: Optional[int] = None
) -> Dict[str, Any]:
    source_hash = generate_record_hash(record)

    muni_code = str(record.get("MunicipalityCode") or "").strip()
    municipality_code = muni_code if len(muni_code) == 5 else None

    property_type_raw = clean_text(record.get("Type")) or ""
    property_type_id = PROPERTY_TYPE_MAP.get(property_type_raw)

    trade_price = parse_numeric(record.get("TradePrice"))
    unit_price = parse_numeric(record.get("UnitPrice"))
    area_m2 = parse_numeric(record.get("Area"))
    total_floor_area = parse_numeric(record.get("TotalFloorArea"))
    frontage = parse_numeric(record.get("Frontage"))
    road_width = parse_numeric(record.get("Breadth"))
    coverage_ratio = parse_numeric(record.get("CoverageRatio"))
    floor_area_ratio = parse_numeric(record.get("FloorAreaRatio"))
    building_year = parse_building_year(record.get("BuildingYear"))

    trade_price_int = int(trade_price) if trade_price else None
    unit_price_int = int(unit_price) if unit_price else None
    if (
        unit_price_int is None
        and trade_price_int is not None
        and area_m2 is not None
        and area_m2 > 0
    ):
        unit_price_int = int(round(trade_price_int / area_m2))

    building_age = (year - building_year) if building_year is not None else None
    eff_quarter = quarter if quarter else parse_quarter_from_period(record.get("Period", ""))

    return {
        "source_hash": source_hash,
        "price_classification": record.get("PriceCategory", "01")[:2] if record.get("PriceCategory") else "01",
        "prefecture_code": str(prefecture_code).strip(),
        "municipality_code": municipality_code,
        "municipality_name": clean_text(record.get("Municipality")) or "",
        "district_name": clean_text(record.get("DistrictName")),
        "property_type_id": property_type_id,
        "property_type_raw": property_type_raw or None,
        "trade_price": trade_price_int,
        "unit_price": unit_price_int,
        "area_m2": area_m2,
        "total_floor_area_m2": total_floor_area,
        "floor_plan": clean_text(record.get("FloorPlan")),
        "building_year": building_year,
        "building_age": building_age,
        "structure": clean_text(record.get("Structure")),
        "land_shape": clean_text(record.get("LandShape")),
        "frontage_m": frontage,
        "road_direction": clean_text(record.get("Direction")),
        "road_type": clean_text(record.get("Classification")),
        "road_width_m": road_width,
        "city_planning": clean_text(record.get("CityPlanning")),
        "coverage_ratio": int(coverage_ratio) if coverage_ratio else None,
        "floor_area_ratio": int(floor_area_ratio) if floor_area_ratio else None,
        "transaction_year": year,
        "transaction_quarter": eff_quarter,
        "transaction_period": clean_text(record.get("Period")),
        "renovation": clean_text(record.get("Renovation")),
        "remarks": clean_text(record.get("Remarks")),
        "price_category": categorize_price(trade_price_int),
        "size_category": categorize_area(area_m2),
        "age_category": categorize_age(building_age),
    }


def get_db_connection(db_path: Optional[str] = None):
    """Open read-write DuckDB connection with bounded memory/threads and ensure schema."""
    target = Path(db_path or DUCKDB_PATH)
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(target))
    try:
        conn.execute(f"SET memory_limit = '{DUCKDB_INGEST_MEMORY_LIMIT}'")
        conn.execute(f"SET threads = {DUCKDB_INGEST_THREADS}")
        create_base_tables(conn)
    except Exception:
        conn.close()
        raise
    return conn


def ensure_prefecture_exists(conn, code: str, name_en: str):
    code_clean = str(code).strip()
    conn.execute(
        """
        INSERT INTO prefectures (code, name_ja, name_en)
        VALUES (?, ?, ?)
        ON CONFLICT (code) DO NOTHING
        """,
        [code_clean, name_en, name_en],
    )


def ensure_municipalities_batch(conn, municipalities: Dict[str, str], prefecture_code: str):
    if not municipalities:
        return
    pref_clean = str(prefecture_code).strip()
    seen_codes = set()
    rows = []
    for raw_code, name in municipalities.items():
        code = str(raw_code or "").strip()
        if len(code) != 5 or code in seen_codes:
            continue
        seen_codes.add(code)
        rows.append((code, pref_clean, name, name))
    if not rows:
        return
    conn.executemany(
        """
        INSERT OR IGNORE INTO municipalities (code, prefecture_code, name_ja, name_en)
        VALUES (?, ?, ?, ?)
        """,
        rows,
    )


_TX_STAGE_COLUMNS = [
    ("source_hash", "VARCHAR"),
    ("price_classification", "VARCHAR"),
    ("prefecture_code", "VARCHAR"),
    ("municipality_code", "VARCHAR"),
    ("district_name", "VARCHAR"),
    ("property_type_id", "INTEGER"),
    ("property_type_raw", "VARCHAR"),
    ("trade_price", "BIGINT"),
    ("unit_price", "INTEGER"),
    ("area_m2", "DECIMAL(10, 2)"),
    ("total_floor_area_m2", "DECIMAL(10, 2)"),
    ("floor_plan", "VARCHAR"),
    ("building_year", "SMALLINT"),
    ("building_age", "SMALLINT"),
    ("structure", "VARCHAR"),
    ("land_shape", "VARCHAR"),
    ("frontage_m", "DECIMAL(6, 2)"),
    ("road_direction", "VARCHAR"),
    ("road_type", "VARCHAR"),
    ("road_width_m", "DECIMAL(5, 2)"),
    ("city_planning", "VARCHAR"),
    ("coverage_ratio", "SMALLINT"),
    ("floor_area_ratio", "SMALLINT"),
    ("transaction_year", "SMALLINT"),
    ("transaction_quarter", "SMALLINT"),
    ("transaction_period", "VARCHAR"),
    ("renovation", "VARCHAR"),
    ("remarks", "VARCHAR"),
    ("price_category", "VARCHAR"),
    ("size_category", "VARCHAR"),
    ("age_category", "VARCHAR"),
]


def insert_transactions(conn, records: List[Dict[str, Any]], prefecture_code: str) -> int:
    if not records:
        return 0

    # The record hash covers only municipality/district/price/area/period/year/type,
    # so genuinely distinct sales can share it (e.g. identical land plots). Keep the
    # first occurrence on the plain hash and suffix later ones with "#k" so every
    # occurrence stays insertable and the NOT EXISTS check below still works.
    seen_municipalities: Dict[str, str] = {}
    hash_occurrences: Dict[str, int] = {}
    prepared_records: List[Dict[str, Any]] = []
    for record in records:
        muni_code = record.get("municipality_code")
        if muni_code and len(muni_code) == 5 and muni_code not in seen_municipalities:
            seen_municipalities[muni_code] = record.get("municipality_name", "")
        sh = record.get("source_hash")
        if sh:
            k = hash_occurrences.get(sh, 0)
            hash_occurrences[sh] = k + 1
            if k:
                record = dict(record, source_hash=f"{sh}#{k}")
        prepared_records.append(record)

    ensure_municipalities_batch(conn, seen_municipalities, prefecture_code)

    columns = [col for col, _ in _TX_STAGE_COLUMNS]
    col_defs = ", ".join(f"{col} {dtype}" for col, dtype in _TX_STAGE_COLUMNS)
    col_list = ", ".join(columns)
    stage_select_cols = ", ".join(f"s.{col}" for col in columns)
    placeholders = ", ".join(["?"] * len(columns))
    values = [tuple(record.get(col) for col in columns) for record in prepared_records]

    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute(f"CREATE OR REPLACE TEMP TABLE _ingest_stage ({col_defs})")
        conn.executemany(
            f"INSERT INTO _ingest_stage ({col_list}) VALUES ({placeholders})",
            values,
        )
        conn.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ingest_new AS
            SELECT {stage_select_cols}
            FROM _ingest_stage s
            WHERE NOT EXISTS (
                SELECT 1 FROM transactions t WHERE t.source_hash = s.source_hash
            )
            """
        )
        inserted = conn.execute("SELECT COUNT(*) FROM _ingest_new").fetchone()[0]
        if inserted > 0:
            base_id = conn.execute("SELECT COALESCE(MAX(id), 0) FROM transactions").fetchone()[0]
            conn.execute(
                f"""
                INSERT INTO transactions (
                    id, {col_list}, created_at, updated_at
                )
                SELECT
                    ? + ROW_NUMBER() OVER (),
                    {col_list},
                    NOW(),
                    NOW()
                FROM _ingest_new
                """,
                [base_id],
            )
        conn.execute("DROP TABLE IF EXISTS _ingest_new")
        conn.execute("DROP TABLE IF EXISTS _ingest_stage")
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        raise
    return int(inserted)


def _fetch_transactions_with_retry(
    client: MLITApiClient,
    prefecture_code: str,
    year: int,
    quarter: Optional[int] = None,
) -> tuple[Optional[List[Dict[str, Any]]], Optional[Exception]]:
    """Fetch MLIT transactions with bounded retries for transient network/API errors."""
    transactions: Optional[List[Dict[str, Any]]] = None
    last_error: Optional[Exception] = None
    for attempt in range(REPLACE_FETCH_ATTEMPTS):
        if attempt:
            time.sleep(REPLACE_FETCH_RETRY_SLEEP)
        try:
            transactions = client.get_transactions(
                year=year,
                area=prefecture_code,
                quarter=quarter,
                language="en",
            )
            return transactions, None
        except Exception as e:  # noqa: BLE001 - retried, then returned to caller
            last_error = e
    return None, last_error


def ingest_prefecture_year(
    client: MLITApiClient,
    conn,
    prefecture_code: str,
    year: int,
    quarters: Optional[List[int]] = None
) -> int:
    global FETCH_ERRORS
    total_inserted = 0

    pref_name = next(
        (k for k, v in PREFECTURE_CODES.items() if v == prefecture_code and k.isascii()),
        f"Prefecture {prefecture_code}"
    )
    ensure_prefecture_exists(conn, prefecture_code, pref_name)

    # If no specific quarters requested, fetch all at once (4x faster)
    if quarters is None:
        print(f"    All quarters...", end=" ", flush=True)

        transactions, last_error = _fetch_transactions_with_retry(
            client, prefecture_code, year, None
        )
        if last_error is not None:
            FETCH_ERRORS += 1
            print(f"Error after {REPLACE_FETCH_ATTEMPTS} attempts: {last_error}")
        elif transactions is None:
            print("not yet available")
        elif transactions:
            records = [
                transform_record(t, prefecture_code, year, None)
                for t in transactions
            ]
            inserted = insert_transactions(conn, records, prefecture_code)
            total_inserted += inserted
            print(f"{len(transactions)} fetched, {inserted} new")
        else:
            print("0 records")

        time.sleep(MIN_REQUEST_INTERVAL)
    else:
        # Fetch specific quarters one by one
        for quarter in quarters:
            print(f"    Q{quarter}...", end=" ", flush=True)

            transactions, last_error = _fetch_transactions_with_retry(
                client, prefecture_code, year, quarter
            )
            if last_error is not None:
                FETCH_ERRORS += 1
                print(f"Error after {REPLACE_FETCH_ATTEMPTS} attempts: {last_error}")
            elif transactions is None:
                print("not yet available")
            elif transactions:
                records = [
                    transform_record(t, prefecture_code, year, quarter)
                    for t in transactions
                ]
                inserted = insert_transactions(conn, records, prefecture_code)
                total_inserted += inserted
                print(f"{len(transactions)} fetched, {inserted} new")
            else:
                print("0 records")

            time.sleep(MIN_REQUEST_INTERVAL)

    return total_inserted


def ingest_full_history(
    client: MLITApiClient,
    conn,
    start_year: int = 2005,
    end_year: Optional[int] = None,
    prefectures: Optional[List[str]] = None
):
    final_year = end_year if end_year is not None else datetime.now().year
    years = range(start_year, final_year + 1)

    if prefectures is None:
        prefectures = sorted(set(PREFECTURE_CODES.values()))

    total = 0

    for prefecture_code in prefectures:
        pref_name = next(
            (k for k, v in PREFECTURE_CODES.items() if v == prefecture_code and k.isascii()),
            prefecture_code
        )
        print(f"\n{'='*60}")
        print(f"Prefecture: {pref_name} ({prefecture_code})")
        print('='*60)

        for year in years:
            print(f"\n  Year {year}:")
            inserted = ingest_prefecture_year(client, conn, prefecture_code, year)
            total += inserted

    print(f"\n{'='*60}")
    print(f"COMPLETE: {total:,} total records inserted")
    print('='*60)
    return total


def find_latest_available_quarter(client: MLITApiClient) -> tuple:
    """Find the latest quarter with available data by probing Tokyo."""
    now = datetime.now()
    year = now.year
    quarter = ((now.month - 1) // 3)
    if quarter == 0:
        quarter = 4
        year -= 1

    # Try up to 4 quarters back to find available data
    for _ in range(4):
        print(f"  Checking {year} Q{quarter}...", end=" ", flush=True)
        result = client.get_transactions(year=year, area="13", quarter=quarter, language="en")
        if result is not None:
            print("available")
            return (year, quarter)
        print("not available")
        quarter -= 1
        if quarter == 0:
            quarter = 4
            year -= 1
        time.sleep(0.5)

    return (None, None)


def replace_prefecture_quarter(
    client: MLITApiClient,
    conn,
    prefecture_code: str,
    year: int,
    quarter: int,
) -> int:
    """Fetch one (prefecture, year, quarter) slice and replace its rows wholesale.

    Delete-then-insert so revised MLIT records (changed hash or stale fields) are
    replaced rather than duplicated. Any failure here discards the whole build file,
    so delete/insert are not wrapped in a single transaction.
    """
    global FETCH_ERRORS

    transactions, last_error = _fetch_transactions_with_retry(
        client, prefecture_code, year, quarter
    )

    if last_error is not None:
        FETCH_ERRORS += 1
        print(f"Error after {REPLACE_FETCH_ATTEMPTS} attempts: {last_error}")
        return 0

    if not transactions:
        print("not yet available" if transactions is None else "0 records")
        return 0

    records = [
        transform_record(t, prefecture_code, year, quarter) for t in transactions
    ]

    existing = conn.execute(
        """
        SELECT COUNT(*) FROM transactions
        WHERE prefecture_code = ? AND transaction_year = ? AND transaction_quarter = ?
        """,
        [str(prefecture_code).strip(), year, quarter],
    ).fetchone()[0]

    fetched = len(records)
    if existing >= REPLACE_GUARD_MIN_EXISTING and fetched < existing * REPLACE_GUARD_MIN_RATIO:
        FETCH_ERRORS += 1
        print(
            f"WARNING: fetched {fetched} but {existing} rows exist for "
            f"{prefecture_code} {year} Q{quarter}; skipping delete"
        )
        return insert_transactions(conn, records, prefecture_code)

    conn.execute(
        """
        DELETE FROM transactions
        WHERE prefecture_code = ? AND transaction_year = ? AND transaction_quarter = ?
        """,
        [str(prefecture_code).strip(), year, quarter],
    )
    inserted = insert_transactions(conn, records, prefecture_code)
    print(f"{fetched} fetched, {existing} replaced, {inserted} inserted")
    return inserted


def ingest_incremental(client: MLITApiClient, conn, lookback: int = 2):
    print("Finding latest available quarter...")
    year, quarter = find_latest_available_quarter(client)

    if year is None:
        print("WARNING: No recent data available. Refreshing summaries only.")
        refresh_fx_rates(conn)
        return 0, []

    lookback = max(1, int(lookback))
    targets = []
    cur_year, cur_quarter = year, quarter
    for _ in range(lookback):
        targets.append((cur_year, cur_quarter))
        cur_quarter -= 1
        if cur_quarter == 0:
            cur_quarter = 4
            cur_year -= 1

    print(
        "\nIncremental update (replace-quarter): "
        + ", ".join(f"{y} Q{q}" for y, q in targets)
    )

    prefectures = sorted(set(PREFECTURE_CODES.values()))
    total = 0

    for target_year, target_quarter in targets:
        print(f"\n== {target_year} Q{target_quarter} ==")
        for prefecture_code in prefectures:
            pref_name = next(
                (k for k, v in PREFECTURE_CODES.items() if v == prefecture_code and k.isascii()),
                prefecture_code
            )
            print(f"{pref_name}:", end=" ")
            total += replace_prefecture_quarter(
                client, conn, prefecture_code, target_year, target_quarter
            )

    print(f"\n\nTotal inserted: {total:,}")

    # Also refresh FX rates
    print("\nRefreshing FX rates...")
    refresh_fx_rates(conn)
    return total, targets


def reorder_transactions(conn, logger: Optional["logging.Logger"] = None) -> None:
    """Rewrite ``transactions`` in analytic order so zonemaps can prune filters.

    Rows arrive prefecture-by-year with replace-quarter appends and delete/insert
    leaves dead row-group space, so the table is rebuilt sorted by
    (prefecture, municipality, year, quarter, id). Needs ~2x the DB size in free
    disk; the wrapper preflight already requires 3x. Never call it on the live DB.
    """
    log = logger or logging.getLogger(__name__)
    t0 = time.monotonic()
    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute("DROP TABLE IF EXISTS transactions_new")
        conn.execute(
            """
            CREATE TABLE transactions_new AS
            SELECT * FROM transactions
            ORDER BY prefecture_code, municipality_code, transaction_year,
                     transaction_quarter, id
            """
        )
        conn.execute("DROP TABLE transactions")
        conn.execute("ALTER TABLE transactions_new RENAME TO transactions")
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except Exception:  # noqa: BLE001 - best-effort rollback of a broken connection
            pass
        raise
    conn.execute("CHECKPOINT")
    log.info("Rewrote transactions in analytic order in %.2fs", time.monotonic() - t0)


def refresh_views_and_metadata(
    conn,
    inserted_count: Optional[int] = None,
    replaced_quarters: Optional[List[tuple]] = None,
):
    """Rewrite transactions in filter-friendly order, rebuild all 10 mv_* summary
    tables, record pipeline metadata, and checkpoint.

    ``replaced_quarters`` is the explicit set of (year, quarter) slices this run
    replaced wholesale (incremental path only). It is persisted so
    ``validate_build`` exempts exactly those quarters from the 2% per-year check.
    Every other mode (full/recent-years/year/refresh-*) clears the key: no
    wholesale replacement happened, so no year may be exempt.
    """
    logger = configure_utc_logging()
    reorder_transactions(conn, logger)
    logger.info("Rebuilding mv_* summary tables and recording pipeline metadata")
    refresh_summary_tables(conn, logger)
    now_iso = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO metadata (key, value, updated_at)
        VALUES ('last_ingest_at', ?, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        [now_iso],
    )
    if inserted_count is not None:
        conn.execute(
            """
            INSERT INTO metadata (key, value, updated_at)
            VALUES ('last_ingest_inserted', ?, NOW())
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
            """,
            [str(inserted_count)],
        )
    if replaced_quarters:
        conn.execute(
            """
            INSERT INTO metadata (key, value, updated_at)
            VALUES (?, ?, NOW())
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
            """,
            [
                METADATA_REPLACED_QUARTERS_KEY,
                json.dumps([[int(y), int(q)] for y, q in replaced_quarters]),
            ],
        )
    else:
        conn.execute(
            "DELETE FROM metadata WHERE key = ?", [METADATA_REPLACED_QUARTERS_KEY]
        )
    conn.execute("CHECKPOINT")
    logger.info("Summary tables and metadata refreshed.")


# =============================================================================
# FX RATE REFRESH
# =============================================================================

FX_API_BASE = "https://api.frankfurter.dev/v1"
FX_CURRENCIES = ["USD", "EUR", "GBP"]


def fetch_fx_rates_batch(rate_date: date, currencies: List[str], max_retries: int = 3) -> Dict[str, float]:
    """Fetch FX rates for multiple currencies in a single Frankfurter API request."""
    to_param = ",".join(currencies)
    for attempt in range(max_retries):
        try:
            resp = requests.get(
                f"{FX_API_BASE}/{rate_date.isoformat()}",
                params={"from": "JPY", "to": to_param},
                timeout=10
            )

            if resp.status_code == 200:
                data = resp.json()
                rates = data.get("rates", {})
                return {c: float(rates[c]) for c in currencies if c in rates}
            elif resp.status_code == 404:
                from datetime import timedelta
                alt_date = rate_date - timedelta(days=1)
                return fetch_fx_rates_batch(alt_date, currencies, max_retries=1)

        except requests.RequestException as e:
            if attempt < max_retries - 1:
                time.sleep(1)
                continue
            print(f"  Warning: Failed to fetch {to_param} for {rate_date}: {e}")

    return {}


def refresh_fx_rates(conn, start_year: int = 2005):
    """Refresh FX rates in the database - fetch missing rates and the current quarter."""
    global FX_FETCH_ERRORS
    today = date.today()
    current_year = today.year
    current_quarter = (today.month - 1) // 3 + 1

    # Generate all year/quarter combinations
    quarters_to_check = []
    for year in range(start_year, current_year + 1):
        for quarter in range(1, 5):
            if year > current_year or (year == current_year and quarter > current_quarter):
                continue
            quarters_to_check.append((year, quarter))

    rows = conn.execute("SELECT currency, year, quarter FROM fx_rates").fetchall()
    existing = {(row[0], int(row[1]), int(row[2])) for row in rows}

    rates_to_insert = []

    for year, quarter in quarters_to_check:
        is_current_quarter = (year, quarter) == (current_year, current_quarter)
        if is_current_quarter:
            # The mid-quarter probe date is often in the future and a stored current
            # quarter rate would otherwise never be refreshed, so always re-fetch it.
            currencies = list(FX_CURRENCIES)
            month = (quarter - 1) * 3 + 2
            rate_date = min(date(year, month, 15), today)
        else:
            currencies = [c for c in FX_CURRENCIES if (c, year, quarter) not in existing]
            if not currencies:
                continue
            month = (quarter - 1) * 3 + 2
            rate_date = date(year, month, 15)

        fetched = fetch_fx_rates_batch(rate_date, currencies)

        for currency in currencies:
            if currency not in fetched:
                FX_FETCH_ERRORS += 1
                print(f"  Warning: No {year} Q{quarter} {currency} rate for {rate_date}")
        for currency, rate in fetched.items():
            rates_to_insert.append((currency, year, quarter, rate, rate_date))
            print(f"  Fetched {year} Q{quarter} {currency}: {rate:.8f}")

        time.sleep(0.2)  # Rate limiting

    # Insert new rates
    if rates_to_insert:
        conn.executemany(
            """
            INSERT INTO fx_rates (currency, year, quarter, rate, rate_date, updated_at)
            VALUES (?, ?, ?, ?, ?, NOW())
            ON CONFLICT (currency, year, quarter)
            DO UPDATE SET rate = EXCLUDED.rate, rate_date = EXCLUDED.rate_date, updated_at = NOW()
            """,
            rates_to_insert,
        )
        print(f"  Inserted {len(rates_to_insert)} new FX rates")
    else:
        print("  All FX rates up to date")


def _read_only_conn(path: str):
    conn = duckdb.connect(str(path), read_only=True)
    conn.execute(f"SET memory_limit = '{DUCKDB_INGEST_MEMORY_LIMIT}'")
    conn.execute(f"SET threads = {DUCKDB_INGEST_THREADS}")
    return conn


def _scalar(conn, sql: str, params: Optional[list] = None):
    row = conn.execute(sql, params) if params else conn.execute(sql)
    return row.fetchone()[0]


def validate_build(build_path: str, baseline_path: str) -> int:
    """Compare a freshly built DuckDB file against its backup baseline.

    Returns 0 on success or 4 on failure (printing ``VALIDATE FAIL: reason``).
    """
    build_file = Path(build_path)
    baseline_file = Path(baseline_path)
    for path in (build_file, baseline_file):
        if not path.exists():
            print(f"VALIDATE FAIL: missing file {path}")
            return 4

    build = _read_only_conn(str(build_file))
    baseline = _read_only_conn(str(baseline_file))
    try:
        try:
            build_rows = int(_scalar(build, "SELECT COUNT(*) FROM transactions"))
            base_rows = int(_scalar(baseline, "SELECT COUNT(*) FROM transactions"))
        except Exception as e:  # noqa: BLE001 - any read failure is a validation failure
            print(f"VALIDATE FAIL: cannot count transactions: {e}")
            return 4

        if build_rows <= 0:
            print(f"VALIDATE FAIL: build has no transactions (baseline {base_rows})")
            return 4
        if base_rows > 0 and build_rows < base_rows * 0.98:
            print(
                f"VALIDATE FAIL: build has {build_rows} transactions, "
                f"below 98% of baseline {base_rows}"
            )
            return 4

        # Duplicate check: one row per occurrence hash.
        try:
            distinct_hashes = int(
                _scalar(build, "SELECT COUNT(DISTINCT source_hash) FROM transactions")
            )
        except Exception as e:  # noqa: BLE001
            print(f"VALIDATE FAIL: cannot count distinct source_hash: {e}")
            return 4
        if distinct_hashes != build_rows:
            print(
                f"VALIDATE FAIL: build has {build_rows} rows but only "
                f"{distinct_hashes} distinct source_hash values"
            )
            return 4

        # Per-year regression check. Only the quarters this run explicitly
        # replaced wholesale (persisted as metadata.replaced_quarters by the
        # incremental path) may change; every other year must stay within 2% of
        # the baseline. A full/recent-years/year run persists no replaced-quarter
        # list, so no year is exempt. The REPLACE_GUARD_MIN_RATIO screen below
        # still rejects a replaced slice that collapsed.
        try:
            build_quarters = {
                (int(row[0]), None if row[1] is None else int(row[1])): int(row[2])
                for row in build.execute(
                    "SELECT transaction_year, transaction_quarter, COUNT(*) "
                    "FROM transactions GROUP BY 1, 2"
                ).fetchall()
            }
            base_quarters = {
                (int(row[0]), None if row[1] is None else int(row[1])): int(row[2])
                for row in baseline.execute(
                    "SELECT transaction_year, transaction_quarter, COUNT(*) "
                    "FROM transactions GROUP BY 1, 2"
                ).fetchall()
            }
        except Exception as e:  # noqa: BLE001
            print(f"VALIDATE FAIL: cannot count transactions per quarter: {e}")
            return 4

        def _replaced_quarters(conn) -> set:
            """(year, quarter) pairs the ingest run replaced wholesale."""
            try:
                rows = conn.execute(
                    "SELECT value FROM metadata WHERE key = ?",
                    [METADATA_REPLACED_QUARTERS_KEY],
                ).fetchall()
            except Exception:  # noqa: BLE001 - missing metadata table means no list
                return set()
            if not rows or not rows[0][0]:
                return set()
            try:
                parsed = json.loads(rows[0][0])
            except (TypeError, ValueError):
                print(
                    f"VALIDATE FAIL: metadata.{METADATA_REPLACED_QUARTERS_KEY} is not valid JSON"
                )
                raise
            replaced = set()
            for item in parsed:
                if not isinstance(item, (list, tuple)) or len(item) != 2:
                    print(
                        f"VALIDATE FAIL: metadata.{METADATA_REPLACED_QUARTERS_KEY} "
                        f"has a malformed entry: {item!r}"
                    )
                    raise ValueError("malformed replaced_quarters entry")
                try:
                    replaced.add((int(item[0]), int(item[1])))
                except (TypeError, ValueError):
                    print(
                        f"VALIDATE FAIL: metadata.{METADATA_REPLACED_QUARTERS_KEY} "
                        f"has a malformed entry: {item!r}"
                    )
                    raise ValueError("malformed replaced_quarters entry")
            return replaced

        try:
            replaced_quarters = _replaced_quarters(build)
        except (TypeError, ValueError):
            return 4

        exempt_quarters = set(replaced_quarters)
        for key, base_count in base_quarters.items():
            build_count = build_quarters.get(key, 0)
            if build_count < base_count * REPLACE_GUARD_MIN_RATIO:
                # Below the replaced-quarter guard: a lost slice, not a revision.
                print(
                    f"VALIDATE FAIL: {key[0]} Q{key[1]} has {build_count} transactions, "
                    f"below {REPLACE_GUARD_MIN_RATIO:.0%} of baseline {base_count}"
                )
                return 4

        # Annual regression check over the untouched quarters only: replaced
        # quarters are already screened by the guard above, so summing every
        # other quarter keeps a partially revised year honest.
        base_years: Dict[int, int] = {}
        build_years: Dict[int, int] = {}
        for key, base_count in base_quarters.items():
            if key in exempt_quarters:
                continue
            year = key[0]
            base_years[year] = base_years.get(year, 0) + base_count
            build_years[year] = build_years.get(year, 0) + build_quarters.get(key, 0)
        for year, base_count in sorted(base_years.items()):
            if base_count <= 0:
                continue
            build_count = build_years.get(year, 0)
            if build_count < base_count * 0.98:
                print(
                    f"VALIDATE FAIL: year {year} has {build_count} transactions, "
                    f"below 98% of baseline {base_count}"
                )
                return 4

        # mv_db_summary must agree with the base table.
        try:
            total_records = int(
                _scalar(build, "SELECT total_records FROM mv_db_summary")
            )
        except Exception as e:  # noqa: BLE001
            print(f"VALIDATE FAIL: cannot read mv_db_summary.total_records: {e}")
            return 4
        if total_records != build_rows:
            print(
                f"VALIDATE FAIL: mv_db_summary.total_records {total_records} "
                f"!= transactions count {build_rows}"
            )
            return 4

        # FX coverage must never shrink.
        try:
            build_fx = int(_scalar(build, "SELECT COUNT(*) FROM fx_rates"))
            base_fx = int(_scalar(baseline, "SELECT COUNT(*) FROM fx_rates"))
        except Exception as e:  # noqa: BLE001
            print(f"VALIDATE FAIL: cannot count fx_rates: {e}")
            return 4
        if build_fx < base_fx:
            print(
                f"VALIDATE FAIL: build has {build_fx} fx_rates rows, "
                f"below baseline {base_fx}"
            )
            return 4

        try:
            mv_tables = [
                row[0]
                for row in baseline.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_name LIKE 'mv\\_%' ESCAPE '\\'"
                ).fetchall()
            ]
        except Exception as e:  # noqa: BLE001
            print(f"VALIDATE FAIL: cannot list baseline mv_* tables: {e}")
            return 4

        for table in mv_tables:
            try:
                count = int(_scalar(build, f'SELECT COUNT(*) FROM "{table}"'))
            except Exception as e:  # noqa: BLE001
                print(f"VALIDATE FAIL: mv table {table} missing/unreadable in build: {e}")
                return 4
            if count <= 0:
                print(f"VALIDATE FAIL: mv table {table} is empty in build")
                return 4

        def _last_ingest(conn) -> Optional[str]:
            try:
                rows = conn.execute(
                    "SELECT value FROM metadata WHERE key = 'last_ingest_at'"
                ).fetchall()
            except Exception:  # noqa: BLE001 - missing metadata table means no stamp
                return None
            return rows[0][0] if rows else None

        build_stamp = _last_ingest(build)
        base_stamp = _last_ingest(baseline)
        if os.environ.get("INGEST_VALIDATE_SKIP_FRESHNESS") == "1":
            # Used by the wrapper for --refresh-fx-only, which intentionally does
            # not restamp metadata.last_ingest_at.
            print("VALIDATE note: skipping last_ingest_at freshness check")
        elif build_stamp is None:
            print("VALIDATE FAIL: build metadata.last_ingest_at is missing")
            return 4
        elif base_stamp is not None and build_stamp <= base_stamp:
            print(
                f"VALIDATE FAIL: build last_ingest_at {build_stamp} is not newer "
                f"than baseline {base_stamp}"
            )
            return 4

        try:
            build_max_year = _scalar(build, "SELECT MAX(transaction_year) FROM transactions")
            base_max_year = _scalar(baseline, "SELECT MAX(transaction_year) FROM transactions")
        except Exception as e:  # noqa: BLE001
            print(f"VALIDATE FAIL: cannot read max(transaction_year): {e}")
            return 4
        if base_max_year is not None:
            if build_max_year is None or int(build_max_year) < int(base_max_year):
                print(
                    f"VALIDATE FAIL: build max year {build_max_year} is older "
                    f"than baseline {base_max_year}"
                )
                return 4

        print(f"VALIDATE ok rows={build_rows} baseline={base_rows}")
        return 0
    finally:
        try:
            build.close()
        except Exception:  # noqa: BLE001
            pass
        try:
            baseline.close()
        except Exception:  # noqa: BLE001
            pass


def main():
    parser = argparse.ArgumentParser(description="MLIT Data Ingestion Pipeline")

    parser.add_argument("--full", action="store_true", help="Full historical import (2005-present)")
    parser.add_argument(
        "--start-year",
        type=int,
        default=2005,
        help="With --full: first year to import (default 2005)",
    )
    parser.add_argument(
        "--end-year",
        type=int,
        default=None,
        help="With --full: last year to import (default current year)",
    )
    parser.add_argument("--recent-years", type=int, help="Import only the most recent N years (faster monthly cron)")
    parser.add_argument("--incremental", action="store_true", help="Replace-quarter update for the latest N quarters (default N=2)")
    parser.add_argument(
        "--lookback-quarters",
        type=int,
        default=2,
        help="With --incremental: how many quarters back to replace (default 2, min 1)",
    )
    parser.add_argument("--year", type=int, help="Specific year to import")
    parser.add_argument("--prefecture", type=str, help="Prefecture code (e.g., 13 for Tokyo)")
    parser.add_argument("--quarter", type=int, choices=[1, 2, 3, 4], help="Specific quarter (1-4)")
    parser.add_argument("--refresh-fx-only", action="store_true", help="Only refresh FX rates (no API key needed)")
    parser.add_argument("--refresh-views", action="store_true", help="Rebuild mv_* summary tables and checkpoint (no API key needed)")
    parser.add_argument("--db-path", default=DUCKDB_PATH, help="Target DuckDB file path (defaults to DUCKDB_PATH)")
    parser.add_argument("--validate", metavar="BUILD_PATH", help="Validate a built DuckDB file against --baseline, then exit")
    parser.add_argument("--baseline", metavar="BACKUP_PATH", help="Baseline DuckDB backup for --validate")

    args = parser.parse_args()
    configure_utc_logging()

    # Validation mode never opens the build for writing and needs no schema setup.
    if args.validate:
        if not args.baseline:
            parser.error("--validate requires --baseline")
        sys.exit(validate_build(args.validate, args.baseline))

    if args.lookback_quarters < 1:
        parser.error("--lookback-quarters must be >= 1")
    if args.end_year is not None and args.end_year < args.start_year:
        parser.error("--end-year must be >= --start-year")

    conn = get_db_connection(args.db_path)

    try:
        # Operations that do not need an MLIT API key
        if args.refresh_fx_only:
            print("Refreshing FX rates...")
            refresh_fx_rates(conn)
            if FX_FETCH_ERRORS:
                # Warn only: a single missing currency must not block the swap of an
                # otherwise valid refresh, but it must not be silent either.
                print(f"WARNING: {FX_FETCH_ERRORS} fetch error(s) during FX refresh")
            return

        if args.refresh_views:
            refresh_views_and_metadata(conn)
            return

        # All other operations need API key
        if API_KEY == "YOUR_API_KEY_HERE":
            print("Error: API key not set")
            print("Set the MLIT_API_KEY environment variable")
            sys.exit(1)

        client = MLITApiClient(API_KEY)

        if args.full:
            prefectures = [args.prefecture] if args.prefecture else None
            total = ingest_full_history(
                client,
                conn,
                start_year=args.start_year,
                end_year=args.end_year,
                prefectures=prefectures,
            )
            if FETCH_ERRORS:
                print(f"ERROR: {FETCH_ERRORS} fetch error(s) during ingestion; skipping MV rebuild")
                sys.exit(3)
            print("\nRefreshing FX rates...")
            refresh_fx_rates(conn)
            refresh_views_and_metadata(conn, total)

        elif args.recent_years:
            if args.recent_years < 1:
                print("Error: --recent-years must be >= 1")
                sys.exit(1)
            start_year = datetime.now().year - args.recent_years + 1
            prefectures = [args.prefecture] if args.prefecture else None
            total = ingest_full_history(client, conn, start_year=start_year, prefectures=prefectures)
            if FETCH_ERRORS:
                print(f"ERROR: {FETCH_ERRORS} fetch error(s) during ingestion; skipping MV rebuild")
                sys.exit(3)
            print("\nRefreshing FX rates...")
            refresh_fx_rates(conn)
            refresh_views_and_metadata(conn, total)

        elif args.incremental:
            total, replaced_quarters = ingest_incremental(
                client, conn, lookback=args.lookback_quarters
            )
            if FETCH_ERRORS:
                print(f"ERROR: {FETCH_ERRORS} fetch error(s) during ingestion; skipping MV rebuild")
                sys.exit(3)
            refresh_views_and_metadata(conn, total, replaced_quarters=replaced_quarters)

        elif args.year:
            prefectures = [args.prefecture] if args.prefecture else sorted(set(PREFECTURE_CODES.values()))
            quarters = [args.quarter] if args.quarter else None
            total = 0

            for pref in prefectures:
                print(f"\nImporting {args.year} for prefecture {pref}")
                total += ingest_prefecture_year(client, conn, pref, args.year, quarters)

            if FETCH_ERRORS:
                print(f"ERROR: {FETCH_ERRORS} fetch error(s) during ingestion; skipping MV rebuild")
                sys.exit(3)
            refresh_views_and_metadata(conn, total)

        else:
            parser.print_help()
            print("\nExamples:")
            print("  python ingest_data.py --incremental               # Replace the last 2 quarters (default)")
            print("  python ingest_data.py --incremental --lookback-quarters 4")
            print("  python ingest_data.py --full                      # Full import (backfill)")
            print("  python ingest_data.py --recent-years 2            # Recent 2 years")
            print("  python ingest_data.py --year 2023                 # Single year")
            print("  python ingest_data.py --year 2023 --prefecture 13 # Tokyo 2023")
            print("  python ingest_data.py --refresh-fx-only           # Refresh FX rates only")
            print("  python ingest_data.py --refresh-views             # Refresh MVs only")
            print("  python ingest_data.py --validate B.duckdb --baseline BACKUP.duckdb")

        if FX_FETCH_ERRORS:
            print(f"WARNING: {FX_FETCH_ERRORS} FX fetch error(s) during ingestion")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
