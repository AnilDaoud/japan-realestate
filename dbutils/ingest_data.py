"""
MLIT Data Ingestion Pipeline
=============================
Fetches transaction data from MLIT API and loads into PostgreSQL.

Usage:
    python ingest_data.py --year 2023 --prefecture 13
    python ingest_data.py --full --prefecture 13
    python ingest_data.py --recent-years 2
    python ingest_data.py --incremental
    python ingest_data.py --refresh-fx-only
    python ingest_data.py --refresh-views
"""

import argparse
import hashlib
import os
import sys
from datetime import datetime, date, timezone
from typing import List, Dict, Any, Optional
import time

import psycopg2
from psycopg2.extras import execute_values
import requests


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

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://localhost/mlit_realestate"
)

API_KEY = os.environ.get("MLIT_API_KEY", "YOUR_API_KEY_HERE")

REQUESTS_PER_SECOND = 2
MIN_REQUEST_INTERVAL = 1.0 / REQUESTS_PER_SECOND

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


def transform_record(
    record: Dict[str, Any],
    prefecture_code: str,
    year: int,
    quarter: Optional[int] = None
) -> Dict[str, Any]:
    source_hash = generate_record_hash(record)

    muni_code = record.get("MunicipalityCode", "")
    if muni_code and len(muni_code) == 5:
        municipality_code = muni_code
    else:
        municipality_code = None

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

    return {
        "source_hash": source_hash,
        "price_classification": record.get("PriceCategory", "01")[:2] if record.get("PriceCategory") else "01",
        "prefecture_code": prefecture_code,
        "municipality_code": municipality_code,
        "municipality_name": clean_text(record.get("Municipality")) or "",
        "district_name": clean_text(record.get("DistrictName")),
        "property_type_id": property_type_id,
        "property_type_raw": property_type_raw or None,
        "trade_price": int(trade_price) if trade_price else None,
        "unit_price": int(unit_price) if unit_price else None,
        "area_m2": area_m2,
        "total_floor_area_m2": total_floor_area,
        "floor_plan": clean_text(record.get("FloorPlan")),
        "building_year": building_year,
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
        "transaction_quarter": quarter if quarter else parse_quarter_from_period(record.get("Period", "")),
        "transaction_period": clean_text(record.get("Period")),
        "renovation": clean_text(record.get("Renovation")),
        "remarks": clean_text(record.get("Remarks")),
    }


def get_db_connection():
    return psycopg2.connect(DATABASE_URL)


def ensure_prefecture_exists(conn, code: str, name_en: str):
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO prefectures (code, name_ja, name_en)
            VALUES (%s, %s, %s)
            ON CONFLICT (code) DO NOTHING
        """, (code, name_en, name_en))
    conn.commit()


def ensure_municipalities_batch(conn, municipalities: Dict[str, str], prefecture_code: str):
    if not municipalities:
        return
    rows = [
        (code, prefecture_code, name, name)
        for code, name in municipalities.items()
        if code and len(code) == 5
    ]
    if not rows:
        return
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO municipalities (code, prefecture_code, name_ja, name_en)
            VALUES %s
            ON CONFLICT (code) DO NOTHING
            """,
            rows,
            page_size=500,
        )
    conn.commit()


def insert_transactions(conn, records: List[Dict[str, Any]], prefecture_code: str) -> int:
    if not records:
        return 0

    # Batch-ensure all municipalities exist in a single roundtrip
    seen_municipalities: Dict[str, str] = {}
    for record in records:
        muni_code = record.get("municipality_code")
        if muni_code and len(muni_code) == 5 and muni_code not in seen_municipalities:
            seen_municipalities[muni_code] = record.get("municipality_name", "")
    ensure_municipalities_batch(conn, seen_municipalities, prefecture_code)

    columns = [
        "source_hash", "price_classification", "prefecture_code",
        "municipality_code", "district_name", "property_type_id",
        "property_type_raw", "trade_price", "unit_price", "area_m2",
        "total_floor_area_m2", "floor_plan", "building_year", "structure",
        "land_shape", "frontage_m", "road_direction", "road_type",
        "road_width_m", "city_planning", "coverage_ratio", "floor_area_ratio",
        "transaction_year", "transaction_quarter", "transaction_period",
        "renovation", "remarks"
    ]

    values = [
        tuple(record.get(col) for col in columns)
        for record in records
    ]

    insert_sql = f"""
        INSERT INTO transactions ({', '.join(columns)})
        VALUES %s
        ON CONFLICT (source_hash) DO NOTHING
        RETURNING 1
    """

    with conn.cursor() as cur:
        inserted_rows = execute_values(cur, insert_sql, values, page_size=1000, fetch=True)
        inserted = len(inserted_rows)

    conn.commit()
    return inserted


def ingest_prefecture_year(
    client: MLITApiClient,
    conn,
    prefecture_code: str,
    year: int,
    quarters: Optional[List[int]] = None
) -> int:
    total_inserted = 0

    pref_name = next(
        (k for k, v in PREFECTURE_CODES.items() if v == prefecture_code and k.isascii()),
        f"Prefecture {prefecture_code}"
    )
    ensure_prefecture_exists(conn, prefecture_code, pref_name)

    # If no specific quarters requested, fetch all at once (4x faster)
    if quarters is None:
        print(f"    All quarters...", end=" ", flush=True)

        try:
            transactions = client.get_transactions(
                year=year,
                area=prefecture_code,
                quarter=None,  # Omit quarter to get all
                language="en"
            )

            if transactions is None:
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

        except Exception as e:
            print(f"Error: {e}")

        time.sleep(MIN_REQUEST_INTERVAL)
    else:
        # Fetch specific quarters one by one
        for quarter in quarters:
            print(f"    Q{quarter}...", end=" ", flush=True)

            try:
                transactions = client.get_transactions(
                    year=year,
                    area=prefecture_code,
                    quarter=quarter,
                    language="en"
                )

                if transactions is None:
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

            except Exception as e:
                print(f"Error: {e}")

            time.sleep(MIN_REQUEST_INTERVAL)

    return total_inserted


def ingest_full_history(
    client: MLITApiClient,
    conn,
    start_year: int = 2005,
    prefectures: Optional[List[str]] = None
):
    current_year = datetime.now().year
    years = range(start_year, current_year + 1)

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


def ingest_incremental(client: MLITApiClient, conn):
    print("Finding latest available quarter...")
    year, quarter = find_latest_available_quarter(client)

    if year is None:
        print("No recent data available. Try again later.")
        return

    print(f"\nIncremental update: {year} Q{quarter}")

    prefectures = sorted(set(PREFECTURE_CODES.values()))
    total = 0

    for prefecture_code in prefectures:
        pref_name = next(
            (k for k, v in PREFECTURE_CODES.items() if v == prefecture_code and k.isascii()),
            prefecture_code
        )
        print(f"\n{pref_name}:", end=" ")

        inserted = ingest_prefecture_year(
            client, conn, prefecture_code, year, quarters=[quarter]
        )
        total += inserted

    print(f"\n\nTotal inserted: {total:,}")

    # Also refresh FX rates
    print("\nRefreshing FX rates...")
    refresh_fx_rates(conn)
    return total


def refresh_views_and_metadata(conn, inserted_count: Optional[int] = None):
    """Refresh materialized views, run ANALYZE, and record pipeline metadata."""
    print("\nRefreshing materialized views and analyzing transactions...")
    old_autocommit = conn.autocommit
    try:
        if not old_autocommit:
            conn.commit()
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT refresh_materialized_views();")
            cur.execute("ANALYZE transactions;")
            now_iso = datetime.now(timezone.utc).isoformat()
            cur.execute(
                """
                INSERT INTO metadata (key, value, updated_at)
                VALUES ('last_ingest_at', %s, NOW())
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
                """,
                (now_iso,),
            )
            if inserted_count is not None:
                cur.execute(
                    """
                    INSERT INTO metadata (key, value, updated_at)
                    VALUES ('last_ingest_inserted', %s, NOW())
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
                    """,
                    (str(inserted_count),),
                )
        print("  Materialized views and statistics refreshed.")
    finally:
        conn.autocommit = old_autocommit


# =============================================================================
# FX RATE REFRESH
# =============================================================================

FX_API_BASE = "https://api.frankfurter.app"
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
    """Refresh FX rates in the database - fetch any missing rates."""
    current_year = date.today().year
    current_quarter = (date.today().month - 1) // 3 + 1

    # Generate all year/quarter combinations
    quarters_to_check = []
    for year in range(start_year, current_year + 1):
        for quarter in range(1, 5):
            if year > current_year or (year == current_year and quarter > current_quarter):
                continue
            quarters_to_check.append((year, quarter))

    cur = conn.cursor()
    cur.execute("SELECT currency, year, quarter FROM fx_rates")
    existing = {(row[0], int(row[1]), int(row[2])) for row in cur.fetchall()}

    rates_to_insert = []

    for year, quarter in quarters_to_check:
        missing_currencies = [c for c in FX_CURRENCIES if (c, year, quarter) not in existing]
        if not missing_currencies:
            continue

        month = (quarter - 1) * 3 + 2
        rate_date = date(year, month, 15)
        fetched = fetch_fx_rates_batch(rate_date, missing_currencies)

        for currency, rate in fetched.items():
            rates_to_insert.append((currency, year, quarter, rate, rate_date))
            print(f"  Fetched {year} Q{quarter} {currency}: {rate:.8f}")

        time.sleep(0.2)  # Rate limiting

    # Insert new rates
    if rates_to_insert:
        execute_values(
            cur,
            """
            INSERT INTO fx_rates (currency, year, quarter, rate, rate_date)
            VALUES %s
            ON CONFLICT (currency, year, quarter)
            DO UPDATE SET rate = EXCLUDED.rate, rate_date = EXCLUDED.rate_date, updated_at = NOW()
            """,
            rates_to_insert
        )
        conn.commit()
        print(f"  Inserted {len(rates_to_insert)} new FX rates")
    else:
        conn.commit()
        print("  All FX rates up to date")

    cur.close()


def main():
    parser = argparse.ArgumentParser(description="MLIT Data Ingestion Pipeline")

    parser.add_argument("--full", action="store_true", help="Full historical import (2005-present)")
    parser.add_argument("--recent-years", type=int, help="Import only the most recent N years (faster monthly cron)")
    parser.add_argument("--incremental", action="store_true", help="Import only latest quarter")
    parser.add_argument("--year", type=int, help="Specific year to import")
    parser.add_argument("--prefecture", type=str, help="Prefecture code (e.g., 13 for Tokyo)")
    parser.add_argument("--quarter", type=int, choices=[1, 2, 3, 4], help="Specific quarter (1-4)")
    parser.add_argument("--refresh-fx-only", action="store_true", help="Only refresh FX rates (no API key needed)")
    parser.add_argument("--refresh-views", action="store_true", help="Refresh materialized views and ANALYZE (no API key needed)")

    args = parser.parse_args()

    conn = get_db_connection()

    try:
        # Operations that do not need an MLIT API key
        if args.refresh_fx_only:
            print("Refreshing FX rates...")
            refresh_fx_rates(conn)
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
            total = ingest_full_history(client, conn, prefectures=prefectures)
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
            print("\nRefreshing FX rates...")
            refresh_fx_rates(conn)
            refresh_views_and_metadata(conn, total)

        elif args.incremental:
            total = ingest_incremental(client, conn)
            refresh_views_and_metadata(conn, total)

        elif args.year:
            prefectures = [args.prefecture] if args.prefecture else sorted(set(PREFECTURE_CODES.values()))
            quarters = [args.quarter] if args.quarter else None
            total = 0

            for pref in prefectures:
                print(f"\nImporting {args.year} for prefecture {pref}")
                total += ingest_prefecture_year(client, conn, pref, args.year, quarters)

            refresh_views_and_metadata(conn, total)

        else:
            parser.print_help()
            print("\nExamples:")
            print("  python ingest_data.py --full                      # Full import")
            print("  python ingest_data.py --recent-years 2            # Recent 2 years")
            print("  python ingest_data.py --year 2023                 # Single year")
            print("  python ingest_data.py --year 2023 --prefecture 13 # Tokyo 2023")
            print("  python ingest_data.py --incremental               # Latest quarter")
            print("  python ingest_data.py --refresh-fx-only           # Refresh FX rates only")
            print("  python ingest_data.py --refresh-views             # Refresh MVs only")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
