"""DuckDB schema creation and summary (mv_*) table rebuild helpers."""

import logging
import time

SUMMARY_TABLE_NAMES = (
    "mv_price_trends",
    "mv_ward_stats",
    "mv_prefecture_trends",
    "mv_prefecture_yearly",
    "mv_municipality_options",
    "mv_district_options",
    "mv_filter_options",
    "mv_year_ranges",
    "mv_quarterly_counts",
    "mv_db_summary",
)


def configure_utc_logging(level: int = logging.INFO) -> logging.Logger:
    """Configure harmonized ISO-8601 UTC logger."""
    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )
    formatter.converter = time.gmtime
    root = logging.getLogger()
    root.setLevel(level)
    if not root.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(formatter)
        root.addHandler(handler)
    else:
        for handler in root.handlers:
            handler.setFormatter(formatter)
    return logging.getLogger(__name__)


def create_base_tables(con) -> None:
    """Create the DuckDB base tables (normalized MLIT transaction data)."""
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS prefectures (
            code        VARCHAR PRIMARY KEY,
            name_ja     VARCHAR NOT NULL,
            name_en     VARCHAR NOT NULL
        );

        CREATE TABLE IF NOT EXISTS municipalities (
            code            VARCHAR PRIMARY KEY,
            prefecture_code VARCHAR NOT NULL,
            name_ja         VARCHAR NOT NULL,
            name_en         VARCHAR,
            UNIQUE (prefecture_code, name_ja)
        );

        CREATE TABLE IF NOT EXISTS property_types (
            id          INTEGER PRIMARY KEY,
            name_ja     VARCHAR NOT NULL,
            name_en     VARCHAR NOT NULL,
            category    VARCHAR,
            UNIQUE (name_en)
        );

        CREATE TABLE IF NOT EXISTS fx_rates (
            currency    VARCHAR NOT NULL,
            year        SMALLINT NOT NULL,
            quarter     SMALLINT NOT NULL,
            rate        DOUBLE NOT NULL,
            rate_date   DATE,
            updated_at  TIMESTAMPTZ,
            PRIMARY KEY (currency, year, quarter)
        );

        CREATE TABLE IF NOT EXISTS metadata (
            key         VARCHAR PRIMARY KEY,
            value       VARCHAR,
            updated_at  TIMESTAMPTZ
        );

        CREATE TABLE IF NOT EXISTS transactions (
            id                   BIGINT,
            source_hash          VARCHAR,
            price_classification VARCHAR,
            prefecture_code      VARCHAR NOT NULL,
            municipality_code    VARCHAR,
            district_name        VARCHAR,
            nearest_station_code VARCHAR,
            property_type_id     INTEGER,
            property_type_raw    VARCHAR,
            trade_price          BIGINT,
            unit_price           INTEGER,
            price_per_tsubo      INTEGER,
            area_m2              DECIMAL(10, 2),
            total_floor_area_m2  DECIMAL(10, 2),
            balcony_area_m2      DECIMAL(8, 2),
            floor_plan           VARCHAR,
            building_year        SMALLINT,
            building_age         SMALLINT,
            structure            VARCHAR,
            floor_number         SMALLINT,
            land_shape           VARCHAR,
            frontage_m           DECIMAL(6, 2),
            road_direction       VARCHAR,
            road_type            VARCHAR,
            road_width_m         DECIMAL(5, 2),
            city_planning        VARCHAR,
            coverage_ratio       SMALLINT,
            floor_area_ratio     SMALLINT,
            transaction_year     SMALLINT NOT NULL,
            transaction_quarter  SMALLINT,
            transaction_period   VARCHAR,
            renovation           VARCHAR,
            remarks              VARCHAR,
            price_category       VARCHAR,
            size_category        VARCHAR,
            age_category         VARCHAR,
            created_at           TIMESTAMPTZ,
            updated_at           TIMESTAMPTZ
        );
        """
    )


_SUMMARY_STATEMENTS = [
    (
        "mv_price_trends",
        """
        CREATE OR REPLACE TABLE mv_price_trends AS
        SELECT
            prefecture_code,
            municipality_code,
            COALESCE(municipality_code, '') AS municipality_code_key,
            NULLIF(property_type_raw, '') AS property_type_raw,
            COALESCE(NULLIF(property_type_raw, ''), '') AS property_type_key,
            transaction_year,
            transaction_quarter,
            COUNT(*) AS transaction_count,
            CAST(AVG(unit_price) AS DOUBLE) AS avg_price_m2,
            CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)) AS INTEGER) AS median_price_m2,
            CAST(AVG(trade_price) AS DOUBLE) AS avg_price,
            CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trade_price)) AS BIGINT) AS median_price
        FROM transactions
        WHERE unit_price IS NOT NULL
          AND unit_price > 0
          AND unit_price < 50000000
          AND area_m2 IS NOT NULL
          AND area_m2 > 0
          AND area_m2 NOT IN (9999, 8888)
          AND trade_price IS NOT NULL
          AND trade_price >= 1000
          AND transaction_quarter IS NOT NULL
        GROUP BY
            prefecture_code,
            municipality_code,
            NULLIF(property_type_raw, ''),
            transaction_year,
            transaction_quarter
        ORDER BY
            prefecture_code,
            municipality_code_key,
            property_type_key,
            transaction_year,
            transaction_quarter
        """,
    ),
    (
        "mv_ward_stats",
        """
        CREATE OR REPLACE TABLE mv_ward_stats AS
        SELECT
            m.code AS municipality_code,
            m.name_en AS name_en,
            COALESCE(m.name_en, m.name_ja) AS name,
            t.prefecture_code,
            NULLIF(t.property_type_raw, '') AS property_type_raw,
            COALESCE(NULLIF(t.property_type_raw, ''), '') AS property_type_key,
            t.transaction_year,
            COUNT(*) AS transactions,
            CAST(AVG(t.unit_price) AS DOUBLE) AS avg_price_m2,
            CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)) AS INTEGER) AS median_price_m2
        FROM transactions t
        JOIN municipalities m ON t.municipality_code = m.code
        WHERE t.unit_price IS NOT NULL
          AND t.unit_price > 0
          AND t.unit_price < 50000000
          AND t.area_m2 IS NOT NULL
          AND t.area_m2 > 0
          AND t.area_m2 NOT IN (9999, 8888)
          AND t.trade_price IS NOT NULL
          AND t.trade_price >= 1000
          AND t.transaction_quarter IS NOT NULL
        GROUP BY
            m.code,
            m.name_en,
            COALESCE(m.name_en, m.name_ja),
            t.prefecture_code,
            NULLIF(t.property_type_raw, ''),
            t.transaction_year
        ORDER BY
            t.prefecture_code,
            property_type_key,
            t.transaction_year,
            m.code
        """,
    ),
    (
        "mv_prefecture_trends",
        """
        CREATE OR REPLACE TABLE mv_prefecture_trends AS
        WITH filtered AS (
            SELECT
                prefecture_code,
                NULLIF(property_type_raw, '') AS pt,
                transaction_year,
                transaction_quarter,
                unit_price,
                trade_price
            FROM transactions
            WHERE unit_price IS NOT NULL
              AND unit_price > 0
              AND unit_price < 50000000
              AND area_m2 IS NOT NULL
              AND area_m2 > 0
              AND area_m2 NOT IN (9999, 8888)
              AND trade_price IS NOT NULL
              AND trade_price >= 1000
              AND transaction_quarter IS NOT NULL
        )
        SELECT
            prefecture_code,
            pt AS property_type_raw,
            CASE WHEN GROUPING(pt) = 1 THEN '__ALL__' ELSE COALESCE(pt, '') END AS property_type_key,
            (GROUPING(pt) = 1) AS is_all_types,
            transaction_year,
            transaction_quarter,
            COUNT(*) AS transaction_count,
            CAST(AVG(unit_price) AS DOUBLE) AS avg_price_m2,
            CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)) AS INTEGER) AS median_price_m2,
            CAST(AVG(trade_price) AS DOUBLE) AS avg_price,
            CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trade_price)) AS BIGINT) AS median_price
        FROM filtered
        GROUP BY GROUPING SETS (
            (prefecture_code, pt, transaction_year, transaction_quarter),
            (prefecture_code, transaction_year, transaction_quarter)
        )
        ORDER BY
            prefecture_code,
            property_type_key,
            transaction_year,
            transaction_quarter
        """,
    ),
    (
        "mv_prefecture_yearly",
        """
        CREATE OR REPLACE TABLE mv_prefecture_yearly AS
        WITH filtered AS (
            SELECT
                t.prefecture_code,
                p.name_en AS name,
                NULLIF(t.property_type_raw, '') AS pt,
                t.transaction_year,
                t.unit_price
            FROM transactions t
            JOIN prefectures p ON t.prefecture_code = p.code
            WHERE t.unit_price IS NOT NULL
              AND t.unit_price > 0
              AND t.unit_price < 50000000
              AND t.area_m2 IS NOT NULL
              AND t.area_m2 > 0
              AND t.area_m2 NOT IN (9999, 8888)
              AND t.trade_price IS NOT NULL
              AND t.trade_price >= 1000
              AND t.transaction_quarter IS NOT NULL
        )
        SELECT
            prefecture_code,
            name,
            pt AS property_type_raw,
            CASE WHEN GROUPING(pt) = 1 THEN '__ALL__' ELSE COALESCE(pt, '') END AS property_type_key,
            (GROUPING(pt) = 1) AS is_all_types,
            transaction_year,
            COUNT(*) AS transactions,
            CAST(AVG(unit_price) AS DOUBLE) AS avg_price_m2,
            CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)) AS INTEGER) AS median_price_m2
        FROM filtered
        GROUP BY GROUPING SETS (
            (prefecture_code, name, pt, transaction_year),
            (prefecture_code, name, transaction_year)
        )
        ORDER BY
            prefecture_code,
            property_type_key,
            transaction_year
        """,
    ),
    (
        "mv_municipality_options",
        """
        CREATE OR REPLACE TABLE mv_municipality_options AS
        SELECT
            m.prefecture_code,
            m.code AS municipality_code,
            COALESCE(m.name_en, m.name_ja) AS name,
            COUNT(t.id) AS tx_count
        FROM municipalities m
        JOIN transactions t ON t.municipality_code = m.code
        GROUP BY m.prefecture_code, m.code, COALESCE(m.name_en, m.name_ja)
        ORDER BY m.prefecture_code, name
        """,
    ),
    (
        "mv_district_options",
        """
        CREATE OR REPLACE TABLE mv_district_options AS
        SELECT
            t.prefecture_code,
            t.municipality_code,
            COALESCE(t.municipality_code, '') AS municipality_code_key,
            t.district_name,
            COUNT(*) AS tx_count
        FROM transactions t
        WHERE t.district_name IS NOT NULL
          AND t.district_name != ''
        GROUP BY t.prefecture_code, t.municipality_code, t.district_name
        ORDER BY t.prefecture_code, municipality_code_key, tx_count DESC
        """,
    ),
    (
        "mv_filter_options",
        """
        CREATE OR REPLACE TABLE mv_filter_options AS
        SELECT
            'prefecture' AS filter_type,
            p.code AS code,
            p.name_en AS name
        FROM prefectures p
        WHERE EXISTS (SELECT 1 FROM transactions t WHERE t.prefecture_code = p.code)

        UNION ALL

        SELECT
            'property_type' AS filter_type,
            CAST(NULL AS VARCHAR) AS code,
            property_type_raw AS name
        FROM transactions
        WHERE property_type_raw IS NOT NULL
        GROUP BY property_type_raw

        UNION ALL

        SELECT
            'structure' AS filter_type,
            CAST(NULL AS VARCHAR) AS code,
            structure AS name
        FROM transactions
        WHERE structure IS NOT NULL AND structure != ''
        GROUP BY structure

        UNION ALL

        SELECT
            'floor_plan' AS filter_type,
            CAST(NULL AS VARCHAR) AS code,
            floor_plan AS name
        FROM transactions
        WHERE floor_plan IS NOT NULL AND floor_plan != ''
        GROUP BY floor_plan

        ORDER BY filter_type, name
        """,
    ),
    (
        "mv_year_ranges",
        """
        CREATE OR REPLACE TABLE mv_year_ranges AS
        SELECT
            MIN(transaction_year) AS min_transaction_year,
            MAX(transaction_year) AS max_transaction_year,
            MIN(building_year) FILTER (WHERE building_year > 1900) AS min_building_year,
            MAX(building_year) FILTER (WHERE building_year > 1900) AS max_building_year
        FROM transactions
        """,
    ),
    (
        "mv_quarterly_counts",
        """
        CREATE OR REPLACE TABLE mv_quarterly_counts AS
        SELECT
            transaction_year,
            transaction_quarter,
            COUNT(*) AS count
        FROM transactions
        GROUP BY transaction_year, transaction_quarter
        ORDER BY transaction_year, transaction_quarter
        """,
    ),
    (
        "mv_db_summary",
        """
        CREATE OR REPLACE TABLE mv_db_summary AS
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT prefecture_code) AS prefectures,
            COUNT(DISTINCT municipality_code) AS municipalities,
            COUNT(DISTINCT NULLIF(district_name, '')) AS districts,
            MIN(transaction_year) AS earliest_year,
            MAX(transaction_year) AS latest_year,
            CAST(MIN(transaction_year * 10 + transaction_quarter) % 10 AS INTEGER) AS earliest_quarter,
            CAST(MAX(transaction_year * 10 + transaction_quarter) % 10 AS INTEGER) AS latest_quarter,
            COUNT(*) FILTER (WHERE area_m2 = 9999) AS sentinel_9999,
            COUNT(*) FILTER (WHERE area_m2 = 8888) AS sentinel_8888,
            COUNT(*) FILTER (WHERE area_m2 <= 0) AS invalid_area,
            COUNT(*) FILTER (WHERE trade_price < 1000) AS extreme_low_price,
            COUNT(*) FILTER (
                WHERE area_m2 IN (9999, 8888) OR area_m2 <= 0 OR trade_price < 1000
            ) AS flagged_count
        FROM transactions
        """,
    ),
]


def refresh_summary_tables(con, logger: logging.Logger | None = None) -> None:
    """Rebuild all 10 mv_* summary tables inside DuckDB."""
    log = logger or logging.getLogger(__name__)
    for name, sql in _SUMMARY_STATEMENTS:
        t0 = time.monotonic()
        con.execute(sql)
        elapsed = time.monotonic() - t0
        log.info("Built summary table %s in %.2fs", name, elapsed)
