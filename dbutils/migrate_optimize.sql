-- Idempotent optimization migration for existing Japan Real Estate databases.
-- Safe to run repeatedly on live databases.

-- 1. Drop redundant index (idx_tx_trends is a strict superset with identical WHERE)
DROP INDEX IF EXISTS idx_tx_main_filter;

-- 2. Pipeline metadata table
CREATE TABLE IF NOT EXISTS metadata (
    key        TEXT PRIMARY KEY,
    value      TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- 3. Quarterly counts materialized view
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_quarterly_counts AS
SELECT
    transaction_year,
    transaction_quarter,
    COUNT(*) as count
FROM transactions
GROUP BY transaction_year, transaction_quarter;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_quarterly_counts ON mv_quarterly_counts(
    transaction_year, transaction_quarter
);

-- 4. Single-row database summary & data quality audit counts
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_db_summary AS
SELECT
    COUNT(*) as total_records,
    COUNT(DISTINCT prefecture_code) as prefectures,
    COUNT(DISTINCT municipality_code) as municipalities,
    COUNT(DISTINCT NULLIF(district_name, '')) as districts,
    MIN(transaction_year) as earliest_year,
    MAX(transaction_year) as latest_year,
    MIN(transaction_quarter) as earliest_quarter,
    MAX(transaction_quarter) as latest_quarter,
    COUNT(*) FILTER (WHERE area_m2 = 9999) as sentinel_9999,
    COUNT(*) FILTER (WHERE area_m2 = 8888) as sentinel_8888,
    COUNT(*) FILTER (WHERE area_m2 <= 0) as invalid_area,
    COUNT(*) FILTER (WHERE trade_price < 1000) as extreme_low_price,
    COUNT(*) FILTER (
        WHERE area_m2 IN (9999, 8888) OR area_m2 <= 0 OR trade_price < 1000
    ) as flagged_count
FROM transactions;

-- 5. Fast-path location & analytical materialized views
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_municipality_options AS
SELECT
    m.prefecture_code,
    m.code AS municipality_code,
    COALESCE(m.name_en, m.name_ja) AS name,
    COUNT(t.id) AS tx_count
FROM municipalities m
JOIN transactions t ON t.municipality_code = m.code
GROUP BY m.prefecture_code, m.code, COALESCE(m.name_en, m.name_ja);

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_municipality_options_pk ON mv_municipality_options(municipality_code);
CREATE INDEX IF NOT EXISTS idx_mv_municipality_options_pref ON mv_municipality_options(prefecture_code, name);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_district_options AS
SELECT
    t.prefecture_code,
    t.municipality_code,
    COALESCE(t.municipality_code, '') AS municipality_code_key,
    t.district_name,
    COUNT(*) AS tx_count
FROM transactions t
WHERE t.district_name IS NOT NULL
  AND t.district_name != ''
GROUP BY t.prefecture_code, t.municipality_code, t.district_name;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_district_options_pk
    ON mv_district_options(prefecture_code, municipality_code_key, district_name);
CREATE INDEX IF NOT EXISTS idx_mv_district_options_muni
    ON mv_district_options(municipality_code, district_name);
CREATE INDEX IF NOT EXISTS idx_mv_district_options_pref
    ON mv_district_options(prefecture_code, tx_count DESC);

-- Upgrade mv_price_trends if missing quality-filtered / non-null key schema
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_matviews WHERE schemaname = 'public' AND matviewname = 'mv_price_trends')
       AND NOT EXISTS (
           SELECT 1 FROM pg_attribute a
           JOIN pg_class c ON c.oid = a.attrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'public' AND c.relname = 'mv_price_trends'
             AND a.attname = 'municipality_code_key' AND NOT a.attisdropped
       ) THEN
        DROP MATERIALIZED VIEW mv_price_trends;
    END IF;
END $$;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_price_trends AS
SELECT
    prefecture_code,
    municipality_code,
    COALESCE(municipality_code, '') AS municipality_code_key,
    NULLIF(property_type_raw, '') AS property_type_raw,
    COALESCE(NULLIF(property_type_raw, ''), '') AS property_type_key,
    transaction_year,
    transaction_quarter,
    COUNT(*) AS transaction_count,
    AVG(unit_price)::DOUBLE PRECISION AS avg_price_m2,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER AS median_price_m2,
    AVG(trade_price)::DOUBLE PRECISION AS avg_price,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trade_price)::BIGINT AS median_price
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
GROUP BY prefecture_code, municipality_code, NULLIF(property_type_raw, ''), transaction_year, transaction_quarter;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_price_trends_pk ON mv_price_trends(
    prefecture_code, municipality_code_key, property_type_key, transaction_year, transaction_quarter
);
CREATE INDEX IF NOT EXISTS idx_mv_price_trends_lookup ON mv_price_trends(
    prefecture_code, municipality_code, property_type_raw, transaction_year, transaction_quarter
);

-- Upgrade mv_ward_stats if missing quality-filtered / non-null key schema
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_matviews WHERE schemaname = 'public' AND matviewname = 'mv_ward_stats')
       AND NOT EXISTS (
           SELECT 1 FROM pg_attribute a
           JOIN pg_class c ON c.oid = a.attrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'public' AND c.relname = 'mv_ward_stats'
             AND a.attname = 'property_type_key' AND NOT a.attisdropped
       ) THEN
        DROP MATERIALIZED VIEW mv_ward_stats;
    END IF;
END $$;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_ward_stats AS
SELECT
    m.code AS municipality_code,
    m.name_en AS name_en,
    COALESCE(m.name_en, m.name_ja) AS name,
    t.prefecture_code,
    NULLIF(t.property_type_raw, '') AS property_type_raw,
    COALESCE(NULLIF(t.property_type_raw, ''), '') AS property_type_key,
    t.transaction_year,
    COUNT(*) AS transactions,
    AVG(t.unit_price)::DOUBLE PRECISION AS avg_price_m2,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER AS median_price_m2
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
GROUP BY m.code, m.name_en, COALESCE(m.name_en, m.name_ja), t.prefecture_code, NULLIF(t.property_type_raw, ''), t.transaction_year;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_ward_stats_pk ON mv_ward_stats(
    municipality_code, prefecture_code, property_type_key, transaction_year
);
CREATE INDEX IF NOT EXISTS idx_mv_ward_stats_pref ON mv_ward_stats(
    prefecture_code, property_type_raw, transaction_year
);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_prefecture_trends AS
SELECT
    prefecture_code,
    NULLIF(property_type_raw, '') AS property_type_raw,
    CASE WHEN GROUPING(NULLIF(property_type_raw, '')) = 1 THEN '__ALL__' ELSE COALESCE(NULLIF(property_type_raw, ''), '') END AS property_type_key,
    (GROUPING(NULLIF(property_type_raw, '')) = 1) AS is_all_types,
    transaction_year,
    transaction_quarter,
    COUNT(*) AS transaction_count,
    AVG(unit_price)::DOUBLE PRECISION AS avg_price_m2,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)::INTEGER AS median_price_m2,
    AVG(trade_price)::DOUBLE PRECISION AS avg_price,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trade_price)::BIGINT AS median_price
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
GROUP BY GROUPING SETS (
    (prefecture_code, NULLIF(property_type_raw, ''), transaction_year, transaction_quarter),
    (prefecture_code, transaction_year, transaction_quarter)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_prefecture_trends_pk ON mv_prefecture_trends(
    prefecture_code, property_type_key, transaction_year, transaction_quarter
);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_prefecture_yearly AS
SELECT
    t.prefecture_code,
    p.name_en AS name,
    NULLIF(t.property_type_raw, '') AS property_type_raw,
    CASE WHEN GROUPING(NULLIF(t.property_type_raw, '')) = 1 THEN '__ALL__' ELSE COALESCE(NULLIF(t.property_type_raw, ''), '') END AS property_type_key,
    (GROUPING(NULLIF(t.property_type_raw, '')) = 1) AS is_all_types,
    t.transaction_year,
    COUNT(*) AS transactions,
    AVG(t.unit_price)::DOUBLE PRECISION AS avg_price_m2,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER AS median_price_m2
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
GROUP BY GROUPING SETS (
    (t.prefecture_code, p.name_en, NULLIF(t.property_type_raw, ''), t.transaction_year),
    (t.prefecture_code, p.name_en, t.transaction_year)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_prefecture_yearly_pk ON mv_prefecture_yearly(
    prefecture_code, property_type_key, transaction_year
);

-- 6. Update refresh_materialized_views() to cover all 10 MVs safely
CREATE OR REPLACE FUNCTION refresh_materialized_views()
RETURNS void AS $$
BEGIN
    BEGIN
        REFRESH MATERIALIZED VIEW CONCURRENTLY mv_price_trends;
    EXCEPTION WHEN OTHERS THEN
        REFRESH MATERIALIZED VIEW mv_price_trends;
    END;

    BEGIN
        REFRESH MATERIALIZED VIEW CONCURRENTLY mv_ward_stats;
    EXCEPTION WHEN OTHERS THEN
        REFRESH MATERIALIZED VIEW mv_ward_stats;
    END;

    BEGIN
        REFRESH MATERIALIZED VIEW CONCURRENTLY mv_prefecture_trends;
    EXCEPTION WHEN OTHERS THEN
        REFRESH MATERIALIZED VIEW mv_prefecture_trends;
    END;

    BEGIN
        REFRESH MATERIALIZED VIEW CONCURRENTLY mv_prefecture_yearly;
    EXCEPTION WHEN OTHERS THEN
        REFRESH MATERIALIZED VIEW mv_prefecture_yearly;
    END;

    BEGIN
        REFRESH MATERIALIZED VIEW CONCURRENTLY mv_municipality_options;
    EXCEPTION WHEN OTHERS THEN
        REFRESH MATERIALIZED VIEW mv_municipality_options;
    END;

    BEGIN
        REFRESH MATERIALIZED VIEW CONCURRENTLY mv_district_options;
    EXCEPTION WHEN OTHERS THEN
        REFRESH MATERIALIZED VIEW mv_district_options;
    END;

    REFRESH MATERIALIZED VIEW mv_filter_options;
    REFRESH MATERIALIZED VIEW mv_year_ranges;

    BEGIN
        REFRESH MATERIALIZED VIEW CONCURRENTLY mv_quarterly_counts;
    EXCEPTION WHEN OTHERS THEN
        REFRESH MATERIALIZED VIEW mv_quarterly_counts;
    END;

    REFRESH MATERIALIZED VIEW mv_db_summary;
END;
$$ LANGUAGE plpgsql;
