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

-- 5. Update refresh_materialized_views() to cover all 6 MVs safely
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
