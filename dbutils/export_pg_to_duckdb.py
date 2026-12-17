"""One-time / repeatable PostgreSQL -> DuckDB exporter with row-count parity verification."""

import argparse
import logging
import os
import re
import shutil
import sys
import time
from pathlib import Path
from urllib.parse import parse_qsl, unquote, urlsplit

import duckdb

# Ensure dbutils package imports work when invoked as `python dbutils/export_pg_to_duckdb.py`
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dbutils.duckdb_schema import (  # noqa: E402
    SUMMARY_TABLE_NAMES,
    configure_utc_logging,
    create_base_tables,
    refresh_summary_tables,
)

BASE_TABLES = (
    "prefectures",
    "municipalities",
    "property_types",
    "fx_rates",
    "metadata",
    "transactions",
)


def _escape_libpq_value(value: str) -> str:
    """Escape a libpq parameter value inside single quotes."""
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _escape_sql_literal(value: str) -> str:
    """Escape a SQL single-quoted string literal."""
    return "'" + value.replace("'", "''") + "'"


def build_libpq_dsn(pg_dsn: str) -> str:
    """Convert a postgres:// or libpq DSN into a libpq key=value connection string."""
    if not pg_dsn or not pg_dsn.strip():
        raise ValueError("PostgreSQL DSN is empty (pass --pg-dsn or set DATABASE_URL)")
    raw = pg_dsn.strip()
    if "://" not in raw:
        return raw

    parsed = urlsplit(raw)
    parts = []
    if parsed.hostname:
        parts.append(f"host={_escape_libpq_value(parsed.hostname)}")
    if parsed.port:
        parts.append(f"port={parsed.port}")
    dbname = unquote(parsed.path.lstrip("/"))
    if dbname:
        parts.append(f"dbname={_escape_libpq_value(dbname)}")
    if parsed.username is not None:
        parts.append(f"user={_escape_libpq_value(unquote(parsed.username))}")
    if parsed.password is not None:
        parts.append(f"password={_escape_libpq_value(unquote(parsed.password))}")
    for key, val in parse_qsl(parsed.query, keep_blank_values=True):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            raise ValueError(f"Invalid PostgreSQL DSN parameter name: {key!r}")
        parts.append(f"{key}={_escape_libpq_value(val)}")
    if not parts:
        raise ValueError("Could not parse PostgreSQL connection details from DSN")
    return " ".join(parts)


def export_postgres_to_duckdb(
    pg_dsn: str,
    output_path: Path,
    memory_limit: str = "1GB",
    threads: int = 2,
    logger: logging.Logger | None = None,
) -> None:
    """Export all active tables and summary views from PostgreSQL into a sorted DuckDB file."""
    log = logger or logging.getLogger(__name__)
    libpq_dsn = build_libpq_dsn(pg_dsn)

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_db = output_path.with_name(f"{output_path.name}.tmp")
    tmp_dir = output_path.parent / ".duckdb_tmp"

    for stale in (tmp_db, Path(f"{tmp_db}.wal")):
        if stale.exists():
            stale.unlink()
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    tmp_dir.mkdir(parents=True, exist_ok=True)

    con = None
    succeeded = False
    t_start = time.monotonic()
    try:
        log.info(
            "Starting Postgres -> DuckDB export to %s (memory_limit=%s, threads=%d)",
            output_path,
            memory_limit,
            threads,
        )
        con = duckdb.connect(str(tmp_db))
        con.execute(f"SET memory_limit = {_escape_sql_literal(memory_limit)}")
        con.execute(f"SET threads = {int(threads)}")
        con.execute(f"SET temp_directory = {_escape_sql_literal(str(tmp_dir))}")

        log.info("Loading DuckDB postgres extension and attaching read-only PostgreSQL source")
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH {_escape_sql_literal(libpq_dsn)} AS pg (TYPE POSTGRES, READ_ONLY);")

        create_base_tables(con)

        log.info("Copying reference and metadata tables")
        con.execute(
            """
            INSERT INTO prefectures
            SELECT TRIM(code) AS code, name_ja, name_en
            FROM pg.prefectures
            ORDER BY code
            """
        )
        con.execute(
            """
            INSERT INTO municipalities
            SELECT TRIM(code) AS code, TRIM(prefecture_code) AS prefecture_code, name_ja, name_en
            FROM pg.municipalities
            ORDER BY code
            """
        )
        con.execute(
            """
            INSERT INTO property_types
            SELECT id, name_ja, name_en, category
            FROM pg.property_types
            ORDER BY id
            """
        )
        con.execute(
            """
            INSERT INTO fx_rates
            SELECT
                TRIM(currency) AS currency,
                year,
                quarter,
                CAST(rate AS DOUBLE) AS rate,
                rate_date,
                updated_at
            FROM pg.fx_rates
            ORDER BY currency, year, quarter
            """
        )
        con.execute(
            """
            INSERT INTO metadata
            SELECT key, value, updated_at
            FROM pg.metadata
            ORDER BY key
            """
        )

        log.info("Streaming and sorting transactions for zone-map locality (this may take 30-90s)")
        t_tx = time.monotonic()
        con.execute(
            """
            INSERT INTO transactions
            SELECT
                id,
                source_hash,
                NULLIF(TRIM(price_classification), '') AS price_classification,
                TRIM(prefecture_code) AS prefecture_code,
                NULLIF(TRIM(municipality_code), '') AS municipality_code,
                district_name,
                nearest_station_code,
                property_type_id,
                property_type_raw,
                trade_price,
                unit_price,
                price_per_tsubo,
                CAST(area_m2 AS DECIMAL(10, 2)) AS area_m2,
                CAST(total_floor_area_m2 AS DECIMAL(10, 2)) AS total_floor_area_m2,
                CAST(balcony_area_m2 AS DECIMAL(8, 2)) AS balcony_area_m2,
                floor_plan,
                building_year,
                building_age,
                structure,
                floor_number,
                land_shape,
                CAST(frontage_m AS DECIMAL(6, 2)) AS frontage_m,
                road_direction,
                road_type,
                CAST(road_width_m AS DECIMAL(5, 2)) AS road_width_m,
                city_planning,
                coverage_ratio,
                floor_area_ratio,
                transaction_year,
                transaction_quarter,
                transaction_period,
                renovation,
                remarks,
                price_category,
                size_category,
                age_category,
                created_at,
                updated_at
            FROM pg.transactions
            ORDER BY
                TRIM(prefecture_code),
                NULLIF(TRIM(municipality_code), ''),
                property_type_raw,
                transaction_year,
                transaction_quarter
            """
        )
        log.info("Loaded sorted transactions in %.2fs", time.monotonic() - t_tx)

        log.info("Rebuilding all 10 mv_* summary tables")
        refresh_summary_tables(con, log)

        log.info("Verifying row-count parity between PostgreSQL and DuckDB")
        mismatches = []
        for tbl in (*BASE_TABLES, *SUMMARY_TABLE_NAMES):
            pg_cnt = con.execute(f"SELECT COUNT(*) FROM pg.{tbl}").fetchone()[0]
            duck_cnt = con.execute(f"SELECT COUNT(*) FROM main.{tbl}").fetchone()[0]
            log.info("Parity check %-24s pg=%d duckdb=%d", tbl, pg_cnt, duck_cnt)
            if pg_cnt != duck_cnt:
                mismatches.append((tbl, pg_cnt, duck_cnt))

        if mismatches:
            raise RuntimeError(f"Row-count parity check failed: {mismatches}")

        con.execute("DETACH pg;")
        con.execute("CHECKPOINT;")
        con.close()
        con = None

        os.replace(tmp_db, output_path)
        succeeded = True
        wal_path = Path(f"{tmp_db}.wal")
        if wal_path.exists():
            wal_path.unlink()

        size_mb = output_path.stat().st_size / (1024 * 1024)
        log.info(
            "Export complete: %s (%.1f MB) in %.2fs",
            output_path,
            size_mb,
            time.monotonic() - t_start,
        )
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        if not succeeded:
            for stale in (tmp_db, Path(f"{tmp_db}.wal")):
                if stale.exists():
                    stale.unlink()
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Export PostgreSQL MLIT DB to DuckDB")
    parser.add_argument(
        "--pg-dsn",
        default=os.environ.get("DATABASE_URL", ""),
        help="PostgreSQL connection URL/DSN (defaults to DATABASE_URL env var)",
    )
    parser.add_argument(
        "--output",
        default=os.environ.get("DUCKDB_PATH", "/app/data/mlit.duckdb"),
        help="Target DuckDB file path (defaults to DUCKDB_PATH env var)",
    )
    parser.add_argument("--memory-limit", default="1GB", help="DuckDB memory_limit during export")
    parser.add_argument("--threads", type=int, default=2, help="DuckDB threads during export")
    args = parser.parse_args()

    logger = configure_utc_logging()
    export_postgres_to_duckdb(
        pg_dsn=args.pg_dsn,
        output_path=Path(args.output),
        memory_limit=args.memory_limit,
        threads=args.threads,
        logger=logger,
    )


if __name__ == "__main__":
    main()
