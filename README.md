# Japan Real Estate Analytics

A Vanilla JS + ECharts dashboard, FastAPI REST API, and Streamable HTTP MCP server for exploring Japanese real estate transaction data from the MLIT (Ministry of Land, Infrastructure, Transport and Tourism) Real Estate Information Library, backed by an embedded DuckDB database.

![Python](https://img.shields.io/badge/python-3.11+-blue.svg)
![FastAPI](https://img.shields.io/badge/fastapi-0.115+-green.svg)
![DuckDB](https://img.shields.io/badge/duckdb-1.2+-yellow.svg)
![License](https://img.shields.io/badge/license-MIT-green.svg)

## Features

- **5.8M+ transactions** across all 47 prefectures (2005–present) stored in a single read-only embedded DuckDB file (`data/mlit.duckdb`) with precomputed `mv_*` summary tables
- **9-tab Vanilla JS + Apache ECharts dashboard**:
  - Time series, histograms, and scatter plots with regression
  - Choropleth maps (Japan prefectures, Tokyo municipalities, Tokyo 23 Wards)
  - **Area Comparison**: Bar charts, treemaps, and trailing-4-quarter (TTM) YoY comparisons
  - **Area Snapshot**: Side-by-side p25/p50/p75/p90 comparison of 1–3 municipalities by segment, condo size band, and top districts
  - **Cohorts**: Analyze prices by building age, property size, or total price
  - **District**: Ward/city neighborhood rankings and price trends
  - **Valuation**: Comparable-based estimates (p25/p50/p75), listing evaluation, and depreciation curves
  - **Insights**: 15 curated macro and micro market analyses
  - **API & MCP / Data Audit**: Live REST/Python/MCP query builder with CSV export, plus DB statistics and data-quality inspection
- **Multi-currency & flexible units**: JPY, USD, EUR, GBP with historical quarterly FX rates, price per m² or per tsubo, data-quality filtering, and shareable URL state
- **Public REST API**: FastAPI backend with no authentication required and IP-based rate limiting
- **MCP Integration**: Standards-compliant Streamable HTTP JSON-RPC 2.0 endpoint (`POST /mcp`) exposing 13 tools for AI agents, plus REST shortcuts
- **Python Client**: Lightweight wrapper (`api_client.py`) for querying the API from scripts

---

## Quick Start

### Docker (Single Service)

```bash
docker compose up -d --build
```

This builds and starts a single container (`japan-realestate-api`) bound to `127.0.0.1:8000:8000` with `./data:/app/data` mounted for `mlit.duckdb`.

> **URL note:** `docker-compose.yml` passes `--root-path /japan-realestate/api` for reverse-proxy deployment. When hitting the container directly on localhost, open the dashboard at **`http://localhost:8000/v2/`** (with the trailing slash, since `/v2` redirects using `root_path`), OpenAPI JSON at `http://localhost:8000/openapi.json`, and MCP at `POST http://localhost:8000/mcp`. Swagger UI (`/docs`) and ReDoc (`/redoc`) fetch `/japan-realestate/api/openapi.json` when `--root-path` is set, so use them through your reverse proxy or remove `--root-path` in `docker-compose.yml` for direct localhost access.

> **After changing any code, always rebuild:** `docker compose up -d --build`.
> Python modules and `web/` assets are baked into the image at build time, so `docker compose restart` keeps running the **old** code.

| Service | Container | Port | Purpose |
|---------|-----------|------|---------|
| `api` | `japan-realestate-api` | `127.0.0.1:8000` | Serves the Dashboard (`/v2/`), Dashboard JSON API (`/dashboard/*`), Public REST API, and MCP (`/mcp`) |

### Local Development (without Docker)

```bash
# Install dependencies (requirements.txt includes requirements-api.txt)
pip install -r requirements.txt

# Point to your DuckDB database file
export DUCKDB_PATH="./data/mlit.duckdb"

# Start API + Dashboard
uvicorn api:app --reload --port 8000
```

Then open:
- **Dashboard:** http://localhost:8000/v2/
- **API Docs:** http://localhost:8000/docs

### Environment Variables

| Variable | Default | Purpose |
|----------|---------|---------|
| `DUCKDB_PATH` | `/app/data/mlit.duckdb` | Path to the DuckDB database file |
| `DUCKDB_MEMORY_LIMIT` | `512MB` | DuckDB memory limit for API queries |
| `DUCKDB_THREADS` | `2` | DuckDB worker threads for API queries |
| `DB_STATEMENT_TIMEOUT_MS` | `15000` | Per-query timeout in milliseconds (returns HTTP 504 on timeout) |
| `MLIT_API_KEY` | — | MLIT API subscription key (required for data ingestion) |
| `TRUSTED_PROXY_IPS` | `""` (`127.0.0.1,::1,172.16.0.0/12` in Compose) | Comma-separated trusted proxy IPs or CIDRs for `X-Forwarded-For` resolution |
| `CORS_ORIGINS` | `*` | Comma-separated allowed CORS origins |

---

## Dashboard Tabs & Filters

### Tabs

| Tab | Description |
|-----|-------------|
| **Charts** | Time series, distribution histogram, and scatter plots with regression |
| **Area Comparison** | Price comparisons by prefecture, ward/city, and Tokyo 23 Wards with choropleth maps, bar charts, treemaps, and TTM YoY metrics |
| **Area Snapshot** | Side-by-side percentile snapshot (p25/p50/p75/p90) of 1–3 municipalities with segment, condo size-band, and top-district breakdowns |
| **Cohorts** | Price trends segmented by building age, property size, or total price brackets |
| **District** | Neighborhood price rankings and trends within the selected area |
| **Valuation** | Comparable-based market value estimator (p25/p50/p75), listing price evaluation, and age depreciation curves |
| **Insights** | 15 curated macro and micro market research analyses across Japan |
| **API & MCP** | Live query builder (`curl`, Python `APIClient`, MCP JSON-RPC 2.0) synced to sidebar filters, plus sample transactions and CSV export |
| **Data Audit** | Database statistics, ingestion metadata, and sentinel/outlier record inspector |

### Sidebar Filters & Controls

- **Location**: Prefecture, ward/city (municipality), district
- **Property**: Type, structure (RC, SRC, W, etc.), floor plan (LDK layouts)
- **Size & Price**: Area range (m²), total price range, unit price range (per m²)
- **Date**: Transaction year range, building year range
- **Data Quality**: `exclude_critical` (default), `include_all`, or `only_suspicious`
- **Display & Sharing**: Currency (`JPY`, `USD`, `EUR`, `GBP`), unit (`m²` or `Tsubo`), and **Share View** URLs preserving tab, filters, and display settings

---

## Using the API (Port 8000)

The **FastAPI backend (port 8000)** provides a public REST API. **No authentication required.**

### 1. Interactive Docs

Open http://localhost:8000/docs (Swagger UI) or http://localhost:8000/redoc in your browser.

### 2. Python Client

```python
from api_client import APIClient

client = APIClient("http://localhost:8000")

# Get prefectures
prefectures = client.get_prefectures()

# Get Tokyo condominium prices by district (top 20)
prices = client.get_price_by_district(
    prefecture_code="13",
    property_types="Pre-owned Condominiums, etc.",
    limit=20,
)

# Search transactions in Minato Ward (13103)
transactions = client.get_transactions(
    prefecture_code="13",
    municipality_codes="13103",
    property_types="Pre-owned Condominiums, etc.",
    year_min=2024,
    price_max=50000000,
    limit=100,
)

# Get price trends
trends = client.get_price_trends(
    prefecture_code="13",
    frequency="Yearly",
)

# Compare Minato (13103) and Shibuya (13113) in one call
snapshot = client.get_area_snapshot(
    municipality_codes="13103,13113",
    year_min=2023,
)

# Estimate market value for a 65 m² condo in Minato Ward built in 2015
valuation = client.get_valuation(
    municipality_code="13103",
    area_m2=65,
    building_year=2015,
    listing_price=95000000,
)
```

### 3. Direct HTTP Calls

```bash
# Health check
curl http://localhost:8000/health

# Database summary
curl http://localhost:8000/stats/summary

# List prefectures
curl http://localhost:8000/prefectures

# Get Tokyo stats
curl "http://localhost:8000/median-price?prefecture_code=13"

# Search Kyoto houses under ¥50M (2024+)
curl --get "http://localhost:8000/transactions" \
  --data-urlencode "prefecture_code=26" \
  --data-urlencode "property_types=Pre-owned House" \
  --data-urlencode "year_min=2024" \
  --data-urlencode "price_max=50000000"

# Get yearly price trends for Tokyo
curl "http://localhost:8000/price-trends?prefecture_code=13&frequency=Yearly"

# One-stop Area Snapshot for Minato (13103) and Shibuya (13113)
curl "http://localhost:8000/area-snapshot?municipality_codes=13103,13113&year_min=2023"

# Property valuation estimate
curl --get "http://localhost:8000/valuation" \
  --data-urlencode "municipality_code=13103" \
  --data-urlencode "area_m2=65" \
  --data-urlencode "building_year=2015" \
  --data-urlencode "listing_price=95000000"
```

---

## API Documentation

### REST Endpoints

**Root & Health**
- **`GET /`** — API metadata and endpoint index
- **`GET /health`** — Health check (verifies DuckDB connectivity)

**Reference Data**
- **`GET /prefectures`** — All 47 prefectures
- **`GET /municipalities?prefecture_code=13`** — Cities/wards for a prefecture
- **`GET /districts?municipality_codes=13103,13113`** — Districts/chome for comma-separated municipality codes
- **`GET /property-types`** — Accepted `property_types` labels
- **`GET /structures`** — Accepted `structures` labels
- **`GET /floor-plans`** — Accepted `floor_plans` labels
- **`GET /year-range`** — Earliest and latest transaction years
- **`GET /building-year-range`** — Earliest and latest building construction years

**Statistics & Analysis**
- **`GET /stats`** — Transaction counts by year and quarter
- **`GET /stats/summary`** — Overall database statistics
- **`GET /transactions?...`** — Query transactions (paginated via `limit`/`offset`)
- **`GET /price-trends?...`** — Historical trends (volume, median price, unit price)
- **`GET /median-price?...`** — Median/average statistics for filtered transactions
- **`GET /price-by-district?...`** — Median prices ranked by district
- **`GET /area-snapshot?municipality_codes=...`** — Percentile snapshot (p25/p50/p75/p90) for 1–3 municipalities
- **`GET /valuation?municipality_code=...&area_m2=...`** — Comparable-based property valuation & optional listing check

**MCP & Dashboard**
- **`POST /mcp`** — Standards-compliant Streamable HTTP MCP JSON-RPC 2.0 endpoint
- **`GET /mcp/tools`** — List available MCP tools (REST shortcut)
- **`POST /mcp/call/{tool_name}`** — Execute an MCP tool (REST shortcut)
- **`/v2/`** & **`/dashboard/*`** — Vanilla JS dashboard SPA and dedicated dashboard JSON endpoints

### Query Parameters

The analysis endpoints (`/transactions`, `/price-trends`, `/median-price`, `/price-by-district`, and `/area-snapshot`) share a common filter contract:

- `prefecture_code` — Prefecture code (`"13"` for Tokyo, `"26"` for Kyoto, etc.)
- `municipality_codes` — Comma-separated codes (required on `/area-snapshot`, 1–3 codes)
- `districts` — Comma-separated district names
- `property_types` — Exact labels from `/property-types` (e.g., `Pre-owned Condominiums, etc.`)
- `structures` — Exact labels from `/structures` (e.g., `RC`, `SRC`)
- `floor_plans` — Exact labels from `/floor-plans` (e.g., `1LDK`, `2DK`)
- `year_min`, `year_max` — Transaction year range
- `price_min`, `price_max` — Total price range in JPY
- `area_min`, `area_max` — Area range in m²
- `building_year_min`, `building_year_max` — Building year range
- `unit_price_min`, `unit_price_max` — Unit price range in JPY per m²

Endpoint-specific parameters:

- `limit`, `offset` — `/transactions` pagination (`limit` default 1000, max 10000; `offset` default 0)
- `frequency` — `/price-trends` aggregation: `Quarterly` (default) or `Yearly`
- `limit` — `/price-by-district` cap (default 50, max 500)
- `district_limit` — `/area-snapshot` top districts cap (default 10, max 50)

### Response Format

Transaction queries return paginated JSON:

```json
{
  "count": 1000,
  "limit": 1000,
  "offset": 0,
  "data": [
    {
      "id": 12345,
      "prefecture_code": "13",
      "municipality_code": "13101",
      "district_name": "Marunouchi",
      "property_type_raw": "Pre-owned Condominiums, etc.",
      "trade_price": 65000000,
      "area_m2": 72.5,
      "building_year": 2015,
      "structure": "RC",
      "floor_plan": "2LDK",
      "unit_price": 896551,
      "transaction_year": 2024,
      "transaction_quarter": 2
    }
  ]
}
```

### More Query Examples

Categorical filters (`property_types`, `structures`, `floor_plans`, `districts`) require exact labels from `/property-types`, `/structures`, `/floor-plans`, and `/districts`. Use `curl --get --data-urlencode` so values with spaces or commas are encoded properly:

```bash
# 1. Shibuya (13113) condominiums by district
curl --get "http://localhost:8000/price-by-district" \
  --data-urlencode "prefecture_code=13" \
  --data-urlencode "municipality_codes=13113" \
  --data-urlencode "property_types=Pre-owned Condominiums, etc." \
  --data-urlencode "limit=20"

# 2. Recent transactions in Shibuya (¥60M–¥100M range)
curl "http://localhost:8000/transactions?municipality_codes=13113&price_min=60000000&price_max=100000000&year_min=2024&limit=100"

# 3. RC buildings with a 2LDK floor plan built after 2000
curl --get "http://localhost:8000/transactions" \
  --data-urlencode "prefecture_code=13" \
  --data-urlencode "structures=RC" \
  --data-urlencode "floor_plans=2LDK" \
  --data-urlencode "building_year_min=2000" \
  --data-urlencode "limit=5"

# 4. Transactions in a price-per-m² band
curl --get "http://localhost:8000/transactions" \
  --data-urlencode "prefecture_code=13" \
  --data-urlencode "unit_price_min=500000" \
  --data-urlencode "unit_price_max=900000" \
  --data-urlencode "limit=5"
```

### Performance & Caching Notes

- Reference data and statistics endpoints are cached server-side in an in-process TTL cache (1 hour by default, max 512 entries; `/dashboard/audit/summary` uses a 5-minute TTL) and backed by precomputed DuckDB `mv_*` summary tables.
- Most successful `GET`/`HEAD` API responses include `Cache-Control: public, max-age=3600` (exceptions: `/health`, `/docs`, `/redoc`, and `/openapi.json` set no `Cache-Control`; `/dashboard/audit/summary` and `/dashboard/audit/suspicious` use `max-age=300`; static assets under `/v2/vendor/` and `/v2/assets/` use `max-age=86400`; and the `/v2/` app shell uses `no-cache`).
- Queries are guarded by `DB_STATEMENT_TIMEOUT_MS` (default 15,000 ms, returning HTTP 504 on timeout).
- `APIClient` does not cache responses client-side.

---

## MCP (Model Context Protocol) Integration

The API exposes a standards-compliant **Streamable HTTP JSON-RPC 2.0** MCP endpoint at `POST /mcp` (protocol version `2025-03-26`, supporting `initialize`, `ping`, `tools/list`, `tools/call`, notifications returning HTTP `202`, and JSON-RPC batching), as well as legacy REST shortcuts (`GET /mcp/tools`, `POST /mcp/call/{tool_name}`).

### Using Streamable HTTP JSON-RPC 2.0

```bash
# 1. List available tools
curl -X POST http://localhost:8000/mcp \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'

# 2. Call a tool
curl -X POST http://localhost:8000/mcp \
  -H "Content-Type: application/json" \
  -d '{
    "jsonrpc": "2.0",
    "id": 2,
    "method": "tools/call",
    "params": {
      "name": "get_area_snapshot",
      "arguments": {
        "municipality_codes": "13103,13113",
        "year_min": 2023
      }
    }
  }'
```

### Legacy REST Shortcuts

```bash
curl http://localhost:8000/mcp/tools

curl -X POST http://localhost:8000/mcp/call/search_transactions \
  -H "Content-Type: application/json" \
  -d '{
    "prefecture_code": "13",
    "property_types": "Pre-owned Condominiums, etc.",
    "price_max": 50000000,
    "limit": 10
  }'
```

### Available MCP Tools (13)

1. **`search_transactions`** — Search Japanese real estate transactions with flexible filters
2. **`get_price_trends`** — Get historical price trends (time series) for a location
3. **`get_district_prices`** — Get median prices by district, ranked highest to lowest
4. **`get_median_price`** — Get overall median and average prices for a location
5. **`get_area_snapshot`** — One-stop p25/p50/p75/p90 snapshot for 1–3 municipalities (segments, condo size bands, top districts)
6. **`estimate_property_value`** — Estimate market value (p25/p50/p75) from comparable sales and optionally evaluate a listing price
7. **`list_prefectures`** — List all Japanese prefectures with codes
8. **`list_municipalities`** — List cities/wards for a prefecture
9. **`list_districts`** — List districts/chome for comma-separated municipality codes
10. **`list_property_types`** — List all available property type labels
11. **`list_structures`** — List all building structure labels
12. **`list_floor_plans`** — List all floor plan labels
13. **`get_statistics`** — Get overall database statistics (total records, date range, prefectures covered)

### Python MCP & API Example

```python
import json
import httpx
from api_client import APIClient

# Option A: Call MCP JSON-RPC 2.0 directly
resp = httpx.post(
    "http://localhost:8000/mcp",
    json={
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "estimate_property_value",
            "arguments": {
                "municipality_code": "13103",
                "area_m2": 65,
                "building_year": 2015,
                "listing_price": 95000000,
            },
        },
    },
    timeout=30.0,
)
payload = resp.json()["result"]["content"][0]["text"]
print(json.dumps(json.loads(payload), indent=2))

# Option B: Use the Python APIClient
client = APIClient("http://localhost:8000")
stats = client.get_stats_summary()
print(f"Database: {stats['total_records']:,} transactions ({stats['earliest_year']}–{stats['latest_year']})")
```

---

## Data Management

### DuckDB Storage: build, validate, swap

All data lives in `./data/mlit.duckdb` (bind-mounted into `/app/data/mlit.duckdb`). The running `japan-realestate-api` container opens it read-only, and the file is only ever replaced by an atomic `mv` while the API keeps running; the next query reconnects to the new file, so a swap has no user-visible downtime.

`./dbutils/run_monthly_ingest.sh` (default mode `--incremental`) does the whole cycle:

1. **Lock** — exclusive `flock` on `data/.ingest.lock` (exit 1 if another run holds it).
2. **Preflight** — requires free space on `data/` of at least 3× the live file size (exit 2).
3. **Backup** — copies live `data/mlit.duckdb` to `data/backups/mlit-YYYYMMDDTHHMMSSZ.duckdb` (written as `*.partial`, then renamed). Keeps the newest **3** backups.
4. **Build** — copies that backup to `data/mlit.build.duckdb` and runs the ingest against it (`--db-path /app/data/mlit.build.duckdb`). The API stays **up** for the whole build. At the end of the run the build's `transactions` table is rewritten sorted by `(prefecture_code, municipality_code, transaction_year, transaction_quarter, id)` so row-group zonemaps can prune filters (skipped for `--refresh-fx-only`; needs ~2× the DB size in free space).
5. **Validate** — `ingest_data.py --validate build --baseline backup` (exit 3): row count must be ≥ 98% of the baseline; `COUNT(*)` must equal `COUNT(DISTINCT source_hash)`; every `mv_*` table present and non-empty; `mv_db_summary.total_records` must equal the `transactions` count; `fx_rates` must not shrink; each baseline year outside the replaced/revised quarters must stay within 2% of its baseline count; `metadata.last_ingest_at` newer than the baseline's; and `MAX(transaction_year)` not older.
6. **Swap** — refuses if `mlit.build.duckdb.wal` exists, removes stale wal/tmp files, then atomically `mv`s the build over `mlit.duckdb` as a plain rename. The API is never stopped and there is no downtime: in-flight readers finish on the unlinked old inode, and the next query notices the new `(st_ino, st_mtime_ns)` and reconnects. The reconnect has to drop the module's connection reference and count on garbage collection first — DuckDB's Python instance cache hands back the still-alive old instance (verified 2026-12-18 under load with duckdb 1.5.6: the API kept serving the unlinked file after a plain `mv`) until the last reference is gone.
7. **Health gate** — polls `/health` plus the DB-backed `/stats/summary` (30 tries, 2 s apart), and requires `total_records` to match the build's `mv_db_summary.total_records` read before the swap (so an API still serving an old instance can never pass). On failure it rolls back automatically (copy the backup over `mlit.duckdb` while the API keeps running, then gate again; the API is restarted only if that gate still fails, and the local endpoint is probed as a last resort) and exits 4; a failed rollback exits 5. If the configured `INGEST_HEALTH_URL` is itself unreachable, the rollback gate falls back to the default local endpoint so a healthy restore is not misreported as a failed rollback.

Because every wrapper run builds a side file, `--refresh-views` and `--refresh-fx-only` also go through build/validate/swap. A failed run never swaps: live data stays as it was, and the run is retried next month. Incremental runs replace the last two quarters per prefecture (delete-then-insert), so MLIT revisions are applied rather than duplicated.

Exit codes: `0` ok · `1` lock held · `2` preflight/backup/build failure (includes an ingest exit 3) · `3` validation failed · `4` swap health gate failed (rolled back) · `5` rollback failed · `6` swap gate could not determine the expected `total_records` (nothing was swapped).

### Getting an MLIT API Key

Apply for a free MLIT API key at: https://www.reinfolib.mlit.go.jp/api/request/

Once approved, set `MLIT_API_KEY` in your `.env` file (or environment) before running ingestion.

### Ingestion Commands

```bash
# Wrapper (defaults to --incremental); builds a side file, validates, swaps it in
./dbutils/run_monthly_ingest.sh
./dbutils/run_monthly_ingest.sh --incremental --lookback-quarters 3
./dbutils/run_monthly_ingest.sh --full              # manual backfill
./dbutils/run_monthly_ingest.sh --refresh-views
```

Direct `dbutils/ingest_data.py` CLI flags (in-place semantics, no build/swap — stop the API first):

- `--incremental` — Replace the latest quarter(s) per prefecture + FX rate refresh + `mv_*` rebuild
- `--lookback-quarters N` — With `--incremental`: how many quarters back to replace (default 2, min 1)
- `--full` — Full historical import (2005–present), FX rate refresh, and `mv_*` rebuild
- `--recent-years N` — Re-import only the most recent `N` years + FX rate refresh + `mv_*` rebuild
- `--year YYYY [--prefecture CODE] [--quarter 1-4]` — Import a specific year/prefecture/quarter
- `--refresh-fx-only` — Refresh FX rates only (no `MLIT_API_KEY` required)
- `--refresh-views` — Rebuild `mv_*` summary tables and checkpoint (no `MLIT_API_KEY` required)
- `--db-path PATH` — Target DuckDB file path (defaults to `DUCKDB_PATH`)
- `--validate BUILD --baseline BACKUP` — Validate a built file against a backup (no API key needed)

`dbutils/` is `COPY`'d into the image (not bind-mounted), so after **any** edit to `ingest_data.py` run:

```bash
docker compose build api
```

### Automated Monthly Updates

MLIT publishes new transaction data quarterly (late April, July, October, January) and occasionally revises historical records. Schedule `./dbutils/run_monthly_ingest.sh` via cron (note `\%` escaping in crontab):

```bash
mkdir -p /home/anil/japan-realestate/logs
crontab -e
```

```cron
0 3 1 * * /home/anil/japan-realestate/dbutils/run_monthly_ingest.sh --incremental > /home/anil/japan-realestate/logs/ingest-$(date +\%Y\%m\%d).log 2>&1
```

Every run appends one line to `logs/ingest-status.log`:

```text
2026-12-17T16:10:04Z SUCCESS status=success mode="--incremental" rc=0 duration=312s
```

Exit codes are listed in the storage section above. Run `--full` manually for backfills; the monthly cron line stays `--incremental`.

#### Optional webhook alerts

Set `INGEST_WEBHOOK_URL` in `.env` (or the environment) to get a POST on **both** success and failure — suitable for a dead-man's-switch such as healthchecks.io:

```bash
INGEST_WEBHOOK_URL=https://hc-ping.com/xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
```

Payload:

```json
{"event": "japan-realestate-ingest", "status": "success|failure", "message": "..."}
```

A failing webhook never changes the script's exit code.

#### Restoring a backup

With the API stopped, copy a backup over the live file:

```bash
docker compose stop api
cp data/backups/mlit-20261217T031500Z.duckdb data/mlit.restore.duckdb
mv -f data/mlit.restore.duckdb data/mlit.duckdb
rm -rf data/mlit.duckdb.wal data/mlit.duckdb.tmp
docker compose start api
```

The old `backups/backup_20260125.sql` (2 GB Postgres dump) is no longer used by this pipeline and can be deleted by the user.

Verify data after ingestion:

```bash
curl http://localhost:8000/stats/summary
```

### Useful Commands

```bash
# View API logs
docker compose logs -f api

# Check API logs for errors
docker compose logs api | grep -i error

# Rebuild and restart after ANY code change (Python or web/ edits)
docker compose up -d --build

# Restart container without rebuilding (only when no code changed)
docker compose restart api

# Stop container (data remains in ./data/mlit.duckdb on the host)
docker compose down
```

---

## Rate Limiting & Production Reverse Proxy

The public API uses **IP-based rate limiting** (no authentication required):

| Setting | Value |
|---------|-------|
| Requests per minute | 100 per IP |
| Window | 1 minute |
| Status code when exceeded | 429 (`Too Many Requests`) |
| Response headers | `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` |
| Exempt paths | `/health`, `/v2`, `/v2/*` (note: `/dashboard/*` API calls count toward the limit) |

### nginx Configuration for Production

```nginx
server {
    listen 443 ssl;
    server_name api.example.com;

    ssl_certificate /path/to/cert.pem;
    ssl_certificate_key /path/to/key.pem;

    # Optional edge rate limit per IP: 100 req/min with burst up to 200
    limit_req_zone $binary_remote_addr zone=api_limit:10m rate=100r/m;
    limit_req zone=api_limit burst=200 nodelay;

    # Security headers
    add_header X-Content-Type-Options "nosniff" always;
    add_header X-Frame-Options "DENY" always;
    add_header Strict-Transport-Security "max-age=31536000" always;

    # Match --root-path /japan-realestate/api in docker-compose.yml
    # (or remove --root-path from docker-compose.yml if proxying at `location /`)
    location /japan-realestate/api/ {
        proxy_pass http://127.0.0.1:8000/;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $remote_addr;
    }
}
```

- **Proxy IP trust (`TRUSTED_PROXY_IPS`)**: Accepts comma-separated exact IPs or CIDRs (e.g., `127.0.0.1,::1,172.16.0.0/12`, already set in `docker-compose.yml`). `resolve_client_ip()` only honors `X-Forwarded-For` / `X-Real-IP` when the immediate peer is in `TRUSTED_PROXY_IPS`, and walks `X-Forwarded-For` **right-to-left** skipping trusted proxy CIDRs so spoofed leading client headers cannot evade rate limits.
- **Overwrite `X-Forwarded-For`**: Have nginx overwrite `X-Forwarded-For` with `$remote_addr` rather than appending (`$proxy_add_x_forwarded_for`). If a load balancer or CDN sits in front of nginx, restore the real client IP in nginx (`set_real_ip_from <lb_cidr>;`, `real_ip_header X-Forwarded-For;`, `real_ip_recursive on;`).
- **CORS**: `CORS_ORIGINS` defaults to `*` for the public no-credentials API; set comma-separated origins to restrict browser access.
- **Health vs. Data**: `/health` only confirms the API and DuckDB connection are up. Check `/stats/summary` to verify transaction data is loaded.

---

## System Architecture

### Component Diagram

```
┌─────────────────────────────────────────────────────────────┐
│                        Clients                              │
├────────────┬──────────────────────┬────────────────────────┤
│  Browser   │      AI Agents       │    Python / HTTP       │
│ (/v2/ SPA) │  (MCP Streamable     │    (APIClient / curl)  │
│            │   HTTP JSON-RPC)     │                        │
└─────┬──────┴──────────┬───────────┴────────────┬───────────┘
      │                 │                        │
      └─────────────────┼────────────────────────┘
                        ▼
      ┌───────────────────────────────────────────────────────┐
      │     japan-realestate-api (Single Container :8000)     │
      │  FastAPI (api.py) + Dashboard API (dashboard_api.py)  │
      │  MCP (mcp_server.py) + Rate Limit (api_security.py)   │
      │  Static SPA (web/ + assets/) + Snapshots & DB (db.py) │
      └─────────────────────────┬─────────────────────────────┘
                                │ read-only
                                ▼
      ┌───────────────────────────────────────────────────────┐
      │         Embedded DuckDB (./data/mlit.duckdb)          │
      │   Base tables + precomputed mv_* summary tables       │
      │   (Updated offline via dbutils/run_monthly_ingest.sh) │
      └───────────────────────────────────────────────────────┘
```

### Technology Stack

```
Frontend (served at /v2/)
├── Vanilla JS (ES modules) + HTML/CSS (web/)
└── Apache ECharts + GeoJSON maps (web/vendor/, assets/)

API & MCP Layer (single FastAPI process)
├── FastAPI + uvicorn + Pydantic
├── Dashboard JSON router (dashboard_api.py)
├── MCP JSON-RPC 2.0 handler (mcp_server.py)
└── IP rate limiting & trusted proxy resolution (api_security.py)

Database & Ingestion
├── DuckDB (embedded read-only in API, data/mlit.duckdb)
└── Offline MLIT + FX ingestion pipeline (dbutils/ingest_data.py, run_monthly_ingest.sh)

Container
└── Docker Compose (single api service)
```

---

## Development

### Adding API Endpoints

1. Add the route handler to `api.py` (or `dashboard_api.py` for dashboard-only endpoints)
2. Use `run_query()` with DuckDB `?` positional placeholders
3. Define parameters with FastAPI/Pydantic type hints
4. Add a corresponding method to `api_client.py`

Example:
```python
@app.get("/custom-endpoint")
def get_custom_data(prefecture_code: str, limit: int = 50):
    query = "SELECT ... WHERE prefecture_code = ? LIMIT ?"
    return run_query(query, (prefecture_code, limit))
```

### Verification & Tests

```bash
# Health and database summary check
curl http://localhost:8000/health
curl http://localhost:8000/stats/summary

# Test via Python client
python -c "from api_client import APIClient; print(APIClient().get_stats_summary())"

# Run unit tests (monkeypatched DB)
python -m pytest test_area_snapshot.py -v

# Dependency audit + lock resolution (run after any requirements bump)
python -m pip_audit -r requirements-api.lock      # pip install pip-audit first
pip install --dry-run -r requirements-api.lock    # proves the pins still resolve
```

Runtime dependencies are pinned exactly in `requirements-api.lock` (installed by
the Dockerfile); `requirements-api.txt` keeps the allowed version ranges and is
the place to change a bound deliberately. DuckDB pins matter most — a minor
upgrade can change the on-disk format and make the `backups/` copies unreadable
for a rollback.

### Development Workflow

1. Edit `api.py`, `dashboard_api.py`, or `web/`
2. Run locally with auto-reload for Python changes:
   ```bash
   export DUCKDB_PATH="./data/mlit.duckdb"
   uvicorn api:app --reload --port 8000
   ```
3. Verify endpoints in http://localhost:8000/docs and UI at http://localhost:8000/v2/
4. Rebuild the Docker image before deploying: `docker compose up -d --build`

---

## Japanese Real Estate Terms

| Term | Meaning |
|------|---------|
| **Tsubo** (坪) | Traditional area unit. 1 tsubo ≈ 3.31 m² |
| **LDK** | L=Living, D=Dining, K=Kitchen. Example: 2LDK = 2 bedrooms + LDK |
| **Mansion** (マンション) | Concrete apartment/condo building (not a large house) |
| **Chome** (丁目) | District subdivision, like a block number |
| **RC/SRC** | Reinforced Concrete / Steel Reinforced Concrete |

---

## Data Source

This service uses the MLIT Real Estate Information Library API. The accuracy, completeness, and timeliness of the data is not guaranteed.

このサービスは、国土交通省不動産情報ライブラリのAPI機能を使用していますが、提供情報の最新性、正確性、完全性等が保証されたものではありません。

---

## License

MIT

## Contributing

An example instance of this project is hosted at https://anil.diwi.org/japan-realestate/

Issues and pull requests welcome. For issues:
1. Check logs: `docker compose logs -f api`
2. Verify database stats: `curl http://localhost:8000/stats/summary`
3. Test API health: `curl http://localhost:8000/health`
4. See GitHub issues: https://github.com/AnilDaoud/japan-realestate/issues
