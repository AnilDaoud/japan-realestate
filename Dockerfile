# Japan Real Estate Analytics API image (FastAPI + DuckDB; also runs dbutils ingestion)
FROM python:3.11-slim AS api

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

ARG APP_UID=1010
ARG APP_GID=1010

RUN groupadd -g ${APP_GID} appuser \
    && useradd -u ${APP_UID} -g ${APP_GID} --create-home --shell /bin/bash appuser

# Install from the exact-pinned lock (requirements-api.lock), not the open ranges
# in requirements-api.txt: a DuckDB minor upgrade can change the on-disk format
# and make existing backups unreadable for a rollback. Bump deliberately, then
# verify with `pip install --dry-run -r requirements-api.lock` and `pip-audit`.
COPY requirements-api.txt requirements-api.lock ./
RUN pip install --no-cache-dir -r requirements-api.lock

COPY api.py api_security.py dashboard_api.py db.py http_cache.py mcp_server.py snapshot_utils.py ./
COPY web/ ./web/
COPY assets/ ./assets/
COPY dbutils/ ./dbutils/
RUN chown -R appuser:appuser /app
USER appuser

EXPOSE 8000
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000"]
