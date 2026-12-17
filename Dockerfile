# Multi-target Dockerfile for Japan Real Estate Analytics
FROM python:3.11-slim AS base

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

ARG APP_UID=1010
ARG APP_GID=1010

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g ${APP_GID} appuser \
    && useradd -u ${APP_UID} -g ${APP_GID} --create-home --shell /bin/bash appuser

# -----------------------------------------------------------------------------
# API target (lightweight FastAPI + MCP backend)
# -----------------------------------------------------------------------------
FROM base AS api

COPY requirements-api.txt .
RUN pip install --no-cache-dir -r requirements-api.txt

COPY api.py api_security.py dashboard_api.py db.py mcp_server.py snapshot_utils.py api-docs.html ./
COPY web/ ./web/
COPY assets/ ./assets/
COPY dbutils/ ./dbutils/
RUN chown -R appuser:appuser /app
USER appuser

EXPOSE 8000
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000"]

# -----------------------------------------------------------------------------
# App target (Streamlit dashboard + ingestion CLI)
# -----------------------------------------------------------------------------
FROM base AS app

COPY requirements-app.txt .
RUN pip install --no-cache-dir -r requirements-app.txt

COPY app.py snapshot_utils.py api_client.py ./
COPY dashboard/ ./dashboard/
COPY assets/ ./assets/
COPY dbutils/ ./dbutils/
RUN chown -R appuser:appuser /app
USER appuser

EXPOSE 9001
CMD ["streamlit", "run", "app.py", "--server.port=9001", "--server.address=0.0.0.0"]
