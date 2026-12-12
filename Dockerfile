FROM python:3.12-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.7.13 /uv /uvx /bin/

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv

COPY pyproject.toml uv.lock ./
COPY src/ ./src/
COPY config/ ./config/
RUN uv sync --frozen --no-dev --no-install-project
RUN uv sync --frozen --no-dev

FROM python:3.12-slim AS runtime

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DARK_STORE_DB_PATH=/data/dark_store.sqlite3 \
    DARK_STORE_CONFIG_DIR=/app/config \
    DARK_STORE_EXPORT_DIR=/data/exports \
    DARK_STORE_STATIC_DIR=/app/src/dark_store_sim/web \
    DARK_STORE_EXPORT_MAX_ROWS_PER_CHUNK=10000

WORKDIR /app
RUN groupadd --system --gid 10001 darkstore \
    && useradd --system --uid 10001 --gid darkstore --home-dir /app darkstore \
    && mkdir -p /data/exports \
    && chown -R darkstore:darkstore /data /app

COPY --from=builder --chown=darkstore:darkstore /opt/venv /opt/venv
COPY --from=builder --chown=darkstore:darkstore /app/src /app/src
COPY --from=builder --chown=darkstore:darkstore /app/config /app/config

USER darkstore
VOLUME ["/data"]
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=3)"]

CMD ["uvicorn", "dark_store_sim.api.app:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
