# Stage 4: Docker, CI/CD & GCP Free Tier (`e2-micro` VM) Deployment Guide

Stage 3 completed the discrete-event engine, bounded runner, FastAPI REST API, and static HTML/CSS/JS `fetch` dashboard (`23 passed`, `ruff` and `mypy` green).

**Stage 4** packages the application into a memory-hardened production container (`python:3.12-slim`), adds `docker-compose.yml` + Caddy reverse proxy, configures GitHub Actions CI/CD, adds the GCP `e2-micro` bootstrap script, and verifies local container/smoke readiness before cloud rollout.

## 1. Stage 4 Deliverables & Guardrails

1. **Ensure `pyproject.toml` Package Data Includes `web/` Static Assets:**
   * Verify `[tool.hatch.build.targets.wheel]` includes `src/dark_store_sim` (including `src/dark_store_sim/web/index.html`, `styles.css`, `app.js`) and `config/` is copied cleanly into the Docker image so `/app/config` and `/app/src/dark_store_sim/web` resolve reliably inside the container.
2. **`Dockerfile` (Multi-Stage `python:3.12-slim`):**
   * **Builder stage:** Installs `uv`, copies `pyproject.toml` and `uv.lock` (plus `src/`), and installs production dependencies (`--no-dev`, optionally `--extra export` if image size stays well under 512 MB runtime footprint) into `/app/.venv`.
   * **Runtime stage (`python:3.12-slim`):**
     * Creates a non-root user (`appuser`, UID 1000) and writable `/data` directory (`DB_PATH=/data/dark_store.db`, `EXPORT_DIR=/data/exports`).
     * Copies `/app/.venv`, `src/`, and `config/` from builder.
     * Sets `PYTHONUNBUFFERED=1`, `PYTHONDONTWRITEBYTECODE=1`, `PATH="/app/.venv/bin:$PATH"`, `DARK_STORE_DB_PATH=/data/dark_store.db`, `DARK_STORE_CONFIG_DIR=/app/config`, `DARK_STORE_EXPORT_DIR=/data/exports`, and `DARK_STORE_STATIC_DIR=/app/src/dark_store_sim/web`.
     * Runs Uvicorn with single worker (`uvicorn dark_store_sim.api.app:app --host 0.0.0.0 --port 8000 --workers 1`) to protect single-process simulation state and keep RAM well under 512 MB.
     * Defines `HEALTHCHECK` calling Python `urllib.request.urlopen("http://127.0.0.1:8000/health")` (no extra `curl` package needed in slim image).
3. **`.dockerignore`:**
   * Excludes `.git`, `.venv`, `.mypy_cache`, `.pytest_cache`, `.ruff_cache`, `legacy/`, `docs/`, `tests/`, `*.db*`, and `exports/` so Docker build context is tiny and fast.
4. **`docker-compose.yml`:**
   * **`dark-store-sim` service:**
     * Builds from `.` (or uses `${IMAGE_REF:-dark-store-sim:latest}`), sets `restart: unless-stopped`, binds strictly to `127.0.0.1:8000:8000` (never exposed directly to the public internet), mounts named volume `sim_data:/data`, and sets `mem_limit: 512m` (appropriate for a 1 GB RAM `e2-micro` VM with 2 GB swap).
   * **`caddy` service (`caddy:2-alpine`):**
     * Binds `80:80` and `443:443`, mounts `./deploy/Caddyfile:/etc/caddy/Caddyfile:ro`, `caddy_data:/data`, `caddy_config:/config`, sets `mem_limit: 128m`, and reverse-proxies traffic to `dark-store-sim:8000`.
5. **`deploy/Caddyfile` & `deploy/vm-bootstrap.sh`:**
   * **`deploy/Caddyfile`:** Defaults to `:80` (works immediately on raw VM IP without failing ACME certificate issuance before a domain is attached) with clear commented instructions to replace `:80` with `your-domain.example.com` for automatic HTTPS, security headers (`X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy`), and `reverse_proxy dark-store-sim:8000`.
   * **`deploy/vm-bootstrap.sh`:** Idempotent Ubuntu/Debian setup script for GCP Always-Free `e2-micro` (`us-west1`, `us-central1`, or `us-east1`):
     * Configures a **2 GB swapfile** (`/swapfile`, `vm.swappiness=10`) so 1 GB RAM never OOMs during Docker pulls or SQLite flushes.
     * Installs Docker Engine + Docker Compose plugin, creates `/opt/dark-store-sim` and `/data` directories, and configures UFW (`22`, `80`, `443` only).
6. **GitHub Actions CI/CD (`.github/workflows/ci.yml` & `.github/workflows/deploy.yml`):**
   * **`ci.yml`:** Triggers on `push` and `pull_request` to `main`; sets up Python 3.12 + `uv`, runs `uv sync --extra dev`, `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy src`, and `uv run pytest`.
   * **`deploy.yml`:** Triggers on `push` to `main` (or `workflow_dispatch`); runs CI checks, builds & pushes Docker image to `ghcr.io/${{ github.repository }}:latest` and `:${{ github.sha }}` (keeping heavy Docker builds off the 1 GB `e2-micro` VM), and optionally deploys via SSH (`appleboy/ssh-action` or standard SSH) when `VM_HOST`, `VM_USER`, and `VM_SSH_KEY` secrets are configured.
7. **Deployment Runbook (`docs/deployment_gcp_e2_micro.md`) & `DECISIONS.md` Final Entry:**
   * Step-by-step GCP Console / `gcloud` commands for provisioning the `e2-micro` VM (`pd-standard` <= 30 GB, eligible US region), setting a **$0 / $1 GCP Billing Alert**, verifying external IPv4 charges in the Billing Console, running smoke checks, and executing a 1-command image-tag rollback.

## 2. Concise Copilot CLI Prompt (Copy & Paste)

```text
We are on native Windows PowerShell. Read `docs/dark_store_sim_plan.md` (Section 7 — Step 4), `pyproject.toml`, and `src/dark_store_sim/settings.py`. Do NOT read or modify `legacy/dark_store_sim.py`.

Implement ONLY Stage 4 in a single clean pass:
1. Create `.dockerignore` excluding `.git`, `.venv`, caches, `legacy/`, `docs/`, `tests/`, `*.db*`, and `exports/`.
2. Create a multi-stage `Dockerfile` based on `python:3.12-slim` using `uv` to install dependencies cleanly, copying `src/` (including `src/dark_store_sim/web/`) and `config/`, running as a non-root user with `/data` volume permissions, `DARK_STORE_*` env vars pointing to `/data` and `/app/...`, `uvicorn dark_store_sim.api.app:app --host 0.0.0.0 --port 8000 --workers 1`, and a Python `urllib.request` `HEALTHCHECK` on `/health`.
3. Create `docker-compose.yml` defining `dark-store-sim` (bound to `127.0.0.1:8000:8000`, `mem_limit: 512m`, persistent `sim_data:/data` volume) and `caddy` (`caddy:2-alpine`, ports `80:80` and `443:443`, `mem_limit: 128m`, mounting `./deploy/Caddyfile`).
4. Create `deploy/Caddyfile` (default `:80` reverse proxy to `dark-store-sim:8000` with security headers and domain HTTPS instructions) and `deploy/vm-bootstrap.sh` (idempotent Debian/Ubuntu setup creating a 2 GB swapfile, installing Docker + Compose plugin, and configuring UFW for ports 22, 80, 443).
5. Create `.github/workflows/ci.yml` (`ruff check`, `ruff format --check`, `mypy src`, `pytest` on Python 3.12 with `uv`) and `.github/workflows/deploy.yml` (builds/pushes image to GHCR and deploys via SSH when VM secrets are set).
6. Create `docs/deployment_gcp_e2_micro.md` with exact GCP Always-Free `e2-micro` provisioning steps (`us-west1`/`us-central1`/`us-east1`, `pd-standard` <= 30 GB), GCP Billing Console IPv4 & budget alert checks, smoke test commands, and rollback instructions; append a Stage 4 completion entry to `DECISIONS.md`.
7. Run `uv run ruff check .; uv run ruff format --check .; uv run mypy src; uv run pytest` in PowerShell (fixing any formatting issues with `uv run ruff format .` if needed) so all checks exit 0.
```

## 3. Local Smoke Verification & Commit in PowerShell

Once Copilot CLI finishes Stage 4:

```powershell
# 1. Start the FastAPI server briefly on Windows to verify the live dashboard + API end-to-end
uv run uvicorn dark_store_sim.api.app:app --host 127.0.0.1 --port 8000
# Open http://127.0.0.1:8000 in your browser, test Start -> Step -> Slotting -> Heatmaps, then Ctrl+C

# 2. (Optional, if Docker Desktop is installed on Windows) Validate compose & image build
docker compose config
docker build -t dark-store-sim:local .

# 3. Commit Stage 4
git status
git add .dockerignore Dockerfile docker-compose.yml deploy/ .github/ docs/ DECISIONS.md
git commit -m "feat(stage-4): add Docker, Caddy, CI/CD, and GCP e2-micro deployment setup"
```