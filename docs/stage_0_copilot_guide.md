# Stage 0: Windows PowerShell & Copilot CLI Execution Guide

Since you are working natively on **Windows (PowerShell / Windows Terminal)** without WSL, use this guide to set up your local Windows workspace and execute **Stage 0** cleanly via **GitHub Copilot CLI** while minimizing AI credit usage.

## 1. Quick Pre-Flight Check in Windows PowerShell

Open **PowerShell** in your Windows repo folder (e.g., `cd C:\Users\<YourUser>\projects\dark-store-sim`) and run:

```powershell
# 1. Confirm you are on your Stage 0 branch and plan file is present
git status -sb
Get-ChildItem docs/dark_store_sim_plan.md

# 2. Verify Python 3.12+ and uv on Windows
py -3.12 --version
if (-not (Get-Command uv -ErrorAction SilentlyContinue)) {
    powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
}
uv --version
```

> **Windows Line-Ending & Path Tip:** Keep `.gitattributes` or `git config core.autocrlf true` on Windows so LF/CRLF differences don't create noisy diffs in `ruff` or `git status`.

## 2. Stage 0 Plan (Strict Scope — Zero Application Refactoring Yet)

**Goal:** Establish the Python 3.12 package scaffold on native Windows, consolidate the conflicting config files into a single source of truth, create `DECISIONS.md`, capture baseline formula/distributional reference metrics without executing `dark_store_sim.py`'s import-time side effects, and pass `ruff`, `mypy`, and `pytest`.

### Exact Deliverables for Stage 0

1. **`DECISIONS.md`**: Logs:
   * Replacing Streamlit and Supabase/Postgres runtime dependency with FastAPI + on-disk WAL SQLite + thin static HTML/CSS/JS `fetch` dashboard.
   * Consolidating configuration: `config/store_config.yaml` is the single source of truth for grid dimensions (`rows`, `cols`), last-row cooler rule (`num_rows - 1` / `special_skus`), timing, inventory, restocking, and weighted basket/SKU generator parameters; `config/ranking_policy.json` holds only ETC weights and `backlog_threshold_seconds` (removing dead `layout` and `cooler_rows` keys).
   * Standardizing on Python 3.12 across `pyproject.toml`, Docker, and CI, with native Windows PowerShell local development support.
   * Committing to GCP Option A (Always-Free `e2-micro` VM in `us-central1`/`us-west1`/`us-east1` with persistent disk for SQLite WAL).
   * Recording the 6-step Issue SOP.
2. **`pyproject.toml`**: Python `>=3.12` project using `hatchling` (`src/dark_store_sim` layout), core dependencies (`fastapi`, `uvicorn[standard]`, `pydantic>=2.7`, `pydantic-settings>=2.2`, `sqlalchemy>=2.0`, `pyyaml`), optional `[project.optional-dependencies] export = ["pyarrow>=16.0"]`, dev dependencies (`pytest`, `ruff`, `mypy`, `types-PyYAML`), plus `[tool.ruff]` and `[tool.mypy]` strict configs.
3. **`config/store_config.yaml` & `config/ranking_policy.json`**: Clean, conflict-free configuration files matching legacy parameter names/defaults plus weighted order generator defaults.
4. **Minimal Package Skeleton**: Empty `__init__.py` files under `src/dark_store_sim/`, `src/dark_store_sim/engine/`, `src/dark_store_sim/warehouse/`, and `src/dark_store_sim/api/` so `mypy src` and `pytest` succeed immediately.
5. **`tests/fixtures/baseline_metrics.json` & `tests/test_stage0_configs.py`**:
   * Smoke tests validating both config files load cleanly using `pathlib.Path` (cross-platform Windows/Linux safe), have no conflicting grid/cooler definitions, and contain valid positive numeric parameters.
   * Baseline fixture recording reference ETC & Manhattan travel-cost calculations plus legacy distributional reference bounds—without importing `legacy/dark_store_sim.py` (avoiding its import-time `st.secrets` and DB `create_all()` side effects).

### Token-Saving Rules for Copilot CLI

* **Never let Copilot CLI read the full `legacy/dark_store_sim.py` (~2,600 lines):** Restrict inspection strictly to lines `1–120` and `legacy/store_config.yaml` / `legacy/ranking_policy.json`.
* **Do NOT modify or import `legacy/dark_store_sim.py`:** Keep it untouched as a reference until Stage 3 replaces it.
* **Single-turn execution:** Let Copilot CLI create all Stage 0 files and run the Windows verification command (`uv sync --extra dev; uv run ruff check .; uv run mypy src; uv run pytest`) in one session.

## 3. Concise Copilot CLI Command / Prompt

Launch Copilot CLI inside your Windows repo root (`copilot` or `gh copilot` in PowerShell) and paste this exact prompt:

```text
We are running on native Windows PowerShell (not WSL). Read `docs/dark_store_sim_plan.md` (Sections 1, 2.2, 5, and 6 — Stage 0 only). Do NOT read all of `legacy/dark_store_sim.py`; inspect at most lines 1–120 of `legacy/dark_store_sim.py` and `legacy/store_config.yaml` / `legacy/ranking_policy.json` to match parameter names and defaults.

Execute ONLY Stage 0 in a single clean pass without modifying `legacy/dark_store_sim.py`:
1. Create `DECISIONS.md` logging the Stage 0 architectural, config-consolidation, Python 3.12, Windows native dev workflow, and GCP Option A (`e2-micro` VM) decisions from `docs/dark_store_sim_plan.md`, plus the 6-step Issue SOP.
2. Create `pyproject.toml` for Python `>=3.12` (`src/dark_store_sim` layout with `hatchling`), dependencies (`fastapi`, `uvicorn[standard]`, `pydantic>=2.7`, `pydantic-settings>=2.2`, `sqlalchemy>=2.0`, `pyyaml`), optional `export = ["pyarrow>=16.0"]`, dev dependencies (`pytest`, `ruff`, `mypy`, `types-PyYAML`), and `[tool.ruff]` + `[tool.mypy]` strict configs.
3. Create `config/store_config.yaml` (single source of truth for grid rows/cols, last-row cooler rule, `special_skus`, timing, inventory, restocking, and weighted basket/SKU generator defaults) and `config/ranking_policy.json` (only ETC weights and `backlog_threshold_seconds`—omit dead `layout` and `cooler_rows` keys). Use cross-platform `pathlib.Path` everywhere.
4. Create minimal `__init__.py` markers under `src/dark_store_sim/`, `src/dark_store_sim/engine/`, `src/dark_store_sim/warehouse/`, and `src/dark_store_sim/api/`.
5. Create `tests/fixtures/baseline_metrics.json` (reference ETC & Manhattan travel-cost baseline values and legacy distributional reference bounds) and `tests/test_stage0_configs.py` validating config loading, absence of conflicting layout/cooler keys, and baseline formula checks—without importing `dark_store_sim.py`.
6. Run `uv sync --extra dev; uv run ruff check .; uv run mypy src; uv run pytest` in PowerShell and fix any issues so all checks exit 0.
```

## 4. Post-Run Verification & Commit in PowerShell

Once Copilot CLI finishes cleanly, verify and commit Stage 0 in PowerShell:

```powershell
git status
git add DECISIONS.md pyproject.toml config/ src/ tests/
git commit -m "chore(stage-0): scaffold package, consolidate configs, add baseline tests"
```