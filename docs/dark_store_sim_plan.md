# Dark Store Simulation — Complete Codebase Analysis, Refactoring & GCP Deployment Plan

## 1. Current Repository Baseline & Local Environment

Your working repository (`dark-store-sim`, developed locally on **native Windows PowerShell** without WSL and deployed to a Linux **GCP `e2-micro` VM**) currently contains:

* `dark_store_sim.py` (~113.5 KB monolith containing simulation domain logic, SQLite/PostgreSQL persistence, heuristic ETC ranking, Golden Zone slotting, spatial heatmaps, and Streamlit UI).
* `store_config.yaml` and `ranking_policy.json` (currently sitting at repo root with conflicting layout/cooler definitions that will be consolidated into `config/`).
* `order_rank_methodology.md`, `README.md`, `requirements.txt`, `.devcontainer/`, `.gitignore`, and `.git/`.
* `stage_0_copilot_guide.md` (Windows PowerShell + Copilot CLI execution guide for Stage 0).

### Core Architectural Commitments

1. **No Streamlit in Core, Warehouse, API, or Frontend:** All simulation state, heuristics, slotting, persistence, and API endpoints run in a standalone Python package (`dark_store_sim`) exposed via **FastAPI**, with a **thin static frontend (`index.html`, `styles.css`, `app.js`)** using browser `fetch`, CSS Grid/Flexbox, and lightweight inline SVG / HTML5 Canvas (zero external build step or heavy chart libraries).
2. **Cross-Platform Path & File Handling (Windows Dev -> Linux Prod):** All file paths (`DB_PATH`, `CONFIG_DIR`, `EXPORT_DIR`, `STATIC_DIR`) use `pathlib.Path` with explicit `encoding="utf-8"` on text/JSON/YAML I/O so local Windows PowerShell development and Linux Docker/VM deployment behave identically.
3. **On-Disk SQLite in WAL Mode + Batched I/O + Storage Compaction:** State and analytical records persist to an on-disk SQLite database using Write-Ahead Logging (`WAL`), a **coalescing write-behind buffer**, **bulk/aggregated reads**, **integer IDs/enums**, **relative simulation time (`sim_t`)**, **sparse state-transition events**, and **chunked/bounded `zstd`-compressed Parquet exports** (with optional Google Cloud Storage upload). Local WAL SQLite is the committed primary runtime store (with any Postgres/Supabase shift logged explicitly in `DECISIONS.md`).
4. **Compute-Lean & Deterministic Execution:** Uses an injectable `random.Random(seed)`, an event-driven min-heap (`heapq`) clock with `time_scale` acceleration, precomputed integer lookup arrays, lazy ETC sorting, zero `copy.deepcopy()` calls in simulation ticks, and bounded single-threaded simulation execution instead of ad-hoc daemon threads.
5. **Lean, Realistic Order Generation:** Uses precomputed cumulative SKU popularity weights (`cum_weights`), skewed realistic basket sizes, optional `sim_t` time-of-day modulation, and compact integer SKU ID tuples generated in bounded step chunks.
6. **Single Committed Deployment Target (Option A: Always-Free `e2-micro` VM):** Commits to **Option A (Always-Free Compute Engine `e2-micro` VM with persistent disk)** so in-memory simulation runs and on-disk WAL SQLite persist reliably without scale-to-zero state loss, with explicit billing console verification for external IPv4 addresses. (Cloud Run is documented only as an alternative batch-only option requiring `max-instances=1` and explicit state-loss handling.)
7. **6-Step Issue SOP:** Every newly discovered bug, compute/I/O bottleneck, data schema gap, or cloud/free-tier constraint follows a structured 6-step evaluation, scoping, verification, and logging loop recorded in `DECISIONS.md`.

## 2. Current Codebase Audit (`dark_store_sim.py`)

### 2.1 Functional & Structural Inventory of the Existing Script

* **Ranking Policy & ETC Engine (`load_ranking_policy`, `calc_etc`, `pending_pool_etc_total`):**
  * Loads `ranking_policy.json` (or falls back to built-in defaults for `sku_process_time`, `row_change_penalty`, `restock_delay_multiplier`, `cooler_row_constant`, `backlog_threshold_seconds`, and unused `cooler_rows`).
  * Computes Estimated Time to Complete (`ETC`) from SKU count, unique rows touched, cooler row overlap, and active restock overlap (`restock_delay_multiplier`).
  * Switches dispatch behavior between `FCFS` and `HEURISTIC` based on whether `pool_etc_total >= backlog_threshold_seconds`.
* **Database Layer (`SQLAlchemy`):**
  * Switches to PostgreSQL/Supabase when `st.secrets["postgres"]` is set, otherwise SQLite (`dark_store.db` with `WAL`, `synchronous=NORMAL`, `busy_timeout=10000`).
  * Defines order, restock event, inventory snapshot, and metrics tables plus migration and CRUD helpers.
* **Domain, State Machine & Spatial Analytics (`SKUCell`, `RowState`, `Order`, `RestockEvent`, `Picker`, `DarkStore`, `OrderGenerator`):**
  * Builds a grid of rows and columns where the last row (`num_rows - 1`) acts as the cooler row for `special_skus`.
  * Supports order assignment, pick duration calculation (accounting for row switches, column movement, and one-end restock access), restock triggers when low-stock cells reach half a row, order pausing when a picking picker is pulled to restock, order resumption after restock, and order `Delayed` holds/retries when stock hits zero.
  * Implements `reorder_warehouse(n_orders)` to rank non-cooler SKUs by pick frequency and assign them to lowest-travel-cost coordinates `(r, c)` from `(0, 0)` while keeping cooler SKUs fixed, plus spatial frequency heatmaps (before/after slotting views).
* **Streamlit UI Layer:**
  * Renders live grid, spatial heatmaps, inventory table, picker status, restock log, live orders, pending pool, order management, DB analytics, slotting optimization tab/sidebar controls, and a two-step DB reset danger zone with periodic `time.sleep(refresh_rate)` + rerun loops.

### 2.2 Concrete Bugs, Conflicts & Bottlenecks Identified in the Audit

1. **Slotting Quick-Launch `AttributeError` (Line 2502):** In the sidebar slotting button handler, `result = store.reorder_warehouse(sb_lookback)` returns a `dict`, followed by `result.efficiency_gain_pct` instead of `result["efficiency_gain"]` (whereas line 2222 uses the right dict key).
2. **Timestamp Conversion Overwrite in DB Analytics (Line 1913):** `df_o["start_dt"]` is computed using a millisecond (`> 2e10`) vs. second heuristic (lines 1903–1909) and then immediately overwritten on line 1913 by `pd.to_datetime(df_o["start_time"], unit="s", errors="coerce")`.
3. **Post-Restart `Failed` Order Metric Drift (Lines 700–725):** `_restore_from_db()` never populates `self.failed_orders` at all—both orders that were already `Failed` in the DB and in-flight orders (`Ongoing`, `Paused`, `Delayed`) marked `Failed` on recovery are missing from `failed_orders` after restart.
4. **Lost Delay Fields on Restart & Redundant Config Reads (Lines 330–350, 2336, 2428):** `db_load_orders()` omits `delay_reason` and `delay_count` from its returned dicts (causing delay history to be lost on every restart), `load_store_config()` runs inside `main()` on every rerun, and policy edits in the UI do not cleanly sync back to `ranking_policy.json`.
5. **Configuration Source-of-Truth Conflict:** `store_config.yaml` defines 6 rows $\times$ 5 SKUs, whereas `ranking_policy.json` defines a 6 rows $\times$ 10 columns layout with `cooler_rows: ["C", "D"]`, while the simulation engine only uses the last row (`num_rows - 1`, line 612) as the cooler row and ignores `cooler_rows`. Also, moving config files into `config/` requires updating relative config loader paths using `pathlib.Path`.
6. **Import-Time Side Effects & Streamlit Coupling (Lines 125, 217, 242):** Accessing `st.secrets` and executing `Base.metadata.create_all()` + `_migrate_schema()` at import time prevents clean unit testing and non-UI execution.
7. **Unbounded Thread Spawning, `deepcopy` Overhead, Global RNG & Wall-Clock Sleeps:** ~12 `threading.Thread` creation sites, ~7 `copy.deepcopy()` calls, global `random` usage (lines 554, 833, 1460–1464), and wall-clock `time.sleep()` calls (lines 882, 1082, 2574) prevent deterministic replay, cause thread/lock churn, and inflate CPU/RAM usage.
8. **Unused / Redundant Code & README Drift:** `_row_sku_needs_restock` is never called, `benchmark_orders` (line 1294) is queried and never read, and README claims around a profit-margin policy switch do not exist in the codebase and will not be carried over.

## 3. Compute, Order-Generator, Storage Compaction & Thin Static Frontend Design

### 3.1 Compute Reduction Strategy

* **Discrete-Event Min-Heap (`heapq`) + `time_scale`:** Advance `sim_t` directly to the next scheduled event (`ORDER_ARRIVAL`, `PICK_COMPLETE`, `RESTOCK_COMPLETE`, `STOCK_RETRY`) instead of polling or sleeping in real time. Support bounded step/batch advancement (`max_events` or `until_sim_t`) and a `time_scale` multiplier (`1.0` for real-time pacing, `> 1.0` for accelerated execution).
* **Integer Indexing & Precomputed Arrays:** Represent SKUs (`0..K-1`), rows (`0..R-1`), columns (`0..C-1`), and statuses/events (`IntEnum`) as integers internally, with precomputed `sku_row`, `sku_col`, and `sku_is_cooler` arrays. Resolve human-readable names at API serialization or export boundaries.
* **Lazy Pool Sorting & Zero Tick Deepcopies:** Recompute pool ETC and sort `pending_pool` only when `pool_dirty` is true and `pool_etc_total >= backlog_threshold_seconds`. Avoid `copy.deepcopy()` during simulation ticks; increment a `state_version` counter and serialize lightweight read models only on API read requests.
* **Single-Threaded Engine + Bounded I/O:** Run the core simulation state machine in a single deterministic loop (eliminating fine-grained per-micro-step lock contention and `TOCTOU` races), flushing batched SQLite writes at explicit boundaries and isolating `pyarrow` / streaming Parquet export inside `warehouse/exporter.py`.

### 3.2 Lean, Realistic Order Generator Design

* **Deterministic Seeded RNG:** Driven by `random.Random(seed)` passed into the generator/runner.
* **Skewed Realistic Basket Sizes:** Uses weighted basket lengths (e.g., `1..5` items weighted toward smaller/medium baskets rather than uniform sampling).
* **Popularity-Weighted SKU Selection (`cum_weights`):** Precomputes cumulative weights once at initialization so high-velocity staples appear more frequently than long-tail SKUs without per-order weight math or DB queries.
* **Optional `sim_t` Demand Modulation:** Adjusts arrival rate or category weights via lightweight arithmetic on `sim_t` during simulated peak windows.
* **Compact Chunked Tuples:** Emits `(order_id, arrival_sim_t, sku_ids_tuple)` in bounded step batches rather than allocating large upfront object lists or repeated SKU strings.

### 3.3 Storage Compaction & Data Engineering Model

Replacing repeated full snapshots on every queue/ranking/pick step with **latest-state upserts + sparse transition events + integer/enum encoding + relative `sim_t` + chunked `zstd` Parquet exports** cuts stored volume and I/O:

* **Orders (`orders` table):** One row per `order_id` holding current/final compact fields (`run_id`, `status_code`, `picker_id`, `sku_ids_json`, `sku_count`, `etc_s`, `pick_time_s`, `delay_count`, `duration_s`, `created_sim_t`, `completed_sim_t`, and nullable `reason` only when non-empty).
* **Events (`simulation_events` table):** Append-only transition log (`run_id`, `sim_t`, `event_code`, `entity_id`, `delta_json`) written **only** when actual state, picker assignment, restock state, or slotting changes—omitting intermediate queue/sort no-ops.
* **SKU Pick Facts (`fact_sku_picks` table):** Normalized rows (`run_id`, `order_id`, `sku_id`, `row_idx`, `col_idx`, `is_cooler`, `was_delayed`, `sim_t`) enabling fast `GROUP BY` slotting, demand analytics, and spatial heatmap queries without scanning/parsing large JSON arrays repeatedly.
* **Restock Log (`restock_events` table):** Tracks `run_id`, `row_idx`, `picker_id`, `triggered_sim_t`, `completed_sim_t`, and `units_restocked` so operational restock history remains queryable.
* **Minute Rollups (`agg_minute_kpis` table):** Time-bucketed summary metrics (`run_id`, `minute_idx`, order counts by outcome, average pick duration, restock count, heuristic mode share) computed lazily or at batch/run boundaries.
* **Write-Behind Coalescing Buffer:** Buffers events, order state updates, restock records, and pick facts in memory; coalesces multiple updates to the same `order_id` within a flush window into a single net upsert; and flushes in one WAL transaction when buffer size reaches `batch_size`, a step/time interval elapses, a run stops/completes, or before slotting/Parquet export.

### 3.4 Thin Static Frontend (`index.html`, `styles.css`, `app.js`)

* **Zero Build Step & Zero Heavy Chart Libraries:** A small static asset bundle (`src/dark_store_sim/web/index.html`, `styles.css`, `app.js`) using vanilla HTML, CSS Grid/Flexbox, lightweight inline **SVG / HTML5 Canvas** rendering (no heavy npm bundle or CDN bloat), and browser `fetch`.
* **Full Feature Parity via API Endpoints:**
  * **Simulation Controls & Reset:** Start run (`seed`, `time_scale`, policy overrides), advance step batch (`max_events` / `until_sim_t`), stop run, two-step confirmed database reset (`POST /admin/reset`), and optional gentle polling (paused by default or active only while running, skipping DOM updates when `state_version` / `last_event_id` is unchanged).
  * **Live Warehouse, Inventory & Restock Log:** Displays `sim_t`, active dispatch mode (`FCFS` vs. `HEURISTIC`), pool ETC vs. threshold, grid cells/stock/cooler markers (`GET /inventory`), picker states, restock history (`GET /restocks`), and incremental transition events (`GET /events?after_id=...`).
  * **Orders, Slotting & Spatial Heatmaps:** Paginated order list/filter (`GET /orders`), Golden Zone slotting optimization (`POST /slotting/optimize`) with efficiency gain readout, and before/after **spatial pick-frequency heatmaps** rendered via CSS Grid / SVG (`GET /analytics/heatmap`).
  * **KPIs, SKU Demand & Bounded Parquet Exports:** Lightweight Canvas/SVG bar & trend charts (`GET /analytics/kpis`, `GET /analytics/sku-demand`) and chunked `zstd` Parquet export triggers (`POST /exports/parquet`).
* **Serving & Security Hygiene:** Mounted cleanly at `/` by FastAPI (or served directly by Caddy in front of FastAPI) with explicit error banners on failed `fetch` requests and zero credentials in client JS.

## 4. Target Repository Structure

```text
dark-store-sim/
├── DECISIONS.md
├── README.md
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml
├── config/
│   ├── store_config.yaml               # Single source of truth for layout, cooler row, timing, inventory, generator weights
│   └── ranking_policy.json             # Single source of truth for ETC weights & backlog threshold
├── deploy/
│   ├── Caddyfile
│   └── vm-bootstrap.sh
├── .github/
│   └── workflows/
│       ├── ci.yml
│       └── deploy.yml
├── src/
│   └── dark_store_sim/
│       ├── __init__.py
│       ├── settings.py
│       ├── schemas.py
│       ├── domain.py
│       ├── heuristics.py
│       ├── engine/
│       │   ├── __init__.py
│       │   ├── clock.py
│       │   ├── generator.py
│       │   ├── store.py
│       │   ├── slotting.py
│       │   └── runner.py
│       ├── warehouse/
│       │   ├── __init__.py
│       │   ├── models.py
│       │   ├── repository.py
│       │   └── exporter.py
│       ├── api/
│       │   ├── __init__.py
│       │   ├── app.py
│       │   ├── routes_sim.py
│       │   ├── routes_orders.py
│       │   └── routes_analytics.py
│       └── web/
│           ├── index.html
│           ├── styles.css
│           └── app.js
└── tests/
    ├── conftest.py
    ├── test_heuristics.py
    ├── test_generator.py
    ├── test_slotting.py
    ├── test_batch_repository.py
    └── test_api.py
```

## 5. Issue SOP: Handling Unforeseen Details & Staying on Track

Whenever a new issue, edge case, or requirement surfaces—whether spotted by you during review or encountered during implementation—follow this 6-step procedure before writing or modifying code:

1. **Classify the Discovery:** Categorize it as:
   * **Bug / Logic Drift** (incorrect behavior, broken reference, missing state update, or metric mismatch)
   * **Compute / I/O Bottleneck** (excessive CPU, memory, threads, `deepcopy`, unbatched SQLite writes/reads, or slow loops)
   * **Data Schema / Analytics Gap** (missing event code, fact column, rollup field, compaction rule, or Parquet export capability)
   * **Cloud / Free-Tier Constraint** (region eligibility, external IPv4 or storage/compute quota, ephemeral disk, or billing exposure)
2. **Check Core Guardrails:** Verify the proposed change stays aligned with:
   * FastAPI + decoupled simulation engine + thin static `fetch` frontend (no Streamlit)
   * On-disk WAL SQLite + coalescing batched I/O + storage compaction (+ optional chunked Parquet/GCS export)
   * Lean compute, weighted compact order generation, and deterministic execution (`seed` + `time_scale`)
   * Committed GCP Option A (`e2-micro` VM) Free Tier limits
3. **Scope Now vs. Later:**
   * **Fix immediately** if it impacts correctness, determinism, memory/CPU safety, batching/compaction integrity, frontend-API contract stability, or free-tier billing.
   * **Defer to a later step** if it is non-blocking polish or a later-phase capability, and track it so it is not forgotten.
4. **Specify Contracts Before Editing:** Identify the exact target files, schema/API/frontend-payload changes, and batch-buffer/compaction/clock effects before making edits.
5. **Verify & Re-Baseline:** Run `pytest`, `ruff`, and `mypy` (plus smoke-check static frontend asset serving and `fetch` routes). If a fix intentionally changes simulation math, order distributions, or emitted event counts, update the golden baseline snapshot and document why.
6. **Log in `DECISIONS.md`:** Append an entry (`Date/Step | Discovery | Category | Decision & Scope | Impact`) so all engineering trade-offs remain auditable.

## 6. Codebase Refactoring Action Plan (Steps 0–3)

### Step 0: Config Consolidation, Baseline Definition & Repo Initialization (Windows Native)

* **Actions:**
  1. Create `DECISIONS.md` logging the initial architectural decisions:
     * Dropping Streamlit and Supabase/Postgres runtime dependency in favor of FastAPI + on-disk WAL SQLite (`DATABASE_URL` remains configurable via `settings.py`).
     * Resolving the config conflict: `config/store_config.yaml` is the **single source of truth** for grid dimensions (`rows`, `cols`), cooler row rule (last row `num_rows - 1` / `special_skus`), timing, inventory, and generator weights; `config/ranking_policy.json` is the **single source of truth** for heuristic ETC parameters and `backlog_threshold_seconds` (removing dead duplicate `layout` and `cooler_rows` keys).
     * Standardizing local development on **native Windows PowerShell** (using cross-platform `pathlib.Path` and UTF-8 I/O) and production containers on **Python 3.12 (`python:3.12-slim`)**.
     * Defining the **distributional & deterministic baseline**: because legacy `dark_store_sim.py` uses global `random` and wall-clock thread timing, capture reference formula/distributional metrics first without importing `dark_store_sim.py`, and lock in exact seeded golden snapshots once Step 1 introduces `random.Random(seed)`.
  2. Create `config/store_config.yaml`, `config/ranking_policy.json`, and `pyproject.toml` (`uv`, `fastapi`, `uvicorn`, `pydantic`, `pydantic-settings`, `sqlalchemy`, `pyyaml`, `pyarrow` [optional export], `pytest`, `ruff`, `mypy`).
* **Exit Criteria:** Config files, `pyproject.toml`, and `DECISIONS.md` exist; `uv run ruff check .`, `uv run mypy src`, and `uv run pytest` pass in Windows PowerShell.

### Step 1: Core Domain, Heuristics, Clock & Lean Weighted Generator

* **Target Modules:**
  * `settings.py`: `Pydantic BaseSettings` loading environment variables (`APP_ENV`, `DB_PATH`, `CONFIG_DIR`, `DEFAULT_SEED`, `DEFAULT_TIME_SCALE`, `BATCH_FLUSH_SIZE`, `BATCH_FLUSH_INTERVAL_S`, `EXPORT_MAX_ROWS_PER_CHUNK`, `GCS_BUCKET`, `EXPORT_DIR`, `STATIC_DIR`) using cross-platform `pathlib.Path` with zero import-time side effects.
  * `schemas.py`: Strict `Pydantic v2` models for store layout, timing, restocking, generator weights, ranking policy, simulation step/run requests, order/inventory/restock/slotting/heatmap/analytics responses, admin reset confirmation, and export requests.
  * `domain.py`: `IntEnum` definitions for `OrderStatus` and `EventType`; lightweight integer-indexed entities (`SKUCell`, `RowState`, `OrderRecord`, `PickerState`, `RestockState`, `SimEvent`).
  * `heuristics.py`: Pure functions `calc_etc(...)` and `pending_pool_etc_total(...)` operating on integer row IDs, cooler flags, and active restock row sets.
  * `clock.py`: `SimClock` tracking relative elapsed `sim_t`, supporting step jumps (`advance_to(target_sim_t)`), bounded step increments (`advance_by(dt)`), and `time_scale` pacing.
  * `engine/generator.py`: Deterministic `WeightedOrderGenerator(seed, sku_count, cum_weights, basket_sizes, basket_weights, mean_interarrival_s, peak_window)` emitting compact `(order_id, arrival_sim_t, sku_ids_tuple)` records in chunks.
* **Verification:** `tests/test_heuristics.py` and `tests/test_generator.py` verify determinism under identical seeds, cooler/restock ETC math, skewed basket/popularity distributions, and zero global `random` mutation.
* **Exit Criteria:** Step 1 unit tests pass with `ruff` and `mypy` clean.

### Step 2: Compact Batched Warehouse, Slotting Optimizer & Chunked Parquet Exporter

* **Target Modules:**
  * `warehouse/models.py`: SQLAlchemy declarative models for `sim_runs`, `simulation_events`, `orders`, `restock_events`, `fact_sku_picks`, and `agg_minute_kpis` using compact types, integer codes, relative `sim_t`, and nullable reason fields.
  * `warehouse/repository.py`: On-disk SQLite connection factory applying `PRAGMA journal_mode=WAL;`, `PRAGMA synchronous=NORMAL;`, and `PRAGMA busy_timeout=10000;` on connect (never at module import time); coalescing write-behind buffer (deduplicating/coalescing pending `orders` upserts by `order_id` and batching `simulation_events`, `restock_events`, and `fact_sku_picks` inserts); explicit `flush()` on batch size, step/time interval, run end, or before slotting/export; SQL `GROUP BY` SKU frequency and spatial grid coordinate queries; `agg_minute_kpis` rollup helpers; and safe two-step `reset_all()` handling.
  * `engine/slotting.py`: Popularity-based Golden Zone slotting optimizer reading aggregated pick counts from `fact_sku_picks`, ranking non-cooler SKUs by frequency, scoring non-cooler coordinates `(r, c)` by travel cost from `(0, 0)`, preserving cooler SKUs in place, carrying unit counts forward, computing before/after travel metrics and spatial heatmap matrices, and returning `"efficiency_gain"` cleanly.
  * `warehouse/exporter.py`: Memory-safe streaming/chunked Parquet writer (`EXPORT_MAX_ROWS_PER_CHUNK`, e.g., `10,000` rows per batch via `pyarrow.parquet.ParquetWriter` with `zstd` compression, avoiding loading huge multi-run tables into RAM at once on a 512 MB container) and optional upload to a configured GCS bucket using Application Default Credentials / IAM.
* **Verification:** `tests/test_batch_repository.py` and `tests/test_slotting.py` test WAL persistence, coalescing batch flushes, post-restart `failed_orders` and `delay_reason`/`delay_count` recovery, `GROUP BY` frequency reads, chunked Parquet output, and cooler SKU immutability.
* **Exit Criteria:** Step 2 tests pass with `ruff` and `mypy` clean.

### Step 3: Event-Driven Engine Store, Bounded Runner, FastAPI Service & Thin Static Frontend

* **Target Modules:**
  * `engine/store.py`: Event-driven `DarkStoreEngine` using a `heapq` event queue, integer lookup arrays (`sku_row`, `sku_col`, `sku_is_cooler`), lazy `pending_pool` ETC evaluation and sorting above `backlog_threshold_seconds`, restock preemption and resumption, stock-depletion hold/retry handling, accurate picker position tracking, and compact event/fact emission into the repository buffer.
  * `engine/runner.py`: Bounded simulation controller managing run lifecycle (`start_run`, `step`, `run_until`, `stop_run`, `get_state`), `time_scale` pacing when requested, and controlled flush hooks—without spawning unbounded per-order daemon threads or deep-copying full state on every tick.
  * `api/app.py`, `api/routes_sim.py`, `api/routes_orders.py`, `api/routes_analytics.py`: FastAPI application with lifespan startup/shutdown (flushing pending writes on shutdown), `GET /health`, simulation start/stop/step/state and policy update endpoints (`POST /sim/start`, `POST /sim/stop`, `POST /sim/step`, `GET /sim/state`, `PUT /policy`), operational views (`GET /inventory`, `GET /restocks`, `GET /events`, `GET /orders`, `GET /orders/{id}`), slotting & admin actions (`POST /slotting/optimize`, `POST /admin/reset`), analytical views (`GET /analytics/kpis`, `GET /analytics/sku-demand`, `GET /analytics/heatmap`, `POST /exports/parquet`), and static asset serving for the frontend.
  * `web/index.html`, `web/styles.css`, `web/app.js`: Thin static dashboard using vanilla JS `fetch`, CSS Grid spatial heatmaps, and lightweight HTML5 Canvas / SVG bar & trend charts (zero external JS/CSS build dependencies).
* **Verification:** `tests/test_api.py` exercises static frontend serving (`GET /`), health checks, simulation step/run lifecycles, deterministic seed replay, inventory/restock/order queries, slotting optimization, heatmap & KPI analytics, admin reset, and chunked Parquet export via `TestClient`.
* **Exit Criteria:** Full `pytest` suite, `ruff check .`, `ruff format --check .`, and `mypy src` pass with zero errors in Windows PowerShell.

## 7. Containerization, CI/CD & GCP Free Tier Deployment Plan (Step 4)

### 7.1 Committed GCP Free Tier Architecture (Option A: Always-Free `e2-micro` VM)

* **Primary Target — Always-Free Compute Engine `e2-micro` VM:**
  * **Why Committed:** Keeps the simulation engine's in-memory state and on-disk SQLite WAL database persistent across requests and container restarts without scale-to-zero state loss.
  * **Region & Disk Rules:** Provision strictly in **`us-west1` (Oregon)**, **`us-central1` (Iowa)**, or **`us-east1` (South Carolina)** with **1 non-preemptible `e2-micro` VM** and up to **30 GB of standard persistent disk** (`pd-standard`, not SSD/Balanced) to stay within Always-Free limits.
  * **Memory Hardening (1 GB RAM VM):** Create a **2 GB swap file** during VM bootstrap, set explicit container memory limits in `docker-compose.yml` (`mem_limit: 512m` for FastAPI, `mem_limit: 128m` for Caddy), run Uvicorn with `--workers 1`, and enforce `EXPORT_MAX_ROWS_PER_CHUNK` on Parquet exports so peak RSS stays comfortably below `512 MB`.
  * **External IPv4 & Billing Verification:** GCP's Always-Free documentation and community reports vary on ephemeral vs. static external IPv4 billing (~$0.005/hr if billed). Verify external IPv4 charges directly in the **GCP Billing Console** during the first 24 hours, prefer IPv6 where supported by your client/DNS, and configure a **$0 / low-threshold GCP Budget alert** immediately.
  * **Optional Cloud Storage Archival:** Create a regional **Cloud Storage** bucket in the same eligible US region (`us-west1`, `us-central1`, or `us-east1`, within the 5 GB-months / 5,000 Class A / 50,000 Class B free monthly allowance) for exported Parquet snapshots via VM service account IAM (no JSON key files on disk).
* **Alternative Note (Option B — Cloud Run Batch-Only Mode):**
  * Only use Cloud Run if you decide later to drop continuous stateful runs in favor of single-request batch simulations (`POST /sim/step` completing in one HTTP call), configured with `--max-instances=1`, `--memory=512Mi`, and mandatory Parquet export to GCS before response completion since Cloud Run local disk is ephemeral.

### 7.2 Container & Reverse Proxy Configuration

* **`Dockerfile`:** Multi-stage build on `python:3.12-slim` installing runtime dependencies cleanly, copying `src/` (including `web/` static files) and `config/`, creating a non-root user, setting `PYTHONUNBUFFERED=1` and `PYTHONDONTWRITEBYTECODE=1`, running Uvicorn with `--workers 1`, and defining a `HEALTHCHECK` against `/health`.
* **`docker-compose.yml`:** Binds the FastAPI service to `127.0.0.1:8000` (never exposed raw on `0.0.0.0:8000`), mounts `/data` on the persistent disk for SQLite WAL and Parquet exports, enforces `mem_limit` caps, and pairs with **Caddy** (`deploy/Caddyfile`) on ports `80` and `443` serving static assets / proxying API traffic with automatic TLS when paired with a domain/subdomain.
* **`deploy/vm-bootstrap.sh`:** Automates VM preparation (system updates, 2 GB swap creation, Docker & Compose installation, `/data` directory permissions, and UFW/GCP firewall rules allowing only `22`, `80`, and `443`).

### 7.3 CI/CD Pipeline (GitHub Actions)

1. **`.github/workflows/ci.yml` (on every PR and push):**
   * Checks out repository, sets up Python 3.12 + `uv`, and runs `ruff check .`, `ruff format --check .`, `mypy src`, and `pytest`.
2. **`.github/workflows/deploy.yml` (on push to `main` after CI passes):**
   * Builds the Docker image in CI (offloading image build CPU/RAM from the 1 GB `e2-micro` VM), pushes to a container registry (`ghcr.io` or GCP Artifact Registry within its 0.5 GB free allowance), and triggers a pull + `docker compose up -d` rollout on the VM.

### 7.4 Deployment Verification & Rollback Checklist

1. Verify container health (`GET /health` returns HTTP `200`) and confirm the static frontend loads (`GET /` returns `index.html`, with `styles.css` and `app.js` reachable).
2. Run a deterministic simulation batch from the frontend (`POST /sim/start` + `POST /sim/step`), confirm batched SQLite WAL writes, verify `GET /inventory`, `GET /restocks`, `GET /orders`, `GET /analytics/kpis`, and `GET /analytics/heatmap`, trigger `POST /slotting/optimize`, and test chunked `POST /exports/parquet` (including GCS upload if enabled).
3. Simulate a container restart (`docker compose restart dark-store-sim`) and confirm WAL recovery, `failed_orders` counts, and `delay_reason`/`delay_count` persistence.
4. Keep the previous tagged Docker image locally on the VM so rollback is a single tag revert + `docker compose up -d`—and log any issue encountered during deployment in `DECISIONS.md` via the 6-step SOP.