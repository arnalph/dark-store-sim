# Stage 3: Event-Driven Engine Store, Bounded Runner, FastAPI Service & Thin Static Frontend

Stage 2 completed the SQLite WAL warehouse with coalescing write-behind buffers, post-restart recovery, `GROUP BY` analytics/rollups, Golden Zone slotting, and chunked `zstd` Parquet export (19 passed, `ruff` and `mypy` green).

**Stage 3** wires together the event-driven simulation state machine, bounded step runner, FastAPI REST API, and lightweight static HTML/CSS/JS `fetch` dashboard—replacing `legacy/dark_store_sim.py` completely while leaving it untouched.

---

## 1. Stage 3 Deliverables & Contracts

1. **`src/dark_store_sim/engine/store.py` (`DarkStoreEngine`)**:
   * **Discrete-Event Heap Loop (`heapq`):** Schedules and processes `(sim_t, seq, internal_event_kind, entity_id)` events (`ARRIVAL`, `PICK_COMPLETE`, `RESTOCK_COMPLETE`, `STOCK_RETRY`) using `SimClock` and `WeightedOrderGenerator` (private `random.Random(seed)`—never global `random`).
   * **Zero Per-Tick `deepcopy()` & Integer Arrays:** Maintains `SKUCell` grid, `RowState` list, `PickerState` list, `OrderRecord` dict, `pending_pool`, precomputed `sku_row`, `sku_col`, `sku_is_cooler` arrays, and a monotonic `state_version: int` counter incremented on state transitions.
   * **Lazy ETC Sorting:** Marks `pool_dirty = True` when orders enter `pending_pool` or a restock starts/ends; only recalculates ETC and sorts `pending_pool` when dispatching if `pool_dirty` and `should_use_heuristic(pool_etc_total, policy)` is true.
   * **Restock, Pause/Resume & Delay Mechanics:**
     * When low-stock cells in a row reach the configured threshold (`>= cols // 2` or config threshold), triggers row restock (`RESTOCK_STARTED`), pulls an available picker (pausing an `ONGOING` order to `PAUSED` with `ORDER_PAUSED` if needed), and schedules `RESTOCK_COMPLETE` using row-end travel + restock time.
     * On `RESTOCK_COMPLETE`, replenishes row stock to `max_stock`, records `RestockEventRow`, resumes paused work, and re-evaluates `DELAYED` orders waiting on stock.
     * When stock is insufficient at pick time, marks the order `DELAYED` (`delay_count += 1`, `reason="out_of_stock"`), emits `ORDER_DELAYED`, and schedules `STOCK_RETRY` (failing the order as `FAILED` if max retries/timeout is exceeded).
     * On `PICK_COMPLETE`, deducts stock, records `FactSkuPickRow` entries + `ORDER_COMPLETED`, and updates picker position `(row_idx, col_idx)`.
   * **Warehouse Integration:** Pushes state updates, sparse `SimEvent` transitions, `FactSkuPickRow`s, and `RestockEventRow`s into `WarehouseRepository`'s coalescing buffer (auto-flushing on size/interval thresholds and explicitly flushing before slotting, export, or stop).

2. **`src/dark_store_sim/engine/runner.py` (`SimulationRunner`)**:
   * Single-process bounded controller holding the active `DarkStoreEngine`, `WarehouseRepository`, `ParquetExporter`, `StoreConfig`, and `RankingPolicy` (no unbounded per-order daemon threads).
   * Lifecycle methods:
     * `start_run(seed: int | None, time_scale: float | None, reset_existing: bool = False) -> SimStateResponse`: Initializes `SimRun` in SQLite, seeds `DarkStoreEngine`, pre-seeds initial arrival events, and flushes initial run metadata.
     * `step(max_events: int = 50, advance_sim_t: float | None = None) -> SimStateResponse`: Advances `DarkStoreEngine` by up to `max_events` (and/or target `sim_t`), runs periodic buffer flush checks, updates minute KPI rollups when minute boundaries cross, and returns compact `SimStateResponse`.
     * `stop_run() -> SimStateResponse`: Marks run stopped, flushes all pending repository writes and minute KPIs, and returns final state.
     * `apply_slotting(lookback_orders: int | None = None) -> SlottingResultResponse`: Flushes repository, queries `query_sku_pick_counts`, runs `optimize_slotting`, updates engine grid cells/arrays, emits `SLOTTING_APPLIED`, and returns `SlottingResultResponse`.
     * `reset_database() -> None`: Stops any active run, calls `repository.reset_all()`, and resets in-memory engine state cleanly.

3. **FastAPI Application & Routers (`src/dark_store_sim/api/`)**:
   * **`app.py`**:
     * Creates FastAPI app with `lifespan` startup (`repository.init_db()`) and shutdown (`runner.stop_run()` / `repository.flush()`).
     * `GET /health` -> `{"status": "ok", "active_run_id": ..., "state_version": ...}`.
     * Mounts `src/dark_store_sim/web/` at `/` (`StaticFiles(directory=settings.static_dir, html=True)`) **after** `/api` or explicit API routes so `/` serves `index.html` cleanly without shadowing API paths.
   * **`routes_sim.py`**:
     * `POST /api/sim/start` -> starts a seeded run.
     * `POST /api/sim/step` -> advances bounded simulation step (`max_events`, `advance_sim_t`).
     * `POST /api/sim/stop` -> stops active run & flushes WAL.
     * `GET /api/sim/state` -> returns `SimStateResponse` (including `state_version`, `sim_t`, `mode`, `pool_etc_total`, order counters, picker summaries, and active policy).
     * `PUT /api/policy` -> updates active `RankingPolicy` in memory (and optionally persists to `config/ranking_policy.json` if requested).
     * `POST /api/admin/reset` -> requires `confirm=True` in `ResetRequest`, resets DB + engine cleanly.
   * **`routes_orders.py`**:
     * `GET /api/orders` -> paginated orders (`status`, `limit`, `offset`) merged with any unflushed buffer state.
     * `GET /api/inventory` -> current grid cells (`sku_id`, `sku_name`, `row_idx`, `col_idx`, `stock`, `max_stock`, `is_cooler`).
     * `GET /api/restocks` -> recent restock events (`limit`).
     * `GET /api/events` -> incremental transition events (`after_id`, `limit`).
     * `POST /api/slotting/optimize` -> runs Golden Zone slotting and returns `SlottingResultResponse` (`efficiency_gain`, before/after travel costs).
   * **`routes_analytics.py`**:
     * `GET /api/analytics/kpis` -> minute KPI rollups (`AggMinuteKpiRow` list).
     * `GET /api/analytics/sku-demand` -> aggregated SKU pick counts (`lookback_orders`).
     * `GET /api/analytics/heatmap` -> spatial pick-density grid (`rows x cols`) plus before/after slotting comparison when available.
     * `POST /api/exports/parquet` -> flushes repository and runs chunked `zstd` Parquet export (returning HTTP `501` or clean JSON detail if `pyarrow` extra is omitted).

4. **Thin Static Frontend (`src/dark_store_sim/web/`)**:
   * **`index.html`**, **`styles.css`**, **`app.js`**:
     * Zero npm/node build step, zero external CDN dependencies.
     * Uses `fetch('/api/...')` with clean error banners, a gentle optional auto-step toggle (`setInterval` only while active, skipping DOM re-renders if `state_version` is unchanged), and tabs/panels for:
       1. **Controls & KPIs:** Seed, `time_scale`, Start / Step (+50 events) / Auto-Run toggle / Stop, Policy weight editor (`PUT /api/policy`), Two-step DB Reset (`POST /api/admin/reset`), and Parquet Export (`POST /api/exports/parquet`).
       2. **Live Grid & Inventory:** CSS Grid warehouse map showing SKU names, live stock levels, cooler row badge, and active picker positions.
       3. **Orders, Restocks & Events:** Filterable/paginated Orders table (`delay_count`, `reason`, `etc_s`), Restock log, and incremental Event feed (`after_id`).
       4. **Slotting & Analytics:** Optimize Slotting button + efficiency readout, before/after **Spatial Pick Heatmap** (CSS Grid color scale), and lightweight inline **SVG / HTML5 Canvas** bar & trend charts for SKU demand and minute KPIs.

5. **Integration & API Tests (`tests/test_api.py`)**:
   * Uses `fastapi.testclient.TestClient` against a temporary `tmp_path` SQLite DB:
     * Verifies `GET /` serves `index.html` and `GET /health` returns 200.
     * Verifies `POST /api/sim/start` + `POST /api/sim/step` advances `sim_t`, creates orders/picks, and reproduces identical final metrics when re-run with the same `seed`.
     * Verifies `GET /api/inventory`, `GET /api/orders`, `GET /api/restocks`, `GET /api/events?after_id=...`, `GET /api/analytics/kpis`, `GET /api/analytics/sku-demand`, and `GET /api/analytics/heatmap`.
     * Verifies `POST /api/slotting/optimize` preserves cooler row SKUs and returns `efficiency_gain`.
     * Verifies `POST /api/admin/reset` requires `confirm=True` and clears state cleanly.

---

## 2. Token-Saving Guardrails for Copilot CLI

* **Do NOT read `legacy/dark_store_sim.py`:** All contracts are defined in Stages 1–2 (`schemas.py`, `domain.py`, `heuristics.py`, `repository.py`, `slotting.py`, `exporter.py`) and Section 1 above.
* **Keep `api/` routes prefixed under `/api/...`** and mount `StaticFiles(..., html=True)` at `/` last so static routing never intercepts API endpoints.
* **Run `uv sync --extra dev --extra export` optional check:** If `pyarrow` is not installed locally, `tests/test_api.py` should handle both `200` (if `pyarrow` present) and `501` (if `pyarrow` absent) gracefully.

---

## 3. Concise Copilot CLI Prompt (Copy & Paste)

```text
We are on native Windows PowerShell. Read `docs/stage_3_copilot_guide.md`, `src/dark_store_sim/schemas.py`, `src/dark_store_sim/domain.py`, `src/dark_store_sim/heuristics.py`, `src/dark_store_sim/warehouse/repository.py`, `src/dark_store_sim/engine/slotting.py`, and `src/dark_store_sim/warehouse/exporter.py`. Do NOT read or modify `legacy/dark_store_sim.py`.

Implement ONLY Stage 3 in a single clean pass:
1. Create `src/dark_store_sim/engine/store.py` implementing `DarkStoreEngine`: a single-threaded `heapq` discrete-event simulation engine using `SimClock`, `WeightedOrderGenerator` (private RNG), integer SKU/row/col lookup arrays, lazy ETC sorting when `pool_etc_total >= backlog_threshold_seconds`, row restocking with order pause/resume, stock-depletion delays/retries, picker position tracking, `state_version` counter, zero `deepcopy()` calls, and buffered persistence into `WarehouseRepository`.
2. Create `src/dark_store_sim/engine/runner.py` implementing `SimulationRunner` (`start_run`, `step`, `stop_run`, `apply_slotting`, `update_policy`, `reset_database`, and read helpers) with explicit flush boundaries and minute KPI rollup updates.
3. Create FastAPI app and routers under `src/dark_store_sim/api/` (`app.py`, `routes_sim.py`, `routes_orders.py`, `routes_analytics.py`) with `lifespan` DB init/shutdown flush, `GET /health`, `/api/sim/*`, `/api/policy`, `/api/admin/reset`, `/api/orders`, `/api/inventory`, `/api/restocks`, `/api/events`, `/api/slotting/optimize`, `/api/analytics/{kpis,sku-demand,heatmap}`, `/api/exports/parquet`, and `StaticFiles` mounted at `/` serving `src/dark_store_sim/web/` after API routers.
4. Create a thin, zero-dependency static frontend in `src/dark_store_sim/web/` (`index.html`, `styles.css`, `app.js`) using vanilla JS `fetch`, CSS Grid warehouse & before/after spatial heatmaps, inline SVG/Canvas charts for SKU demand & minute KPIs, simulation controls (Start, Step, Auto-Step, Stop, Policy editor, Two-step Reset, Parquet Export), and clean error handling.
5. Create `tests/test_api.py` using `TestClient` and a temporary SQLite DB to test `GET /`, `GET /health`, deterministic seeded `start` + `step` replay, inventory/orders/restocks/events queries, `slotting/optimize` (including cooler row immutability), analytics/heatmap endpoints, two-step `admin/reset`, and `exports/parquet`.
6. Run `uv run ruff check .; uv run mypy src; uv run pytest` in PowerShell and fix any lint, type, or test failures so all checks exit 0.
```

---

## 4. Commit Stage 3 Once Green

```powershell
git status
git add src/ tests/
git commit -m "feat(stage-3): add event engine, runner, FastAPI endpoints, and static fetch dashboard"
```