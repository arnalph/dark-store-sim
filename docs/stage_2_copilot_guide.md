# Directory Cleanup & Stage 2 Execution Guide (Windows PowerShell + Copilot CLI)

Stage 1 passed cleanly (12 tests, `ruff`, and `mypy` all green). Before starting Stage 2, run the **quick root cleanup prompt** below so your repository root is clean, unambiguous, and ready for Stage 2.

---

## 1. Visual Root Cleanup (Do This First)

### Target Clean Root Layout
```text
dark-store-sim/
├── config/                 # Active configs (store_config.yaml, ranking_policy.json)
├── docs/                   # Plans, methodology, stage prompts (moved from root)
├── legacy/                 # Reference monolith & superseded root configs/requirements (moved from root)
├── src/                    # Active dark_store_sim package
├── tests/                  # Pytest suite & fixtures
├── .gitignore              # Ignores .venv, .mypy_cache, .pytest_cache, .ruff_cache, *.db, exports/
├── DECISIONS.md
├── pyproject.toml
├── README.md
└── uv.lock
```

### Prompt A — Root Directory Cleanup (Copy & Paste into Copilot CLI)

```text
We are on native Windows PowerShell. Perform ONLY a clean directory reorganization without touching any Stage 1 logic inside `src/` or `tests/` (other than updating paths if referenced):
1. Create `docs/` and move `dark_store_sim_plan.md`, `order_rank_methodology.md`, `stage_0_copilot_guide.md`, and `stage_1_copilot_guide.md` into `docs/`.
2. Create `legacy/` and move `dark_store_sim.py`, `ranking_policy.json`, `store_config.yaml`, and `requirements.txt` into `legacy/`.
3. Update `pyproject.toml` `[tool.ruff]` exclude list from `dark_store_sim.py` to `legacy/dark_store_sim.py`, and ensure `.gitignore` covers `.venv/`, `.mypy_cache/`, `.pytest_cache/`, `.ruff_cache/`, `*.db`, `*.db-wal`, `*.db-shm`, and `exports/`.
4. Append a short entry to `DECISIONS.md` noting the move of planning docs to `docs/` and superseded legacy files to `legacy/`.
5. Run `uv run ruff check .; uv run mypy src; uv run pytest` in PowerShell to confirm everything still passes with exit code 0.
```

Once Prompt A finishes, commit the cleanup before running Stage 2:
```powershell
git add -A
git commit -m "chore: organize docs and legacy files out of repository root"
```

---

## 2. Stage 2: Compact Batched Warehouse, Slotting Optimizer & Chunked Parquet Exporter

### Stage 2 Deliverables
1. **`src/dark_store_sim/warehouse/models.py`**:
   * SQLAlchemy 2.0 declarative models (`Base`):
     * `SimRun` (`run_id`, `seed`, `time_scale`, `status`, `started_at_utc`, `ended_sim_t`, `config_snapshot_json`)
     * `OrderRow` (`run_id`, `order_id` composite PK, `status_code`, `picker_id`, `sku_ids_json`, `sku_count`, `etc_s`, `pick_time_s`, `delay_count`, `created_sim_t`, `completed_sim_t`, `reason` nullable)
     * `SimulationEventRow` (`event_id` PK autoincrement, `run_id`, `sim_t`, `event_code`, `entity_id`, `delta_json`)
     * `RestockEventRow` (`restock_id` PK autoincrement, `run_id`, `row_idx`, `picker_id`, `triggered_sim_t`, `completed_sim_t`, `units_restocked`)
     * `FactSkuPickRow` (`pick_id` PK autoincrement, `run_id`, `order_id`, `sku_id`, `row_idx`, `col_idx`, `is_cooler`, `was_delayed`, `sim_t`)
     * `AggMinuteKpiRow` (`run_id`, `minute_idx` composite PK, `orders_completed`, `orders_failed`, `orders_delayed`, `avg_pick_time_s`, `restock_count`)
   * Zero import-time DB connections or `create_all()` calls.

2. **`src/dark_store_sim/warehouse/repository.py`**:
   * `WarehouseRepository(db_path: Path, batch_flush_size: int = 50, batch_flush_interval_s: float = 5.0)`:
     * Creates parent directory on explicit `init_db()` (not at import time), configures SQLite engine (`connect_args={"check_same_thread": False}`), and attaches a SQLAlchemy `"connect"` event listener setting `PRAGMA journal_mode=WAL;`, `PRAGMA synchronous=NORMAL;`, `PRAGMA busy_timeout=10000;`, and `PRAGMA foreign_keys=ON;`.
     * **Coalescing Write-Behind Buffer:** Buffers `OrderRecord` updates (coalescing multiple updates for the same `(run_id, order_id)` into a single net upsert), `SimEvent` transition rows, `RestockEventRow` records, and `FactSkuPickRow` records in memory. Automatically calls `flush()` when buffered item count reaches `batch_flush_size` or elapsed `sim_t` since last flush reaches `batch_flush_interval_s`, and exposes explicit `flush()` for run boundaries, pre-slotting, and pre-export.
     * **Batched / Aggregated Reads:**
       * `load_orders_for_recovery(run_id: str)` -> restores `OrderRecord` list including `delay_count` and `reason` (fixing legacy Bug #4) and returns accurate post-restart `failed_orders` counts including previously failed and interrupted in-flight orders (fixing legacy Bug #3).
       * `query_orders(run_id: str, status: int | None, limit: int, offset: int)` -> paginated query.
       * `query_sku_pick_counts(run_id: str, lookback_orders: int | None)` -> SQL `GROUP BY sku_id` frequency aggregation.
       * `query_spatial_heatmap(run_id: str)` -> SQL `GROUP BY row_idx, col_idx` pick density matrix.
       * `upsert_minute_kpis(run_id: str)` & `query_minute_kpis(run_id: str)` -> minute-bucketed rollup computation & reads.
       * `query_restocks(run_id: str, limit: int)` and `query_events(run_id: str, after_id: int, limit: int)`.
       * `reset_all()` -> flushes/clears buffer and truncates all simulation tables cleanly.

3. **`src/dark_store_sim/engine/slotting.py`**:
   * `optimize_slotting(cells: Sequence[SKUCell], pick_counts: Mapping[int, int], rows: int, cols: int, cooler_row_idx: int) -> tuple[list[SKUCell], SlottingResultResponse]`:
     * Flushes/uses aggregated pick counts, keeps cooler row (`cooler_row_idx`) SKUs fixed in place, ranks non-cooler SKUs by pick frequency descending (tie-broken by `sku_id`), sorts non-cooler coordinates `(r, c)` by Manhattan travel cost from `(0, 0)` (`r + c`), reassigns coordinates while carrying current `stock` forward, computes before/after total weighted travel cost and `efficiency_gain` percentage, and returns both updated `SKUCell` list and `SlottingResultResponse` (fixing legacy Bug #1 key naming).

4. **`src/dark_store_sim/warehouse/exporter.py`**:
   * `ParquetExporter(export_dir: Path, max_rows_per_chunk: int = 10_000, gcs_bucket: str | None = None)`:
     * Streams rows from SQLite in bounded chunks (`max_rows_per_chunk`) using `pyarrow.parquet.ParquetWriter(..., compression="zstd")` so memory stays flat on a 512 MB container (gracefully raises a clear `RuntimeError` if `pyarrow` extra is not installed).
     * Optionally uploads generated `.parquet` file to `gcs_bucket` via `google.cloud.storage` when configured.

5. **Tests (`tests/test_batch_repository.py` & `tests/test_slotting.py`)**:
   * Test WAL pragma activation on disk, write-behind buffer coalescing (multiple updates to one order -> 1 DB row), auto-flush on threshold, recovery of `failed_orders` + `delay_count` + `reason`, `GROUP BY` SKU counts & spatial heatmap queries, minute rollups, reset, Golden Zone slotting efficiency gain + cooler SKU immutability, and chunked `zstd` Parquet export.

### Prompt B — Stage 2 Implementation (Run After Prompt A Is Committed)

```text
We are on native Windows PowerShell. Read `docs/dark_store_sim_plan.md` (Sections 3.3, 5, and 6 — Step 2), `src/dark_store_sim/settings.py`, `src/dark_store_sim/schemas.py`, and `src/dark_store_sim/domain.py`. Do NOT read or modify `legacy/dark_store_sim.py`.

Implement ONLY Stage 2 in a single clean pass:
1. Create `src/dark_store_sim/warehouse/models.py` with SQLAlchemy 2.0 declarative models (`SimRun`, `OrderRow`, `SimulationEventRow`, `RestockEventRow`, `FactSkuPickRow`, `AggMinuteKpiRow`) using integer codes, relative `sim_t`, nullable `reason`, and zero import-time DB side effects.
2. Create `src/dark_store_sim/warehouse/repository.py` implementing `WarehouseRepository` with on-disk SQLite WAL pragmas (`journal_mode=WAL`, `synchronous=NORMAL`, `busy_timeout=10000`), a coalescing write-behind buffer (`batch_flush_size` and `batch_flush_interval_s` triggers plus explicit `flush()`), post-restart recovery preserving `delay_count`/`reason` and `failed_orders`, SQL `GROUP BY` SKU demand and spatial heatmap queries, minute KPI rollups, incremental event/restock queries, and `reset_all()`.
3. Create `src/dark_store_sim/engine/slotting.py` implementing `optimize_slotting` (Golden Zone Manhattan travel minimization from `(0, 0)` for non-cooler SKUs, keeping cooler row SKUs fixed, preserving stock, returning `efficiency_gain` and before/after travel metrics).
4. Create `src/dark_store_sim/warehouse/exporter.py` implementing chunked `zstd` Parquet export (`max_rows_per_chunk`) with optional GCS upload and clean error handling when `pyarrow` is absent.
5. Create `tests/test_batch_repository.py` and `tests/test_slotting.py` covering WAL mode, coalescing buffer flush, restart recovery of failed/delayed orders, `GROUP BY` analytics, slotting efficiency gain and cooler immutability, reset, and chunked Parquet export (using `pytest.importorskip("pyarrow")`).
6. Run `uv run ruff check .; uv run mypy src; uv run pytest` in PowerShell and fix any issues so all checks exit 0.
```