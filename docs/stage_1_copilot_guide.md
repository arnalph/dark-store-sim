# Stage 1: Core Domain, Heuristics, Clock & Lean Weighted Generator

Stage 0 established `DECISIONS.md`, `pyproject.toml`, consolidated `config/` files, package markers, and baseline tests. **Stage 1** implements the pure, deterministic core layer with zero database, Streamlit, or HTTP coupling.

---

## 1. Stage 1 Scope & Deliverables

1. **`src/dark_store_sim/settings.py`**:
   * `Settings(BaseSettings)` using `pydantic-settings` (`env_prefix="DARK_STORE_"`, `.env` optional).
   * Cross-platform `pathlib.Path` fields (`db_path`, `config_dir`, `export_dir`, `static_dir`), plus `default_seed: int = 42`, `default_time_scale: float = 1.0`, `batch_flush_size: int = 50`, `batch_flush_interval_s: float = 5.0`, `export_max_rows_per_chunk: int = 10_000`, and `gcs_bucket: str | None = None`.
   * Zero import-time side effects (never creates directories or DB connections at import time).

2. **`src/dark_store_sim/schemas.py`**:
   * Strict `Pydantic v2` models (`model_config = ConfigDict(extra="forbid")` where appropriate) matching `config/store_config.yaml` and `config/ranking_policy.json`:
     * `StoreConfig` (layout `rows`/`cols`, `special_skus`, timing, inventory, restocking, and weighted generator parameters).
     * `RankingPolicy` (`sku_process_time`, `row_change_penalty`, `restock_delay_multiplier`, `cooler_row_constant`, `backlog_threshold_seconds`).
     * API request/response DTOs needed across stages (`SimStartRequest`, `SimStepRequest`, `SimStateResponse`, `OrderSummary`, `InventoryCellResponse`, `RestockResponse`, `SlottingResultResponse`, `HeatmapResponse`, `ExportRequest`, `ResetRequest`).
   * Helper loaders `load_store_config(path: Path) -> StoreConfig` and `load_ranking_policy(path: Path) -> RankingPolicy` using `encoding="utf-8"`.

3. **`src/dark_store_sim/domain.py`**:
   * `IntEnum` definitions:
     * `OrderStatus`: `PENDING = 0`, `ONGOING = 1`, `PAUSED = 2`, `DELAYED = 3`, `COMPLETED = 4`, `FAILED = 5`.
     * `EventType`: `ORDER_CREATED = 0`, `ORDER_ASSIGNED = 1`, `ORDER_PAUSED = 2`, `ORDER_RESUMED = 3`, `ORDER_DELAYED = 4`, `ORDER_COMPLETED = 5`, `ORDER_FAILED = 6`, `RESTOCK_STARTED = 7`, `RESTOCK_COMPLETED = 8`, `SLOTTING_APPLIED = 9`.
   * Lightweight `@dataclass(slots=True)` models using integer IDs and relative elapsed simulation time (`sim_t: float`):
     * `SKUCell` (`sku_id`, `sku_name`, `row_idx`, `col_idx`, `stock`, `max_stock`, `is_cooler`)
     * `RowState` (`row_idx`, `is_cooler`, `restocking`, `restock_started_sim_t`, `restock_eta_sim_t`)
     * `OrderRecord` (`order_id`, `sku_ids: tuple[int, ...]`, `status: OrderStatus`, `picker_id: int | None`, `etc_s: float`, `pick_time_s: float`, `created_sim_t: float`, `started_sim_t: float | None`, `completed_sim_t: float | None`, `delay_count: int`, `reason: str | None`)
     * `PickerState` (`picker_id`, `row_idx`, `col_idx`, `busy`, `active_order_id: int | None`, `restocking_row: int | None`)
     * `SimEvent` (`sim_t: float`, `event_type: EventType`, `entity_id: int`, `delta: dict[str, int | float | str]`)

4. **`src/dark_store_sim/heuristics.py`**:
   * Pure, deterministic functions operating on integer row IDs and sets/arrays (matching `tests/fixtures/baseline_metrics.json`):
     * `calc_etc(sku_ids: Sequence[int], sku_rows: Sequence[int], cooler_row_idx: int, restocking_rows: Set[int], policy: RankingPolicy) -> float`
     * `pending_pool_etc_total(order_etcs: Iterable[float]) -> float`
     * `should_use_heuristic(pool_etc_total: float, policy: RankingPolicy) -> bool`

5. **`src/dark_store_sim/engine/clock.py`**:
   * `SimClock` tracking relative `sim_t: float = 0.0` and `time_scale: float = 1.0`, supporting `advance_to(target_sim_t: float) -> float` (monotonic guard: raises `ValueError` if `target_sim_t < self.sim_t`), `advance_by(dt: float) -> float`, and `reset()`.

6. **`src/dark_store_sim/engine/generator.py`**:
   * `WeightedOrderGenerator` using a private `random.Random(seed)` instance (never global `random`), precomputed cumulative SKU popularity weights (`cum_weights`), weighted basket sizes (`basket_sizes`, `basket_weights`), optional peak-window multiplier on `sim_t`, and `next_batch(count: int, start_sim_t: float) -> list[tuple[int, float, tuple[int, ...]]]` emitting compact `(order_id, arrival_sim_t, sku_ids_tuple)` records with unique SKUs per basket.

7. **Tests (`tests/test_heuristics.py` & `tests/test_generator.py`)**:
   * Validate ETC math against `tests/fixtures/baseline_metrics.json` (cooler penalty, multi-row switches, active restock multiplier, `FCFS` vs. `HEURISTIC` threshold).
   * Validate `SimClock` monotonicity and `WeightedOrderGenerator` determinism under identical seeds, unique SKUs per basket, popularity skew, and zero mutation of Python's global `random` state.

---

## 2. Token-Saving & Quality Guardrails for Copilot CLI

* **Do NOT read `legacy/dark_store_sim.py`:** Everything needed for Stage 1 is already captured in `config/store_config.yaml`, `config/ranking_policy.json`, `tests/fixtures/baseline_metrics.json`, and `docs/dark_store_sim_plan.md` (Section 6 — Step 1).
* **Check `DECISIONS.md` / `pyproject.toml` first** so Python version (`3.12+` / `3.14` local runtime) and `mypy` strictness rules are respected in one pass.
* **Keep `legacy/dark_store_sim.py` untouched.**

---

## 3. Concise Copilot CLI Prompt (Copy & Paste)

```text
We are on native Windows PowerShell. Read `config/store_config.yaml`, `config/ranking_policy.json`, `tests/fixtures/baseline_metrics.json`, and `docs/dark_store_sim_plan.md` (Section 6 — Step 1). Do NOT read or modify `legacy/dark_store_sim.py`.

Implement ONLY Stage 1 in a single clean pass:
1. Create `src/dark_store_sim/settings.py` with `Settings(BaseSettings)` (`DARK_STORE_` env prefix, `pathlib.Path` fields for `db_path`, `config_dir`, `export_dir`, `static_dir`, plus `default_seed`, `default_time_scale`, `batch_flush_size`, `batch_flush_interval_s`, `export_max_rows_per_chunk`, `gcs_bucket`) with zero import-time side effects.
2. Create `src/dark_store_sim/schemas.py` with strict `Pydantic v2` models for `StoreConfig`, `RankingPolicy`, simulation/order/inventory/restock/slotting/heatmap/analytics/export/reset DTOs, and UTF-8 `pathlib.Path` config loaders `load_store_config` and `load_ranking_policy`.
3. Create `src/dark_store_sim/domain.py` with `IntEnum` types (`OrderStatus`, `EventType`) and `@dataclass(slots=True)` models (`SKUCell`, `RowState`, `OrderRecord`, `PickerState`, `SimEvent`) using integer IDs and relative `sim_t`.
4. Create `src/dark_store_sim/heuristics.py` with pure `calc_etc`, `pending_pool_etc_total`, and `should_use_heuristic` matching the exact formulas in `tests/fixtures/baseline_metrics.json`.
5. Create `src/dark_store_sim/engine/clock.py` (`SimClock` with monotonic `advance_to`, `advance_by`, `reset`) and `src/dark_store_sim/engine/generator.py` (`WeightedOrderGenerator` using private `random.Random(seed)`, precomputed `cum_weights`, weighted basket sizes without duplicate SKUs per order, optional `sim_t` peak modulation, and `next_batch` returning compact `(order_id, arrival_sim_t, sku_ids_tuple)` tuples).
6. Create `tests/test_heuristics.py` and `tests/test_generator.py` verifying ETC calculations against `baseline_metrics.json`, threshold switching, clock monotonicity, deterministic generator replay, popularity skew, and untouched global `random` state.
7. Run `uv run ruff check .; uv run mypy src; uv run pytest` in PowerShell and fix any lint, type, or test failures so all checks exit 0.
```

---

## 4. Commit Stage 1 Once Green

```powershell
git status
git add src/ tests/
git commit -m "feat(stage-1): add settings, schemas, domain, heuristics, clock, and weighted generator"
```