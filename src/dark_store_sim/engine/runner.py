"""Bounded lifecycle controller for the simulation engine and repository."""

import json
from collections.abc import Mapping, Sequence

from dark_store_sim.domain import SKUCell
from dark_store_sim.engine.slotting import SlottingResult, optimize_slotting
from dark_store_sim.engine.store import DarkStoreEngine
from dark_store_sim.schemas import (
    RankingPolicy,
    StoreConfig,
    load_ranking_policy,
    load_store_config,
)
from dark_store_sim.settings import Settings
from dark_store_sim.warehouse.exporter import ExportResult, export_parquet
from dark_store_sim.warehouse.repository import WarehouseRepository


class SimulationRunner:
    """Own run lifecycle, explicit durability boundaries, and read helpers."""

    def __init__(
        self,
        settings: Settings | None = None,
        repository: WarehouseRepository | None = None,
        store_config: StoreConfig | None = None,
        ranking_policy: RankingPolicy | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self.settings.config_dir = self.settings.config_dir.resolve()
        self.store_config = store_config or load_store_config(
            self.settings.config_dir / "store_config.yaml"
        )
        self.ranking_policy = ranking_policy or load_ranking_policy(
            self.settings.config_dir / "ranking_policy.json"
        )
        self.repository = repository or WarehouseRepository(
            self.settings.db_path,
            batch_flush_size=self.settings.batch_flush_size,
            batch_flush_interval_s=self.settings.batch_flush_interval_s,
        )
        self.engine: DarkStoreEngine | None = None
        self.active_run_id: int | None = None
        self._last_rollup_minute = -1
        self._before_slotting_heatmap: dict[tuple[int, int], int] | None = None
        self._after_slotting_heatmap: dict[tuple[int, int], int] | None = None
        self._last_slotting: SlottingResult | None = None

    def start_run(
        self,
        seed: int | None = None,
        time_scale: float | None = None,
        reset_existing: bool = False,
    ) -> dict[str, object]:
        if self.engine is not None and self.engine.is_running:
            self.stop_run()
        if reset_existing:
            self.reset_database()
        actual_seed = self.settings.default_seed if seed is None else seed
        actual_time_scale = (
            self.settings.default_time_scale if time_scale is None else time_scale
        )
        if actual_time_scale <= 0:
            raise ValueError("time_scale must be greater than zero")
        existing_run_ids = [run.run_id for run in self.repository.list_runs()]
        run_id = max(existing_run_ids, default=0) + 1
        self.repository.create_run(
            run_id,
            seed=actual_seed,
            time_scale=actual_time_scale,
            started_sim_t=0.0,
            status_code=1,
        )
        self.engine = DarkStoreEngine(
            self.store_config,
            self.ranking_policy,
            self.repository,
            run_id,
            actual_seed,
            actual_time_scale,
        )
        self.active_run_id = run_id
        self._last_rollup_minute = -1
        self._before_slotting_heatmap = None
        self._after_slotting_heatmap = None
        self._last_slotting = None
        self.repository.flush()
        return self.state()

    def step(
        self,
        max_events: int = 50,
        advance_sim_t: float | None = None,
    ) -> dict[str, object]:
        if self.engine is None or not self.engine.is_running:
            raise RuntimeError("no active simulation run")
        state = self.engine.step(max_events, advance_sim_t)
        current_minute = int(self.engine.clock.sim_t // 60)
        if current_minute > self._last_rollup_minute:
            self.repository.rollup_minute_kpis(self.engine.run_id)
            self._last_rollup_minute = current_minute
        self.repository.flush_if_due()
        return state

    def stop_run(self) -> dict[str, object]:
        if self.engine is None:
            return self.state()
        self.engine.is_running = False
        self.repository.flush()
        self.repository.rollup_minute_kpis(self.engine.run_id)
        self._last_rollup_minute = int(self.engine.clock.sim_t // 60)
        self.repository.finish_run(
            self.engine.run_id,
            self.engine.clock.sim_t,
            status_code=2,
        )
        return self.state()

    def apply_slotting(self, lookback_orders: int | None = None) -> dict[str, object]:
        del lookback_orders
        if self.engine is None:
            raise RuntimeError("start a simulation before optimizing slotting")
        self.repository.flush()
        engine = self.engine
        pick_counts = self.repository.sku_demand(engine.run_id)
        self._before_slotting_heatmap = self.repository.spatial_heatmap(engine.run_id)
        result = optimize_slotting(
            engine.cells,
            pick_counts,
            rows=engine.effective_rows,
            cols=engine.store_config.layout.cols,
            cooler_row_id=engine.cooler_row_id,
            stock_by_sku=dict(enumerate(engine.stock)),
        )
        engine.apply_slotting(result.placements)
        self.repository.flush()
        self._after_slotting_heatmap = self._project_heatmap(
            result.placements,
            pick_counts,
        )
        self._last_slotting = result
        return {
            "efficiency_gain": result.efficiency_gain,
            "before_travel": result.before_travel,
            "after_travel": result.after_travel,
            "placements": [
                {
                    "sku_id": cell.sku_id,
                    "sku_name": engine.sku_names[cell.sku_id],
                    "row_idx": cell.row_id,
                    "col_idx": cell.col_id,
                    "is_cooler": cell.row_id == engine.cooler_row_id,
                }
                for cell in result.placements
            ],
        }

    def update_policy(
        self,
        policy: RankingPolicy,
        persist: bool = False,
    ) -> dict[str, object]:
        self.ranking_policy = policy
        if self.engine is not None:
            self.engine.update_policy(policy)
            self.repository.flush()
        if persist:
            policy_path = self.settings.config_dir / "ranking_policy.json"
            policy_path.write_text(
                json.dumps(policy.model_dump(), indent=2) + "\n",
                encoding="utf-8",
            )
        return policy.model_dump()

    def reset_database(self) -> dict[str, int]:
        if self.engine is not None:
            self.engine.reset()
        self.repository.flush()
        deleted = self.repository.reset_all()
        self.engine = None
        self.active_run_id = None
        self._last_rollup_minute = -1
        self._before_slotting_heatmap = None
        self._after_slotting_heatmap = None
        self._last_slotting = None
        return deleted

    def state(self) -> dict[str, object]:
        if self.engine is None:
            return {
                "run_id": None,
                "state_version": 0,
                "sim_t": 0.0,
                "running": False,
                "mode": "fifo",
                "pool_etc_total": 0.0,
                "order_counts": {
                    "pending": 0,
                    "picking": 0,
                    "completed": 0,
                    "failed": 0,
                },
                "pickers": [],
                "policy": self.ranking_policy.model_dump(),
            }
        return self.engine.state()

    def inventory(self) -> list[dict[str, object]]:
        return [] if self.engine is None else self.engine.inventory()

    def orders(
        self,
        *,
        status: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, object]]:
        if self.engine is None:
            return []
        orders = [
            self.engine.order_payload(order)
            for order in sorted(
                self.engine.orders.values(),
                key=lambda item: (item.arrival_sim_t, item.order_id),
            )
        ]
        if status is not None:
            orders = [order for order in orders if order["status"] == status.lower()]
        return orders[offset : offset + limit]

    def restocks(self, limit: int = 100) -> list[dict[str, object]]:
        if self.active_run_id is None:
            return []
        return [
            {
                "restock_id": row.restock_id,
                "row_idx": row.row_idx,
                "picker_id": row.picker_id,
                "triggered_sim_t": row.triggered_sim_t,
                "completed_sim_t": row.completed_sim_t,
                "units_restocked": row.units_restocked,
                "reason": row.reason,
            }
            for row in self.repository.restocks_since(
                self.active_run_id,
                limit=limit,
            )
        ]

    def events(self, after_id: int = 0, limit: int = 100) -> list[dict[str, object]]:
        if self.active_run_id is None:
            return []
        return [
            {
                "event_id": row.event_id,
                "sim_t": row.sim_t,
                "event_code": row.event_code,
                "entity_id": row.entity_id,
                "delta": json.loads(row.delta_json) if row.delta_json else None,
                "reason": row.reason,
            }
            for row in self.repository.events_since(
                self.active_run_id,
                after_event_id=after_id,
                limit=limit,
            )
        ]

    def kpis(self) -> list[dict[str, object]]:
        if self.active_run_id is None:
            return []
        return [
            {
                "minute_idx": row.minute_idx,
                "orders_received": row.orders_received,
                "orders_completed": row.orders_completed,
                "orders_failed": row.orders_failed,
                "avg_pick_duration_s": row.avg_pick_duration_s,
                "restock_count": row.restock_count,
                "heuristic_mode_share": row.heuristic_mode_share,
            }
            for row in self.repository.minute_kpis(self.active_run_id)
        ]

    def sku_demand(self) -> list[dict[str, object]]:
        if self.active_run_id is None:
            return []
        counts = self.repository.sku_demand(self.active_run_id)
        names = self.engine.sku_names if self.engine is not None else []
        return [
            {
                "sku_id": sku_id,
                "sku_name": names[sku_id] if sku_id < len(names) else str(sku_id),
                "pick_count": count,
            }
            for sku_id, count in sorted(counts.items())
        ]

    def heatmap(self) -> dict[str, object]:
        rows = (
            self.engine.effective_rows
            if self.engine is not None
            else self.store_config.layout.rows
        )
        cols = self.store_config.layout.cols
        active = (
            self.repository.spatial_heatmap(self.active_run_id)
            if self.active_run_id is not None
            else {}
        )
        return {
            "rows": rows,
            "cols": cols,
            "cells": [
                {
                    "row_idx": row_idx,
                    "col_idx": col_idx,
                    "pick_count": active.get((row_idx, col_idx), 0),
                }
                for row_idx in range(rows)
                for col_idx in range(cols)
            ],
            "before_slotting": self._heatmap_payload(
                self._before_slotting_heatmap,
                rows,
                cols,
            ),
            "after_slotting": self._heatmap_payload(
                self._after_slotting_heatmap,
                rows,
                cols,
            ),
        }

    def export_orders(self, max_rows_per_chunk: int | None = None) -> ExportResult:
        if self.active_run_id is None:
            raise RuntimeError("no active simulation run to export")
        self.repository.flush()
        rows = self.repository.iter_order_export_rows(
            self.active_run_id,
            batch_size=(max_rows_per_chunk or self.settings.export_max_rows_per_chunk),
        )
        export_id = self.active_run_id
        output_path = self.settings.export_dir / f"orders-run-{export_id}.parquet"
        result = export_parquet(
            rows,
            output_path,
            max_rows_per_chunk=(
                max_rows_per_chunk or self.settings.export_max_rows_per_chunk
            ),
            gcs_bucket=self.settings.gcs_bucket,
        )
        return result

    @staticmethod
    def _project_heatmap(
        placements: Sequence[SKUCell],
        counts: Mapping[int, int],
    ) -> dict[tuple[int, int], int]:
        heatmap: dict[tuple[int, int], int] = {}
        for cell in placements:
            position = (cell.row_id, cell.col_id)
            heatmap[position] = heatmap.get(position, 0) + counts.get(cell.sku_id, 0)
        return heatmap

    @staticmethod
    def _heatmap_payload(
        heatmap: dict[tuple[int, int], int] | None,
        rows: int,
        cols: int,
    ) -> list[dict[str, int]] | None:
        if heatmap is None:
            return None
        return [
            {
                "row_idx": row_idx,
                "col_idx": col_idx,
                "pick_count": heatmap.get((row_idx, col_idx), 0),
            }
            for row_idx in range(rows)
            for col_idx in range(cols)
        ]

    def close(self) -> None:
        if self.engine is not None and self.engine.is_running:
            self.stop_run()
        self.repository.flush()
        self.repository.close()
