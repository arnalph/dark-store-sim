"""Single-threaded discrete-event simulation for a dark-store warehouse."""

import heapq
import math
from collections import Counter
from collections.abc import Mapping
from enum import IntEnum

from dark_store_sim.domain import (
    EventType,
    OrderRecord,
    OrderStatus,
    PickerState,
    RowState,
    SKUCell,
)
from dark_store_sim.engine.clock import SimClock
from dark_store_sim.engine.generator import WeightedOrderGenerator
from dark_store_sim.heuristics import (
    calc_etc,
    pending_pool_etc_total,
    should_use_heuristic,
)
from dark_store_sim.schemas import RankingPolicy, StoreConfig
from dark_store_sim.warehouse.repository import WarehouseRepository


class _OrderCode(IntEnum):
    PENDING = int(OrderStatus.PENDING)
    PICKING = int(OrderStatus.PICKING)
    COMPLETED = int(OrderStatus.COMPLETED)
    FAILED = int(OrderStatus.FAILED)
    DELAYED = 4
    PAUSED = 5


class _EventCode(IntEnum):
    ORDER_ARRIVED = int(EventType.ORDER_ARRIVED)
    ORDER_STARTED = int(EventType.ORDER_STARTED)
    SKU_PICKED = int(EventType.SKU_PICKED)
    RESTOCK_STARTED = int(EventType.RESTOCK_STARTED)
    RESTOCK_COMPLETED = int(EventType.RESTOCK_COMPLETED)
    ORDER_COMPLETED = int(EventType.ORDER_COMPLETED)
    ORDER_FAILED = int(EventType.ORDER_FAILED)
    ORDER_PAUSED = 7
    ORDER_RESUMED = 8
    ORDER_DELAYED = 9
    SLOTTING_APPLIED = 10


class _EventKind(IntEnum):
    ARRIVAL = 0
    PICK_COMPLETE = 1
    RESTOCK_COMPLETE = 2
    STOCK_RETRY = 3


class DarkStoreEngine:
    """Run deterministic, event-driven picking and row restocking."""

    max_delay_retries = 3

    def __init__(
        self,
        store_config: StoreConfig,
        ranking_policy: RankingPolicy,
        repository: WarehouseRepository,
        run_id: int,
        seed: int,
        time_scale: float = 1.0,
    ) -> None:
        self.store_config = store_config
        self.ranking_policy = ranking_policy
        self.repository = repository
        self.run_id = run_id
        self.seed = seed
        self.clock = SimClock(time_scale)
        self.state_version = 0
        self.orders: dict[int, OrderRecord] = {}
        self.order_codes: dict[int, _OrderCode] = {}
        self.order_reasons: dict[int, str | None] = {}
        self.order_delays: dict[int, int] = {}
        self.pending_pool: list[int] = []
        self._pool_dirty = True
        self.pool_etc_total = 0.0
        self.failed_orders: list[int] = []
        self._event_heap: list[tuple[float, int, _EventKind, int, int]] = []
        self._event_sequence = 0
        self._event_id = 0
        self._generated_orders: dict[int, tuple[int, float, tuple[int, ...]]] = {}
        self._picker_tokens = [0] * store_config.pickers.initial_count
        self._picker_order_index = [0] * store_config.pickers.initial_count
        self._picker_started_sim_t = [0.0] * store_config.pickers.initial_count
        self._picker_orders: list[int | None] = [None] * (
            store_config.pickers.initial_count
        )
        self._restock_picker: dict[int, int] = {}
        self._restock_started_sim_t: dict[int, float] = {}
        self._paused_orders: dict[int, list[int]] = {}
        self._retry_scheduled: set[int] = set()
        self._manual_order_id = 1_000_000_000
        self.is_running = True
        self.mode = "fifo"

        self.sku_names = [item.name for item in store_config.inventory]
        self.sku_id_by_name = {
            name: sku_id for sku_id, name in enumerate(self.sku_names)
        }
        self.sku_ids = list(range(len(self.sku_names)))
        self.sku_name_by_id = list(self.sku_names)
        self.initial_stock = [item.units for item in store_config.inventory]
        self.stock = list(self.initial_stock)
        self.max_stock = [
            item.units + store_config.restocking.units_to_add
            for item in store_config.inventory
        ]
        self.sku_row: list[int] = [0] * len(self.sku_names)
        self.sku_col: list[int] = [0] * len(self.sku_names)
        self.sku_is_cooler: list[bool] = [False] * len(self.sku_names)
        self.cells = self._initial_cells()
        self._refresh_lookup_arrays()
        self.rows = [RowState(row_id) for row_id in range(self.effective_rows)]
        self.pickers = [
            PickerState(picker_id=picker_id)
            for picker_id in range(store_config.pickers.initial_count)
        ]
        generator_config = store_config.generator
        sku_weights = [
            generator_config.sku_popularity_weights[name] for name in self.sku_names
        ]
        sorted_basket_sizes = sorted(generator_config.basket_size_weights.items())
        self.generator = WeightedOrderGenerator(
            seed=seed,
            sku_count=len(self.sku_names),
            cum_weights=tuple(
                math.fsum(sku_weights[: index + 1]) for index in range(len(sku_weights))
            ),
            basket_sizes=tuple(size for size, _ in sorted_basket_sizes),
            basket_weights=tuple(weight for _, weight in sorted_basket_sizes),
            mean_interarrival_s=15.0,
            peak_window=(60.0, 180.0),
        )
        self._schedule_next_generated_order(start_sim_t=0.0)

    def _initial_cells(self) -> list[SKUCell]:
        configured_rows = self.store_config.layout.rows
        cols = self.store_config.layout.cols
        ambient_skus = [
            sku_id
            for sku_id, name in enumerate(self.sku_names)
            if name not in self.store_config.special_skus
        ]
        required_rows = math.ceil(len(ambient_skus) / cols) + 1
        self.effective_rows = max(configured_rows, required_rows)
        cooler_row = self.effective_rows - 1
        cells: list[SKUCell] = []
        for ambient_index, sku_id in enumerate(ambient_skus):
            cells.append(
                SKUCell(
                    sku_id=sku_id,
                    row_id=ambient_index // cols,
                    col_id=ambient_index % cols,
                )
            )
        special_col = 0
        for sku_id, name in enumerate(self.sku_names):
            if name in self.store_config.special_skus:
                cells.append(
                    SKUCell(
                        sku_id=sku_id,
                        row_id=cooler_row,
                        col_id=special_col % cols,
                        special=True,
                    )
                )
                special_col += 1
        cells.sort(key=lambda cell: cell.sku_id)
        self.cooler_row_id = cooler_row
        return cells

    def _refresh_lookup_arrays(self) -> None:
        for cell in self.cells:
            self.sku_row[cell.sku_id] = cell.row_id
            self.sku_col[cell.sku_id] = cell.col_id
            self.sku_is_cooler[cell.sku_id] = cell.row_id == self.cooler_row_id

    def _schedule(
        self,
        sim_t: float,
        kind: _EventKind,
        entity_id: int,
        token: int = 0,
    ) -> None:
        self._event_sequence += 1
        heapq.heappush(
            self._event_heap,
            (sim_t, self._event_sequence, kind, entity_id, token),
        )

    def _schedule_next_generated_order(self, start_sim_t: float | None = None) -> None:
        generated = self.generator.next_batch(1, start_sim_t=start_sim_t)[0]
        order_id, arrival_sim_t, _ = generated
        self._generated_orders[order_id] = generated
        self._schedule(arrival_sim_t, _EventKind.ARRIVAL, order_id)

    def add_manual_order(self, sku_ids: tuple[int, ...] | list[int]) -> int:
        if not sku_ids or any(
            sku_id < 0 or sku_id >= len(self.sku_names) for sku_id in sku_ids
        ):
            raise ValueError("order must contain configured SKU IDs")
        order_id = self._manual_order_id
        self._manual_order_id += 1
        self._create_order(order_id, self.clock.sim_t, tuple(sku_ids))
        self._record_event(
            _EventCode.ORDER_ARRIVED,
            order_id,
            {"sku_ids": list(sku_ids), "manual": True},
        )
        self._dispatch()
        return order_id

    def _create_order(
        self,
        order_id: int,
        arrival_sim_t: float,
        sku_ids: tuple[int, ...],
    ) -> None:
        order = OrderRecord(
            order_id=order_id,
            arrival_sim_t=arrival_sim_t,
            sku_ids=sku_ids,
        )
        self.orders[order_id] = order
        self.order_codes[order_id] = _OrderCode.PENDING
        self.order_reasons[order_id] = None
        self.order_delays[order_id] = 0
        self.pending_pool.append(order_id)
        self._pool_dirty = True
        self.state_version += 1
        self._recalculate_pool_etc()
        self._persist_order(order_id)

    def _recalculate_pool_etc(self) -> None:
        if not self._pool_dirty:
            return
        active_restock_rows = (
            {row.row_id for row in self.rows if row.is_restocking}
            if hasattr(self, "rows")
            else set()
        )
        for order_id in self.pending_pool:
            order = self.orders[order_id]
            order.etc_seconds = calc_etc(
                order.sku_ids,
                self.ranking_policy,
                dict(enumerate(self.sku_row)),
                self.cooler_row_id,
                active_restock_rows,
            )
        self.pool_etc_total = pending_pool_etc_total(
            self.orders[order_id] for order_id in self.pending_pool
        )
        self._pool_dirty = False

    def _set_order_code(
        self,
        order_id: int,
        code: _OrderCode,
        reason: str | None = None,
    ) -> None:
        self.order_codes[order_id] = code
        if code in (
            _OrderCode.PENDING,
            _OrderCode.PICKING,
            _OrderCode.COMPLETED,
            _OrderCode.FAILED,
        ):
            self.orders[order_id].status = OrderStatus(int(code))
        elif code in (_OrderCode.DELAYED, _OrderCode.PAUSED):
            self.orders[order_id].status = OrderStatus.PENDING
        self.order_reasons[order_id] = reason
        if code == _OrderCode.FAILED and order_id not in self.failed_orders:
            self.failed_orders.append(order_id)
        self._persist_order(order_id)
        self.state_version += 1

    def _persist_order(self, order_id: int) -> None:
        order = self.orders[order_id]
        code = self.order_codes[order_id]
        self.repository.upsert_order(
            self.run_id,
            order_id,
            status_code=int(code),
            picker_id=next(
                (
                    picker.picker_id
                    for picker in self.pickers
                    if picker.order_id == order_id
                ),
                None,
            )
            if hasattr(self, "pickers")
            else None,
            sku_ids=order.sku_ids,
            etc_s=order.etc_seconds,
            pick_time_s=order.completed_sim_t - order.arrival_sim_t
            if order.completed_sim_t is not None
            else 0.0,
            delay_count=self.order_delays[order_id],
            duration_s=order.completed_sim_t - order.arrival_sim_t
            if order.completed_sim_t is not None
            else 0.0,
            created_sim_t=order.arrival_sim_t,
            completed_sim_t=order.completed_sim_t,
            reason=self.order_reasons[order_id],
            used_heuristic=self.mode == "heuristic",
        )

    def _record_event(
        self,
        event_code: _EventCode,
        entity_id: int,
        delta: Mapping[str, object] | None = None,
        reason: str | None = None,
    ) -> None:
        self._event_id += 1
        self.repository.add_event(
            self.run_id,
            self.clock.sim_t,
            int(event_code),
            entity_id,
            delta=delta,
            reason=reason,
        )

    def step(
        self,
        max_events: int = 50,
        advance_sim_t: float | None = None,
    ) -> dict[str, object]:
        if max_events <= 0:
            raise ValueError("max_events must be greater than zero")
        if advance_sim_t is not None and advance_sim_t < self.clock.sim_t:
            raise ValueError("advance_sim_t cannot move simulation time backwards")
        processed = 0
        while self._event_heap and processed < max_events:
            next_sim_t = self._event_heap[0][0]
            if advance_sim_t is not None and next_sim_t > advance_sim_t:
                break
            sim_t, _, kind, entity_id, token = heapq.heappop(self._event_heap)
            self.clock.advance_to(sim_t)
            self._process_event(kind, entity_id, token)
            processed += 1
        if advance_sim_t is not None and self.clock.sim_t < advance_sim_t:
            self.clock.advance_to(advance_sim_t)
        self.repository.flush_if_due()
        return self.state(processed_events=processed)

    def _process_event(
        self,
        kind: _EventKind,
        entity_id: int,
        token: int,
    ) -> None:
        if kind == _EventKind.ARRIVAL:
            generated = self._generated_orders.pop(entity_id)
            _, arrival_sim_t, sku_ids = generated
            self._create_order(entity_id, arrival_sim_t, sku_ids)
            self._record_event(
                _EventCode.ORDER_ARRIVED,
                entity_id,
                {"sku_ids": list(sku_ids)},
            )
            self._schedule_next_generated_order()
            self._dispatch()
        elif kind == _EventKind.PICK_COMPLETE:
            self._complete_pick(entity_id, token)
        elif kind == _EventKind.RESTOCK_COMPLETE:
            self._complete_restock(entity_id, token)
        elif kind == _EventKind.STOCK_RETRY:
            self._retry_order(entity_id, token)

    def _dispatch(self) -> None:
        self._recalculate_pool_etc()
        if should_use_heuristic(self.pool_etc_total, self.ranking_policy):
            self.mode = "heuristic"
            self.pending_pool.sort(
                key=lambda order_id: (
                    self.orders[order_id].etc_seconds,
                    self.orders[order_id].arrival_sim_t,
                    order_id,
                )
            )
        else:
            self.mode = "fifo"

        for picker in self.pickers:
            if picker.is_busy or not self.pending_pool:
                continue
            order_id = self.pending_pool.pop(0)
            if self.order_codes[order_id] not in (
                _OrderCode.PENDING,
                _OrderCode.PAUSED,
            ):
                continue
            self._picker_tokens[picker.picker_id] += 1
            self._picker_order_index[picker.picker_id] = 0
            self._picker_started_sim_t[picker.picker_id] = self.clock.sim_t
            self._picker_orders[picker.picker_id] = order_id
            picker.is_busy = True
            picker.order_id = order_id
            self._set_order_code(order_id, _OrderCode.PICKING)
            self._record_event(_EventCode.ORDER_STARTED, order_id)
            self._schedule_next_pick(picker.picker_id)
        self._pool_dirty = True
        self._recalculate_pool_etc()

    def _schedule_next_pick(self, picker_id: int) -> None:
        order_id = self._picker_orders[picker_id]
        if order_id is None:
            return
        order = self.orders[order_id]
        index = self._picker_order_index[picker_id]
        if index >= len(order.sku_ids):
            self._finish_order(picker_id, order_id)
            return
        sku_id = order.sku_ids[index]
        row_id, col_id = self.sku_row[sku_id], self.sku_col[sku_id]
        picker = self.pickers[picker_id]
        from_row = picker.row_id if picker.row_id is not None else 0
        from_col = picker.col_id if picker.col_id is not None else 0
        travel_distance = abs(from_row - row_id) + abs(from_col - col_id)
        duration = (
            travel_distance / self.store_config.timing.picker_speed_cells_per_second
            + self.ranking_policy.sku_process_time
        )
        if picker.row_id is not None and picker.row_id != row_id:
            duration += self.store_config.timing.switch_row_seconds
        elif picker.col_id is not None and picker.col_id != col_id:
            duration += self.store_config.timing.switch_sku_seconds
        self._schedule(
            self.clock.sim_t + duration,
            _EventKind.PICK_COMPLETE,
            picker_id,
            self._picker_tokens[picker_id],
        )

    def _complete_pick(self, picker_id: int, token: int) -> None:
        if token != self._picker_tokens[picker_id]:
            return
        order_id = self._picker_orders[picker_id]
        if order_id is None:
            return
        order = self.orders[order_id]
        index = self._picker_order_index[picker_id]
        sku_id = order.sku_ids[index]
        row_id, col_id = self.sku_row[sku_id], self.sku_col[sku_id]
        picker = self.pickers[picker_id]
        if self.stock[sku_id] <= 0:
            self._delay_order(picker_id, order_id, row_id)
            return

        self.stock[sku_id] -= 1
        picker.row_id, picker.col_id = row_id, col_id
        self.repository.add_sku_pick(
            self.run_id,
            order_id,
            sku_id,
            row_id,
            col_id,
            self.clock.sim_t,
            is_cooler=self.sku_is_cooler[sku_id],
            was_delayed=self.order_delays[order_id] > 0,
        )
        self._record_event(
            _EventCode.SKU_PICKED,
            order_id,
            {"sku_id": sku_id, "row_idx": row_id, "col_idx": col_id},
        )
        self._picker_order_index[picker_id] += 1
        self.state_version += 1

        self._schedule_next_pick(picker_id)
        if not self.rows[row_id].is_restocking and self._should_restock(row_id):
            self._start_restock(row_id, preferred_picker_id=picker_id)

    def _should_restock(self, row_id: int) -> bool:
        row_skus = [
            sku_id
            for sku_id, assigned_row in enumerate(self.sku_row)
            if assigned_row == row_id
        ]
        threshold = self.store_config.restocking.threshold
        low_stock_count = sum(self.stock[sku_id] <= threshold for sku_id in row_skus)
        trigger_count = max(1, self.store_config.layout.cols // 2)
        return bool(row_skus) and low_stock_count >= trigger_count

    def _start_restock(
        self,
        row_id: int,
        preferred_picker_id: int | None = None,
    ) -> None:
        if self.rows[row_id].is_restocking:
            return
        picker = next(
            (
                item
                for item in self.pickers
                if not item.is_busy and item.picker_id == preferred_picker_id
            ),
            None,
        )
        if picker is None:
            picker = next((item for item in self.pickers if not item.is_busy), None)
        if picker is None:
            picker = next(
                (
                    item
                    for item in self.pickers
                    if item.picker_id == preferred_picker_id
                ),
                self.pickers[0],
            )
        paused_order = picker.order_id
        if paused_order is not None:
            self._picker_tokens[picker.picker_id] += 1
            self._picker_orders[picker.picker_id] = None
            picker.order_id = None
            picker.is_busy = False
            self.order_codes[paused_order] = _OrderCode.PAUSED
            self.orders[paused_order].status = OrderStatus.PENDING
            self.order_reasons[paused_order] = "row_restock"
            self._persist_order(paused_order)
            self._record_event(
                _EventCode.ORDER_PAUSED,
                paused_order,
                {"row_idx": row_id},
                "row_restock",
            )
            self.pending_pool.append(paused_order)
            self._pool_dirty = True
            self._paused_orders.setdefault(row_id, []).append(paused_order)

        self.rows[row_id].is_restocking = True
        self._restock_picker[row_id] = picker.picker_id
        self._restock_started_sim_t[row_id] = self.clock.sim_t
        picker.is_busy = True
        picker.order_id = None
        self._pool_dirty = True
        self._recalculate_pool_etc()
        self._record_event(
            _EventCode.RESTOCK_STARTED,
            row_id,
            {"picker_id": picker.picker_id},
        )
        self.state_version += 1
        travel = (
            abs((picker.row_id if picker.row_id is not None else 0) - row_id)
            / self.store_config.timing.picker_speed_cells_per_second
        )
        duration = travel + self.store_config.restocking.restock_duration_seconds
        self.rows[row_id].restock_complete_sim_t = self.clock.sim_t + duration
        self._schedule(
            self.clock.sim_t + duration,
            _EventKind.RESTOCK_COMPLETE,
            row_id,
            picker.picker_id,
        )

    def _complete_restock(self, row_id: int, picker_id: int) -> None:
        if not self.rows[row_id].is_restocking:
            return
        units_added = 0
        for sku_id, assigned_row in enumerate(self.sku_row):
            if assigned_row == row_id:
                addition = min(
                    self.store_config.restocking.units_to_add,
                    self.max_stock[sku_id] - self.stock[sku_id],
                )
                self.stock[sku_id] += addition
                units_added += addition
        self.rows[row_id].is_restocking = False
        self.rows[row_id].restock_complete_sim_t = None
        self.repository.add_restock_event(
            self.run_id,
            row_id,
            self._restock_started_sim_t.pop(row_id),
            units_added,
            picker_id=picker_id,
            completed_sim_t=self.clock.sim_t,
        )
        self._record_event(_EventCode.RESTOCK_COMPLETED, row_id)
        self.state_version += 1
        for order_id in self._paused_orders.pop(row_id, []):
            if self.order_codes.get(order_id) == _OrderCode.PAUSED:
                self.order_codes[order_id] = _OrderCode.PENDING
                self.order_reasons[order_id] = None
                self._record_event(_EventCode.ORDER_RESUMED, order_id)
                self._persist_order(order_id)
                if order_id not in self.pending_pool:
                    self.pending_pool.append(order_id)
        picker = self.pickers[picker_id]
        picker.is_busy = False
        picker.order_id = None
        self._picker_orders[picker_id] = None
        self._restock_picker.pop(row_id, None)
        self._pool_dirty = True
        for order_id in tuple(self._retry_scheduled):
            self._schedule(self.clock.sim_t, _EventKind.STOCK_RETRY, order_id)
        self._dispatch()

    def _delay_order(self, picker_id: int, order_id: int, row_id: int) -> None:
        picker = self.pickers[picker_id]
        self._picker_tokens[picker_id] += 1
        picker.is_busy = False
        picker.order_id = None
        self._picker_orders[picker_id] = None
        self.order_delays[order_id] += 1
        delay_count = self.order_delays[order_id]
        if delay_count > self.max_delay_retries:
            self._set_order_code(order_id, _OrderCode.FAILED, "out_of_stock")
            self._record_event(
                _EventCode.ORDER_FAILED,
                order_id,
                {"delay_count": delay_count},
                "out_of_stock",
            )
        else:
            self._set_order_code(order_id, _OrderCode.DELAYED, "out_of_stock")
            self._record_event(
                _EventCode.ORDER_DELAYED,
                order_id,
                {"delay_count": delay_count, "row_idx": row_id},
                "out_of_stock",
            )
            self._retry_scheduled.add(order_id)
            if self.rows[row_id].is_restocking:
                self.pending_pool.append(order_id)
            else:
                self._start_restock(row_id)
                retry_t = self.rows[row_id].restock_complete_sim_t
                if retry_t is None:
                    retry_t = (
                        self.clock.sim_t
                        + self.store_config.restocking.restock_duration_seconds
                    )
                self._schedule(retry_t, _EventKind.STOCK_RETRY, order_id)
        self.state_version += 1
        self._dispatch()

    def _retry_order(self, order_id: int, token: int) -> None:
        del token
        if order_id not in self._retry_scheduled:
            return
        order = self.orders.get(order_id)
        if order is None or self.order_codes[order_id] != _OrderCode.DELAYED:
            self._retry_scheduled.discard(order_id)
            return
        if any(self.stock[sku_id] <= 0 for sku_id in order.sku_ids):
            if self.order_delays[order_id] >= self.max_delay_retries:
                self._retry_scheduled.discard(order_id)
                self._set_order_code(order_id, _OrderCode.FAILED, "out_of_stock")
                self._record_event(
                    _EventCode.ORDER_FAILED,
                    order_id,
                    {"delay_count": self.order_delays[order_id]},
                    "out_of_stock",
                )
            else:
                next_row = next(
                    self.sku_row[sku_id]
                    for sku_id in order.sku_ids
                    if self.stock[sku_id] <= 0
                )
                self._start_restock(next_row)
                retry_at = self.rows[next_row].restock_complete_sim_t
                self._schedule(
                    retry_at or (self.clock.sim_t + 1.0),
                    _EventKind.STOCK_RETRY,
                    order_id,
                )
            return
        self._retry_scheduled.discard(order_id)
        self.order_codes[order_id] = _OrderCode.PENDING
        self.order_reasons[order_id] = None
        if order_id not in self.pending_pool:
            self.pending_pool.append(order_id)
        self._pool_dirty = True
        self._persist_order(order_id)
        self._dispatch()

    def _finish_order(self, picker_id: int, order_id: int) -> None:
        order = self.orders[order_id]
        order.status = OrderStatus.COMPLETED
        order.completed_sim_t = self.clock.sim_t
        picker = self.pickers[picker_id]
        picker.order_id = None
        picker.is_busy = False
        self._picker_orders[picker_id] = None
        self._set_order_code(order_id, _OrderCode.COMPLETED)
        self._record_event(_EventCode.ORDER_COMPLETED, order_id)
        self.state_version += 1
        self._dispatch()

    def apply_slotting(self, placements: tuple[SKUCell, ...]) -> None:
        self.cells = list(placements)
        self._refresh_lookup_arrays()
        self._pool_dirty = True
        self._recalculate_pool_etc()
        self._record_event(_EventCode.SLOTTING_APPLIED, self.run_id)
        self.state_version += 1

    def update_policy(self, policy: RankingPolicy) -> None:
        self.ranking_policy = policy
        self._pool_dirty = True
        self._recalculate_pool_etc()
        self._dispatch()
        self.state_version += 1

    def state(self, processed_events: int = 0) -> dict[str, object]:
        counters = Counter(int(code) for code in self.order_codes.values())
        return {
            "run_id": self.run_id,
            "seed": self.seed,
            "state_version": self.state_version,
            "sim_t": self.clock.sim_t,
            "running": self.is_running,
            "mode": self.mode,
            "pool_etc_total": round(self.pool_etc_total, 1),
            "processed_events": processed_events,
            "order_counts": {
                "pending": counters[int(_OrderCode.PENDING)]
                + counters[int(_OrderCode.PAUSED)]
                + counters[int(_OrderCode.DELAYED)],
                "picking": counters[int(_OrderCode.PICKING)],
                "completed": counters[int(_OrderCode.COMPLETED)],
                "failed": counters[int(_OrderCode.FAILED)],
            },
            "pickers": [
                {
                    "picker_id": picker.picker_id,
                    "row_idx": picker.row_id,
                    "col_idx": picker.col_id,
                    "order_id": picker.order_id,
                    "is_busy": picker.is_busy,
                }
                for picker in self.pickers
            ],
            "policy": self.ranking_policy.model_dump(),
        }

    def inventory(self) -> list[dict[str, object]]:
        return [
            {
                "sku_id": cell.sku_id,
                "sku_name": self.sku_names[cell.sku_id],
                "row_idx": cell.row_id,
                "col_idx": cell.col_id,
                "stock": self.stock[cell.sku_id],
                "max_stock": self.max_stock[cell.sku_id],
                "is_cooler": self.sku_is_cooler[cell.sku_id],
            }
            for cell in self.cells
        ]

    def order_payload(self, order: OrderRecord) -> dict[str, object]:
        return {
            "order_id": order.order_id,
            "run_id": self.run_id,
            "status": _OrderCode(self.order_codes[order.order_id]).name.lower(),
            "status_code": int(self.order_codes[order.order_id]),
            "sku_ids": list(order.sku_ids),
            "sku_count": len(order.sku_ids),
            "etc_s": order.etc_seconds,
            "delay_count": self.order_delays[order.order_id],
            "reason": self.order_reasons[order.order_id],
            "created_sim_t": order.arrival_sim_t,
            "completed_sim_t": order.completed_sim_t,
        }

    def reset(self) -> None:
        self.is_running = False
        self.repository.flush()
