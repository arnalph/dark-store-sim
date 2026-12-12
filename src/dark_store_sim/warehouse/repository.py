"""SQLite WAL repository with a coalescing, write-behind transaction buffer."""

import json
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from sqlalchemy import (
    Engine,
    Float,
    Integer,
    case,
    cast,
    create_engine,
    delete,
    event,
    func,
    select,
)
from sqlalchemy.engine import URL
from sqlalchemy.orm import Session, sessionmaker

from dark_store_sim.domain import OrderStatus
from dark_store_sim.warehouse.models import (
    AggMinuteKpiRow,
    Base,
    FactSkuPickRow,
    OrderRow,
    RestockEventRow,
    SimRun,
    SimulationEventRow,
)

_ORDER_DEFAULTS: dict[str, object] = {
    "status_code": int(OrderStatus.PENDING),
    "picker_id": None,
    "sku_ids_json": "[]",
    "sku_count": 0,
    "etc_s": 0.0,
    "pick_time_s": 0.0,
    "delay_count": 0,
    "duration_s": 0.0,
    "created_sim_t": 0.0,
    "completed_sim_t": None,
    "reason": None,
    "used_heuristic": False,
}
_ORDER_FIELDS = set(_ORDER_DEFAULTS)


class WarehouseRepository:
    """Persist compact simulation state and aggregate analytics in SQLite."""

    def __init__(
        self,
        db_path: Path,
        batch_flush_size: int = 100,
        batch_flush_interval_s: float = 1.0,
    ) -> None:
        if batch_flush_size <= 0:
            raise ValueError("batch_flush_size must be greater than zero")
        if batch_flush_interval_s <= 0:
            raise ValueError("batch_flush_interval_s must be greater than zero")

        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.batch_flush_size = batch_flush_size
        self.batch_flush_interval_s = batch_flush_interval_s
        self.engine: Engine = create_engine(
            URL.create("sqlite", database=str(self.db_path)),
            connect_args={"check_same_thread": False},
        )
        self._install_sqlite_pragmas()
        self._session_factory: sessionmaker[Session] = sessionmaker(
            bind=self.engine,
            expire_on_commit=False,
        )
        self.init_db()
        self._pending_orders: dict[tuple[int, int], dict[str, object]] = {}
        self._pending_events: list[dict[str, object]] = []
        self._pending_restocks: list[dict[str, object]] = []
        self._pending_picks: list[dict[str, object]] = []
        self._last_flush_at = time.monotonic()

    def init_db(self) -> None:
        """Create schema objects explicitly during repository initialization."""
        Base.metadata.create_all(self.engine)

    def _install_sqlite_pragmas(self) -> None:
        @event.listens_for(self.engine, "connect")
        def set_pragmas(
            dbapi_connection: Any,
            connection_record: Any,
        ) -> None:
            del connection_record
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA synchronous=NORMAL")
            cursor.execute("PRAGMA busy_timeout=10000")
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.close()

    @property
    def pending_write_count(self) -> int:
        return (
            len(self._pending_orders)
            + len(self._pending_events)
            + len(self._pending_restocks)
            + len(self._pending_picks)
        )

    def journal_mode(self) -> str:
        with self.engine.connect() as connection:
            return str(connection.exec_driver_sql("PRAGMA journal_mode").scalar_one())

    def create_run(
        self,
        run_id: int,
        *,
        seed: int = 0,
        time_scale: float = 1.0,
        started_sim_t: float = 0.0,
        status_code: int = 0,
    ) -> SimRun:
        with self._session_factory.begin() as session:
            run = session.get(SimRun, run_id)
            if run is None:
                run = SimRun(run_id=run_id)
                session.add(run)
            run.seed = seed
            run.time_scale = time_scale
            run.started_sim_t = started_sim_t
            run.status_code = status_code
        return run

    def upsert_order(self, run_id: int, order_id: int, **fields: object) -> None:
        """Coalesce updates to a run/order pair until the next buffer flush."""
        values = dict(fields)
        if "sku_ids" in values:
            sku_ids = values.pop("sku_ids")
            if not isinstance(sku_ids, (list, tuple)):
                raise TypeError("sku_ids must be a list or tuple of integer IDs")
            values["sku_ids_json"] = json.dumps(
                sku_ids,
                separators=(",", ":"),
            )
            values.setdefault("sku_count", len(sku_ids))
        unknown = set(values).difference(_ORDER_FIELDS)
        if unknown:
            raise ValueError(f"unknown order fields: {sorted(unknown)}")
        if values.get("reason") == "":
            values["reason"] = None

        self._flush_if_interval_elapsed()
        key = (run_id, order_id)
        pending = self._pending_orders.setdefault(key, {})
        pending.update(values)
        self._flush_if_needed()

    def add_event(
        self,
        run_id: int,
        sim_t: float,
        event_code: int,
        entity_id: int,
        *,
        delta: Mapping[str, object] | str | None = None,
        reason: str | None = None,
    ) -> None:
        delta_json = (
            json.dumps(delta, separators=(",", ":"))
            if isinstance(delta, Mapping)
            else delta
        )
        self._enqueue(
            self._pending_events,
            {
                "run_id": run_id,
                "sim_t": sim_t,
                "event_code": event_code,
                "entity_id": entity_id,
                "delta_json": delta_json,
                "reason": reason or None,
            },
        )

    def add_restock_event(
        self,
        run_id: int,
        row_idx: int,
        triggered_sim_t: float,
        units_restocked: int,
        *,
        picker_id: int | None = None,
        completed_sim_t: float | None = None,
        reason: str | None = None,
    ) -> None:
        self._enqueue(
            self._pending_restocks,
            {
                "run_id": run_id,
                "row_idx": row_idx,
                "picker_id": picker_id,
                "triggered_sim_t": triggered_sim_t,
                "completed_sim_t": completed_sim_t,
                "units_restocked": units_restocked,
                "reason": reason or None,
            },
        )

    def add_sku_pick(
        self,
        run_id: int,
        order_id: int,
        sku_id: int,
        row_idx: int,
        col_idx: int,
        sim_t: float,
        *,
        is_cooler: bool = False,
        was_delayed: bool = False,
    ) -> None:
        self._enqueue(
            self._pending_picks,
            {
                "run_id": run_id,
                "order_id": order_id,
                "sku_id": sku_id,
                "row_idx": row_idx,
                "col_idx": col_idx,
                "is_cooler": is_cooler,
                "was_delayed": was_delayed,
                "sim_t": sim_t,
            },
        )

    def _enqueue(
        self,
        buffer: list[dict[str, object]],
        values: dict[str, object],
    ) -> None:
        self._flush_if_interval_elapsed()
        buffer.append(values)
        self._flush_if_needed()

    def _flush_if_interval_elapsed(self) -> bool:
        if (
            self.pending_write_count
            and time.monotonic() - self._last_flush_at >= self.batch_flush_interval_s
        ):
            self.flush()
            return True
        return False

    def _flush_if_needed(self) -> None:
        if self.pending_write_count >= self.batch_flush_size or (
            self.pending_write_count
            and time.monotonic() - self._last_flush_at >= self.batch_flush_interval_s
        ):
            self.flush()

    def flush_if_due(self) -> bool:
        """Flush buffered writes when the configured time interval has elapsed."""
        return self._flush_if_interval_elapsed()

    def flush(self) -> int:
        """Persist the current buffer in one transaction and return row writes."""
        count = self.pending_write_count
        if count == 0:
            self._last_flush_at = time.monotonic()
            return 0

        with self._session_factory.begin() as session:
            for (run_id, order_id), pending_values in self._pending_orders.items():
                row = session.get(OrderRow, (run_id, order_id))
                if row is None:
                    row = OrderRow(run_id=run_id, order_id=order_id)
                    for field_name, value in _ORDER_DEFAULTS.items():
                        setattr(row, field_name, value)
                    session.add(row)
                for field_name, value in pending_values.items():
                    setattr(row, field_name, value)

            for values in self._pending_events:
                event_row = SimulationEventRow()
                for field_name, value in values.items():
                    setattr(event_row, field_name, value)
                session.add(event_row)

            for values in self._pending_restocks:
                restock_row = RestockEventRow()
                for field_name, value in values.items():
                    setattr(restock_row, field_name, value)
                session.add(restock_row)

            for values in self._pending_picks:
                pick_row = FactSkuPickRow()
                for field_name, value in values.items():
                    setattr(pick_row, field_name, value)
                session.add(pick_row)

        self._pending_orders.clear()
        self._pending_events.clear()
        self._pending_restocks.clear()
        self._pending_picks.clear()
        self._last_flush_at = time.monotonic()
        return count

    def get_order(self, run_id: int, order_id: int) -> OrderRow | None:
        self.flush_if_due()
        with self._session_factory() as session:
            return session.get(OrderRow, (run_id, order_id))

    def recover_orders(self, run_id: int) -> list[OrderRow]:
        """Load persisted orders with delay counts and reasons intact."""
        self.flush_if_due()
        with self._session_factory() as session:
            return list(
                session.scalars(
                    select(OrderRow)
                    .where(OrderRow.run_id == run_id)
                    .order_by(OrderRow.order_id)
                )
            )

    def iter_order_export_rows(
        self,
        run_id: int,
        batch_size: int = 1000,
    ) -> Iterator[dict[str, object]]:
        """Stream compact order records for bounded Parquet export."""
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero")
        query = (
            select(OrderRow)
            .where(OrderRow.run_id == run_id)
            .order_by(OrderRow.order_id)
            .execution_options(yield_per=batch_size)
        )
        with self._session_factory() as session:
            for row in session.scalars(query):
                yield {
                    "run_id": row.run_id,
                    "order_id": row.order_id,
                    "status_code": row.status_code,
                    "picker_id": row.picker_id,
                    "sku_ids_json": row.sku_ids_json,
                    "sku_count": row.sku_count,
                    "etc_s": row.etc_s,
                    "delay_count": row.delay_count,
                    "duration_s": row.duration_s,
                    "created_sim_t": row.created_sim_t,
                    "completed_sim_t": row.completed_sim_t,
                    "reason": row.reason,
                }

    def failed_orders(self, run_id: int) -> list[OrderRow]:
        """Recover failed orders after process restart."""
        self.flush_if_due()
        with self._session_factory() as session:
            return list(
                session.scalars(
                    select(OrderRow)
                    .where(
                        OrderRow.run_id == run_id,
                        OrderRow.status_code == int(OrderStatus.FAILED),
                    )
                    .order_by(OrderRow.order_id)
                )
            )

    def sku_demand(self, run_id: int) -> dict[int, int]:
        """Return SQL GROUP BY pick counts for each SKU in a run."""
        self.flush_if_due()
        query = (
            select(FactSkuPickRow.sku_id, func.count(FactSkuPickRow.pick_id))
            .where(FactSkuPickRow.run_id == run_id)
            .group_by(FactSkuPickRow.sku_id)
        )
        with self._session_factory() as session:
            return {
                int(sku_id): int(pick_count)
                for sku_id, pick_count in session.execute(query)
            }

    def spatial_heatmap(self, run_id: int) -> dict[tuple[int, int], int]:
        """Return pick-count totals grouped by warehouse grid coordinates."""
        self.flush_if_due()
        query = (
            select(
                FactSkuPickRow.row_idx,
                FactSkuPickRow.col_idx,
                func.count(FactSkuPickRow.pick_id),
            )
            .where(FactSkuPickRow.run_id == run_id)
            .group_by(FactSkuPickRow.row_idx, FactSkuPickRow.col_idx)
        )
        with self._session_factory() as session:
            return {
                (int(row_idx), int(col_idx)): int(pick_count)
                for row_idx, col_idx, pick_count in session.execute(query)
            }

    def events_since(
        self,
        run_id: int,
        after_event_id: int = 0,
        limit: int = 1000,
    ) -> list[SimulationEventRow]:
        self.flush_if_due()
        query = (
            select(SimulationEventRow)
            .where(
                SimulationEventRow.run_id == run_id,
                SimulationEventRow.event_id > after_event_id,
            )
            .order_by(SimulationEventRow.event_id)
            .limit(limit)
        )
        with self._session_factory() as session:
            return list(session.scalars(query))

    def restocks_since(
        self,
        run_id: int,
        after_restock_id: int = 0,
        limit: int = 1000,
    ) -> list[RestockEventRow]:
        self.flush_if_due()
        query = (
            select(RestockEventRow)
            .where(
                RestockEventRow.run_id == run_id,
                RestockEventRow.restock_id > after_restock_id,
            )
            .order_by(RestockEventRow.restock_id)
            .limit(limit)
        )
        with self._session_factory() as session:
            return list(session.scalars(query))

    def rollup_minute_kpis(self, run_id: int) -> list[AggMinuteKpiRow]:
        """Rebuild per-minute order/restock aggregates for a run."""
        self.flush()
        order_minute = cast(OrderRow.created_sim_t / 60.0, Integer).label("minute_idx")
        order_query = (
            select(
                order_minute,
                func.count(OrderRow.order_id),
                func.sum(
                    case(
                        (OrderRow.status_code == int(OrderStatus.COMPLETED), 1),
                        else_=0,
                    )
                ),
                func.sum(
                    case(
                        (OrderRow.status_code == int(OrderStatus.FAILED), 1),
                        else_=0,
                    )
                ),
                func.avg(
                    case(
                        (
                            OrderRow.status_code == int(OrderStatus.COMPLETED),
                            OrderRow.pick_time_s,
                        ),
                        else_=None,
                    )
                ),
                func.avg(cast(OrderRow.used_heuristic, Float)),
            )
            .where(OrderRow.run_id == run_id)
            .group_by(order_minute)
        )
        restock_minute = cast(
            RestockEventRow.triggered_sim_t / 60.0,
            Integer,
        ).label("minute_idx")
        restock_query = (
            select(restock_minute, func.count(RestockEventRow.restock_id))
            .where(RestockEventRow.run_id == run_id)
            .group_by(restock_minute)
        )

        rollups: dict[int, dict[str, int | float]] = {}
        with self._session_factory() as session:
            for (
                minute_idx,
                received,
                completed,
                failed,
                avg_pick,
                heuristic_share,
            ) in session.execute(order_query):
                rollups[int(minute_idx)] = {
                    "orders_received": int(received),
                    "orders_completed": int(completed or 0),
                    "orders_failed": int(failed or 0),
                    "avg_pick_duration_s": float(avg_pick or 0.0),
                    "restock_count": 0,
                    "heuristic_mode_share": float(heuristic_share or 0.0),
                }
            for minute_idx, restock_count in session.execute(restock_query):
                values = rollups.setdefault(
                    int(minute_idx),
                    {
                        "orders_received": 0,
                        "orders_completed": 0,
                        "orders_failed": 0,
                        "avg_pick_duration_s": 0.0,
                        "restock_count": 0,
                        "heuristic_mode_share": 0.0,
                    },
                )
                values["restock_count"] = int(restock_count)

        with self._session_factory.begin() as session:
            session.execute(
                delete(AggMinuteKpiRow).where(AggMinuteKpiRow.run_id == run_id)
            )
            for minute_idx, values in sorted(rollups.items()):
                row = AggMinuteKpiRow(run_id=run_id, minute_idx=minute_idx)
                for field_name, value in values.items():
                    setattr(row, field_name, value)
                session.add(row)
        return self.minute_kpis(run_id)

    def minute_kpis(self, run_id: int) -> list[AggMinuteKpiRow]:
        with self._session_factory() as session:
            return list(
                session.scalars(
                    select(AggMinuteKpiRow)
                    .where(AggMinuteKpiRow.run_id == run_id)
                    .order_by(AggMinuteKpiRow.minute_idx)
                )
            )

    def list_runs(self) -> list[SimRun]:
        with self._session_factory() as session:
            return list(session.scalars(select(SimRun).order_by(SimRun.run_id)))

    def finish_run(self, run_id: int, ended_sim_t: float, status_code: int) -> None:
        with self._session_factory.begin() as session:
            run = session.get(SimRun, run_id)
            if run is not None:
                run.ended_sim_t = ended_sim_t
                run.status_code = status_code

    def reset_all(self) -> dict[str, int]:
        """Flush pending writes, then delete dependent tables before runs."""
        self.flush()
        models = (
            AggMinuteKpiRow,
            FactSkuPickRow,
            RestockEventRow,
            SimulationEventRow,
            OrderRow,
            SimRun,
        )
        deleted: dict[str, int] = {}
        with self._session_factory.begin() as session:
            for model in models:
                result = session.execute(delete(model))
                deleted[model.__tablename__] = int(getattr(result, "rowcount", 0) or 0)
        return deleted

    def close(self) -> None:
        self.flush()
        self.engine.dispose()
