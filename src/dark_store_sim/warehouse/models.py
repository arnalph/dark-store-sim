"""Compact SQLAlchemy models for durable simulation state and analytics."""

from sqlalchemy import Boolean, Float, ForeignKey, Index, Integer, String, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Declarative base; importing models does not create a database."""


class SimRun(Base):
    __tablename__ = "sim_runs"

    run_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    seed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    time_scale: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    status_code: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    started_sim_t: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    ended_sim_t: Mapped[float | None] = mapped_column(Float, nullable=True)


class OrderRow(Base):
    __tablename__ = "orders"
    __table_args__ = (
        Index("ix_orders_run_status", "run_id", "status_code"),
        Index("ix_orders_run_created", "run_id", "created_sim_t"),
    )

    run_id: Mapped[int] = mapped_column(
        ForeignKey("sim_runs.run_id", ondelete="CASCADE"), primary_key=True
    )
    order_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    status_code: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    picker_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    sku_ids_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    sku_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    etc_s: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    pick_time_s: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    delay_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    duration_s: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    created_sim_t: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    completed_sim_t: Mapped[float | None] = mapped_column(Float, nullable=True)
    reason: Mapped[str | None] = mapped_column(String(256), nullable=True)
    used_heuristic: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class SimulationEventRow(Base):
    __tablename__ = "simulation_events"
    __table_args__ = (Index("ix_events_run_sim_t", "run_id", "sim_t"),)

    event_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[int] = mapped_column(
        ForeignKey("sim_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    sim_t: Mapped[float] = mapped_column(Float, nullable=False)
    event_code: Mapped[int] = mapped_column(Integer, nullable=False)
    entity_id: Mapped[int] = mapped_column(Integer, nullable=False)
    delta_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    reason: Mapped[str | None] = mapped_column(String(256), nullable=True)


class RestockEventRow(Base):
    __tablename__ = "restock_events"
    __table_args__ = (Index("ix_restocks_run_sim_t", "run_id", "triggered_sim_t"),)

    restock_id: Mapped[int] = mapped_column(
        Integer,
        primary_key=True,
        autoincrement=True,
    )
    run_id: Mapped[int] = mapped_column(
        ForeignKey("sim_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    row_idx: Mapped[int] = mapped_column(Integer, nullable=False)
    picker_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    triggered_sim_t: Mapped[float] = mapped_column(Float, nullable=False)
    completed_sim_t: Mapped[float | None] = mapped_column(Float, nullable=True)
    units_restocked: Mapped[int] = mapped_column(Integer, nullable=False)
    reason: Mapped[str | None] = mapped_column(String(256), nullable=True)


class FactSkuPickRow(Base):
    __tablename__ = "fact_sku_picks"
    __table_args__ = (
        Index("ix_sku_picks_run_sku", "run_id", "sku_id"),
        Index("ix_sku_picks_run_grid", "run_id", "row_idx", "col_idx"),
    )

    pick_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[int] = mapped_column(
        ForeignKey("sim_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    order_id: Mapped[int] = mapped_column(Integer, nullable=False)
    sku_id: Mapped[int] = mapped_column(Integer, nullable=False)
    row_idx: Mapped[int] = mapped_column(Integer, nullable=False)
    col_idx: Mapped[int] = mapped_column(Integer, nullable=False)
    is_cooler: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    was_delayed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    sim_t: Mapped[float] = mapped_column(Float, nullable=False)


class AggMinuteKpiRow(Base):
    __tablename__ = "agg_minute_kpis"

    run_id: Mapped[int] = mapped_column(
        ForeignKey("sim_runs.run_id", ondelete="CASCADE"), primary_key=True
    )
    minute_idx: Mapped[int] = mapped_column(Integer, primary_key=True)
    orders_received: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    orders_completed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    orders_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    avg_pick_duration_s: Mapped[float] = mapped_column(
        Float,
        nullable=False,
        default=0.0,
    )
    restock_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    heuristic_mode_share: Mapped[float] = mapped_column(
        Float,
        nullable=False,
        default=0.0,
    )
