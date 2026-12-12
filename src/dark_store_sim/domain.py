"""Small integer-indexed simulation domain models."""

from dataclasses import dataclass
from enum import IntEnum


class OrderStatus(IntEnum):
    PENDING = 0
    PICKING = 1
    COMPLETED = 2
    FAILED = 3


class EventType(IntEnum):
    ORDER_ARRIVED = 0
    ORDER_STARTED = 1
    SKU_PICKED = 2
    RESTOCK_STARTED = 3
    RESTOCK_COMPLETED = 4
    ORDER_COMPLETED = 5
    ORDER_FAILED = 6


@dataclass(slots=True)
class SKUCell:
    sku_id: int
    row_id: int
    col_id: int
    special: bool = False


@dataclass(slots=True)
class RowState:
    row_id: int
    is_restocking: bool = False
    restock_complete_sim_t: float | None = None


@dataclass(slots=True)
class OrderRecord:
    order_id: int
    arrival_sim_t: float
    sku_ids: tuple[int, ...]
    status: OrderStatus = OrderStatus.PENDING
    etc_seconds: float = 0.0
    completed_sim_t: float | None = None


@dataclass(slots=True)
class PickerState:
    picker_id: int
    row_id: int | None = None
    col_id: int | None = None
    order_id: int | None = None
    is_busy: bool = False


@dataclass(slots=True)
class SimEvent:
    event_id: int
    sim_t: float
    event_type: EventType
    entity_id: int
