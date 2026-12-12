"""Order, warehouse inventory, event, and slotting endpoints."""

from typing import Annotated, cast

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from dark_store_sim.engine.runner import SimulationRunner

router = APIRouter(prefix="/api", tags=["warehouse"])


class ManualOrderRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    sku_ids: list[int] = Field(min_length=1)


class SlottingRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    lookback_orders: int | None = Field(default=None, gt=0)


@router.get("/orders")
def list_orders(
    request: Request,
    status: str | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    orders = runner.orders(
        status=status,
        limit=limit,
        offset=offset,
    )
    return {"orders": orders, "limit": limit, "offset": offset}


@router.post("/orders", status_code=201)
def create_order(payload: ManualOrderRequest, request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    if runner.engine is None or not runner.engine.is_running:
        raise HTTPException(status_code=409, detail="no active simulation run")
    try:
        order_id = runner.engine.add_manual_order(payload.sku_ids)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    runner.repository.flush_if_due()
    return runner.engine.order_payload(runner.engine.orders[order_id])


@router.get("/inventory")
def inventory(request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    return {
        "rows": (
            runner.engine.effective_rows
            if runner.engine is not None
            else runner.store_config.layout.rows
        ),
        "cols": runner.store_config.layout.cols,
        "items": runner.inventory(),
    }


@router.get("/restocks")
def restocks(
    request: Request,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    return {"restocks": runner.restocks(limit)}


@router.get("/events")
def events(
    request: Request,
    after_id: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    return {"events": runner.events(after_id, limit)}


@router.post("/slotting/optimize")
def optimize_slotting(
    payload: SlottingRequest,
    request: Request,
) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    try:
        return runner.apply_slotting(payload.lookback_orders)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
