"""Analytics and chunked Parquet export endpoints."""

from typing import Annotated, cast

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from dark_store_sim.engine.runner import SimulationRunner

router = APIRouter(prefix="/api", tags=["analytics"])


class ParquetExportRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    max_rows_per_chunk: int | None = Field(default=None, gt=0)


@router.get("/analytics/kpis")
def kpis(request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    return {"kpis": runner.kpis()}


@router.get("/analytics/sku-demand")
def sku_demand(
    request: Request,
    lookback_orders: Annotated[int | None, Query(gt=0)] = None,
) -> dict[str, object]:
    del lookback_orders
    runner = cast(SimulationRunner, request.app.state.runner)
    return {"sku_demand": runner.sku_demand()}


@router.get("/analytics/heatmap")
def heatmap(request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    return runner.heatmap()


@router.post("/exports/parquet")
def parquet_export(
    payload: ParquetExportRequest,
    request: Request,
) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    try:
        result = runner.export_orders(payload.max_rows_per_chunk)
    except RuntimeError as exc:
        if "requires pyarrow" in str(exc):
            raise HTTPException(
                status_code=501,
                detail="Parquet export is unavailable; install the export extra.",
            ) from exc
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {
        "path": str(result.path),
        "rows_exported": result.rows_exported,
        "chunks_written": result.chunks_written,
        "gcs_uri": result.gcs_uri,
    }
