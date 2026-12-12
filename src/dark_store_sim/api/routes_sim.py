"""Simulation lifecycle and policy endpoints."""

from typing import cast

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from dark_store_sim.engine.runner import SimulationRunner
from dark_store_sim.schemas import RankingPolicy

router = APIRouter(prefix="/api", tags=["simulation"])


class StartRunRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    seed: int | None = None
    time_scale: float | None = Field(default=None, gt=0)
    reset_existing: bool = False


class StepRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    max_events: int = Field(default=50, gt=0, le=10_000)
    advance_sim_t: float | None = Field(default=None, ge=0)


class PolicyUpdate(RankingPolicy):
    persist: bool = False


class ResetRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    confirm: bool


@router.post("/sim/start")
def start_simulation(payload: StartRunRequest, request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    try:
        return runner.start_run(
            seed=payload.seed,
            time_scale=payload.time_scale,
            reset_existing=payload.reset_existing,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/sim/step")
def step_simulation(payload: StepRequest, request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    try:
        return runner.step(
            max_events=payload.max_events,
            advance_sim_t=payload.advance_sim_t,
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/sim/stop")
def stop_simulation(request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    return runner.stop_run()


@router.get("/sim/state")
def simulation_state(request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    return runner.state()


@router.get("/policy")
def get_policy(request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    return runner.ranking_policy.model_dump()


@router.put("/policy")
def set_policy(payload: PolicyUpdate, request: Request) -> dict[str, object]:
    runner = cast(SimulationRunner, request.app.state.runner)
    policy_fields = payload.model_dump(exclude={"persist"})
    policy = RankingPolicy.model_validate(policy_fields)
    try:
        return runner.update_policy(policy, payload.persist)
    except OSError as exc:
        raise HTTPException(status_code=500, detail="Unable to persist policy") from exc


@router.post("/admin/reset")
def reset_database(payload: ResetRequest, request: Request) -> dict[str, object]:
    if not payload.confirm:
        raise HTTPException(status_code=400, detail="confirm must be true")
    runner = cast(SimulationRunner, request.app.state.runner)
    deleted = runner.reset_database()
    return {"reset": True, "deleted": deleted}
