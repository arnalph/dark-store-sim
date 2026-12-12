"""FastAPI application factory and process lifecycle."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import cast

from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles

from dark_store_sim.api.routes_analytics import router as analytics_router
from dark_store_sim.api.routes_orders import router as orders_router
from dark_store_sim.api.routes_sim import router as simulation_router
from dark_store_sim.engine.runner import SimulationRunner
from dark_store_sim.settings import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create an app; settings and database are initialized during lifespan."""
    app_settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        runner = SimulationRunner(app_settings)
        app.state.runner = runner
        try:
            yield
        finally:
            runner.close()

    app = FastAPI(title="Dark Store Simulation", lifespan=lifespan)
    app.include_router(simulation_router)
    app.include_router(orders_router)
    app.include_router(analytics_router)

    @app.get("/health")
    def health(request: Request) -> dict[str, object]:
        runner = cast(SimulationRunner, request.app.state.runner)
        state = runner.state()
        return {
            "status": "ok",
            "active_run_id": runner.active_run_id,
            "state_version": state["state_version"],
        }

    static_dir = app_settings.static_dir
    if static_dir == Path("static"):
        static_dir = Path(__file__).resolve().parents[1] / "web"
    app.mount("/", StaticFiles(directory=static_dir, html=True), name="static")
    return app


app = create_app()
