"""End-to-end tests for the Stage 3 API and deterministic simulation runner."""

from pathlib import Path

from fastapi.testclient import TestClient

from dark_store_sim.api.app import create_app
from dark_store_sim.settings import Settings

ROOT = Path(__file__).resolve().parents[1]


def make_client(tmp_path: Path) -> TestClient:
    settings = Settings(
        db_path=tmp_path / "api.db",
        config_dir=ROOT / "config",
        export_dir=tmp_path / "exports",
        static_dir=ROOT / "src" / "dark_store_sim" / "web",
        batch_flush_size=10_000,
        batch_flush_interval_s=60.0,
    )
    return TestClient(create_app(settings))


def run_seeded_session(client: TestClient, seed: int) -> dict[str, object]:
    started = client.post(
        "/api/sim/start",
        json={"seed": seed, "time_scale": 1.0, "reset_existing": True},
    )
    assert started.status_code == 200
    step = client.post("/api/sim/step", json={"max_events": 100})
    assert step.status_code == 200
    state = client.get("/api/sim/state").json()
    return {
        "sim_t": state["sim_t"],
        "order_counts": state["order_counts"],
        "inventory": client.get("/api/inventory").json()["items"],
    }


def test_root_health_and_deterministic_start_step_replay(tmp_path: Path) -> None:
    with make_client(tmp_path) as client:
        root = client.get("/")
        assert root.status_code == 200
        assert "Dark Store Simulation" in root.text
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"

        first = run_seeded_session(client, 2026)
        replay = run_seeded_session(client, 2026)
        assert first == replay
        assert first["sim_t"] > 0
        assert first["order_counts"]["completed"] > 0


def test_orders_inventory_restocks_events_and_slotting(tmp_path: Path) -> None:
    with make_client(tmp_path) as client:
        started = client.post("/api/sim/start", json={"seed": 12})
        assert started.status_code == 200
        engine = client.app.state.runner.engine
        assert engine is not None
        depleted_sku = next(
            cell.sku_id
            for cell in engine.cells
            if not engine.sku_is_cooler[cell.sku_id]
        )
        engine.stock[depleted_sku] = 0
        manual_order = client.post(
            "/api/orders",
            json={"sku_ids": [depleted_sku]},
        )
        assert manual_order.status_code == 201
        state = client.post("/api/sim/step", json={"max_events": 250}).json()
        assert state["order_counts"]["completed"] > 0

        inventory_response = client.get("/api/inventory")
        inventory = inventory_response.json()
        assert len(inventory["items"]) == 31
        cooler_before = {
            item["sku_id"]: (item["row_idx"], item["col_idx"])
            for item in inventory["items"]
            if item["is_cooler"]
        }

        orders = client.get("/api/orders?limit=500").json()["orders"]
        assert orders
        assert all("delay_count" in order and "reason" in order for order in orders)
        restocks = client.get("/api/restocks").json()["restocks"]
        events = client.get("/api/events?after_id=0&limit=1000").json()["events"]
        assert restocks
        assert all(
            restock["completed_sim_t"] > restock["triggered_sim_t"]
            for restock in restocks
        )
        assert events
        event_codes = {event["event_code"] for event in events}
        assert {3, 4, 9} <= event_codes
        assert client.get("/api/events?after_id=999999").json()["events"] == []

        slotting = client.post("/api/slotting/optimize", json={})
        assert slotting.status_code == 200
        assert "efficiency_gain" in slotting.json()
        inventory_after = client.get("/api/inventory").json()["items"]
        cooler_after = {
            item["sku_id"]: (item["row_idx"], item["col_idx"])
            for item in inventory_after
            if item["is_cooler"]
        }
        assert cooler_after == cooler_before


def test_analytics_and_two_step_reset(tmp_path: Path) -> None:
    with make_client(tmp_path) as client:
        client.post("/api/sim/start", json={"seed": 18})
        assert client.post("/api/sim/step", json={"max_events": 100}).status_code == 200
        assert "kpis" in client.get("/api/analytics/kpis").json()
        demand = client.get("/api/analytics/sku-demand").json()["sku_demand"]
        assert demand
        heatmap = client.get("/api/analytics/heatmap").json()
        assert heatmap["rows"] >= 6
        assert len(heatmap["cells"]) == heatmap["rows"] * heatmap["cols"]

        rejected = client.post("/api/admin/reset", json={"confirm": False})
        assert rejected.status_code == 400
        reset = client.post("/api/admin/reset", json={"confirm": True})
        assert reset.status_code == 200
        assert reset.json()["reset"] is True
        assert client.get("/api/orders").json()["orders"] == []
        assert client.get("/health").json()["active_run_id"] is None


def test_parquet_export_handles_optional_dependency(tmp_path: Path) -> None:
    with make_client(tmp_path) as client:
        client.post("/api/sim/start", json={"seed": 5})
        client.post("/api/sim/step", json={"max_events": 25})
        result = client.post("/api/exports/parquet", json={})

        if result.status_code == 501:
            assert "install the export extra" in result.json()["detail"]
        else:
            assert result.status_code == 200
            assert result.json()["rows_exported"] > 0
