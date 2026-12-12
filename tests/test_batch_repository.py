"""Persistence, batching, recovery, analytics, and export repository tests."""

import time
from pathlib import Path

import pytest

from dark_store_sim.domain import OrderStatus
from dark_store_sim.warehouse.exporter import export_parquet
from dark_store_sim.warehouse.repository import WarehouseRepository


def new_repository(
    tmp_path: Path,
    *,
    batch_flush_size: int = 100,
    batch_flush_interval_s: float = 30.0,
) -> WarehouseRepository:
    repository = WarehouseRepository(
        tmp_path / "warehouse.db",
        batch_flush_size=batch_flush_size,
        batch_flush_interval_s=batch_flush_interval_s,
    )
    repository.create_run(1, seed=3)
    return repository


def test_sqlite_wal_and_required_pragmas(tmp_path: Path) -> None:
    repository = new_repository(tmp_path)

    assert repository.journal_mode().lower() == "wal"
    with repository.engine.connect() as connection:
        assert connection.exec_driver_sql("PRAGMA synchronous").scalar_one() == 1
        assert connection.exec_driver_sql("PRAGMA busy_timeout").scalar_one() == 10000

    repository.close()


def test_coalesces_order_updates_and_flushes_by_batch_size(tmp_path: Path) -> None:
    repository = new_repository(tmp_path, batch_flush_size=10)
    repository.upsert_order(
        1,
        10,
        sku_ids=(3, 5),
        created_sim_t=4.0,
        delay_count=1,
        reason="restocking",
    )
    repository.upsert_order(
        1,
        10,
        status_code=int(OrderStatus.FAILED),
        delay_count=2,
        reason="inventory unavailable",
    )

    assert repository.pending_write_count == 1
    assert repository.get_order(1, 10) is None
    assert repository.flush() == 1
    order = repository.get_order(1, 10)
    assert order is not None
    assert order.sku_ids_json == "[3,5]"
    assert order.delay_count == 2
    assert order.reason == "inventory unavailable"

    repository.close()
    batched_repository = new_repository(
        tmp_path / "batch",
        batch_flush_size=2,
    )
    batched_repository.upsert_order(1, 1, created_sim_t=1.0)
    batched_repository.upsert_order(1, 2, created_sim_t=2.0)
    assert batched_repository.pending_write_count == 0
    assert len(batched_repository.recover_orders(1)) == 2
    batched_repository.close()


def test_interval_trigger_and_restart_recovery(tmp_path: Path) -> None:
    repository = new_repository(
        tmp_path,
        batch_flush_interval_s=0.01,
    )
    repository.upsert_order(
        1,
        1,
        status_code=int(OrderStatus.FAILED),
        delay_count=4,
        reason="failed after retries",
    )
    time.sleep(0.02)
    if repository.pending_write_count:
        assert repository.flush_if_due()
    else:
        assert repository.get_order(1, 1) is not None
    repository.upsert_order(
        1,
        2,
        status_code=int(OrderStatus.PENDING),
        delay_count=3,
        reason="waiting for restock",
    )
    repository.flush()
    repository.close()

    restarted = WarehouseRepository(
        tmp_path / "warehouse.db",
        batch_flush_interval_s=30.0,
    )
    delayed = restarted.recover_orders(1)[1]
    failed = restarted.failed_orders(1)
    assert delayed.delay_count == 3
    assert delayed.reason == "waiting for restock"
    assert len(failed) == 1
    assert failed[0].order_id == 1
    assert failed[0].delay_count == 4
    assert failed[0].reason == "failed after retries"
    restarted.close()


def test_group_by_analytics_incremental_queries_and_minute_rollups(
    tmp_path: Path,
) -> None:
    repository = new_repository(tmp_path)
    repository.upsert_order(
        1,
        1,
        status_code=int(OrderStatus.COMPLETED),
        created_sim_t=59.0,
        pick_time_s=30.0,
        used_heuristic=True,
    )
    repository.upsert_order(
        1,
        2,
        status_code=int(OrderStatus.FAILED),
        created_sim_t=61.0,
    )
    repository.add_sku_pick(1, 1, 8, 0, 0, 10.0)
    repository.add_sku_pick(1, 1, 8, 0, 0, 11.0)
    repository.add_sku_pick(1, 2, 9, 1, 2, 61.0)
    repository.add_event(1, 61.0, 4, 2, delta={"status_code": 3})
    repository.add_restock_event(
        1,
        row_idx=1,
        triggered_sim_t=61.0,
        units_restocked=20,
        reason="low inventory",
    )
    repository.flush()

    assert repository.sku_demand(1) == {8: 2, 9: 1}
    assert repository.spatial_heatmap(1) == {(0, 0): 2, (1, 2): 1}
    events = repository.events_since(1)
    restocks = repository.restocks_since(1)
    assert len(events) == 1
    assert events[0].delta_json == '{"status_code":3}'
    assert len(restocks) == 1
    assert restocks[0].reason == "low inventory"
    assert repository.events_since(1, after_event_id=events[0].event_id) == []
    assert repository.restocks_since(1, after_restock_id=restocks[0].restock_id) == []

    rollups = repository.rollup_minute_kpis(1)
    assert [row.minute_idx for row in rollups] == [0, 1]
    assert rollups[0].orders_completed == 1
    assert rollups[0].avg_pick_duration_s == pytest.approx(30.0)
    assert rollups[0].heuristic_mode_share == pytest.approx(1.0)
    assert rollups[1].orders_failed == 1
    assert rollups[1].restock_count == 1

    repository.close()


def test_reset_all_deletes_pending_and_persisted_records(tmp_path: Path) -> None:
    repository = new_repository(tmp_path)
    repository.upsert_order(1, 1, created_sim_t=1.0)
    repository.add_event(1, 1.0, 2, 1)
    repository.add_sku_pick(1, 1, 4, 0, 1, 1.0)

    deleted = repository.reset_all()

    assert deleted["sim_runs"] == 1
    assert deleted["orders"] == 1
    assert deleted["simulation_events"] == 1
    assert deleted["fact_sku_picks"] == 1
    assert repository.list_runs() == []
    repository.close()


def test_chunked_zstd_parquet_export(tmp_path: Path) -> None:
    pyarrow = pytest.importorskip("pyarrow")
    parquet = pytest.importorskip("pyarrow.parquet")
    output_path = tmp_path / "exports" / "facts.parquet"
    rows = ({"sku_id": sku_id, "pick_count": sku_id * 2} for sku_id in range(5))

    result = export_parquet(rows, output_path, max_rows_per_chunk=2)
    table = parquet.read_table(output_path)

    assert result.rows_exported == 5
    assert result.chunks_written == 3
    assert table.num_rows == 5
    assert (
        pyarrow.parquet.read_metadata(output_path).row_group(0).column(0).compression
        == "ZSTD"
    )


def test_exporter_reports_missing_pyarrow_cleanly(tmp_path: Path, monkeypatch) -> None:
    from dark_store_sim.warehouse import exporter

    original_import_module = exporter.import_module

    def import_without_pyarrow(name: str):
        if name.startswith("pyarrow"):
            raise ModuleNotFoundError("pyarrow not installed", name="pyarrow")
        return original_import_module(name)

    monkeypatch.setattr(exporter, "import_module", import_without_pyarrow)
    with pytest.raises(RuntimeError, match="requires pyarrow"):
        export_parquet(
            [{"id": 1}],
            tmp_path / "unused.parquet",
            max_rows_per_chunk=10,
        )
