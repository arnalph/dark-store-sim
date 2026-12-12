"""Reference tests for ETC and backlog threshold calculations."""

import json
from pathlib import Path
from typing import cast

import pytest

from dark_store_sim.domain import OrderRecord
from dark_store_sim.heuristics import (
    calc_etc,
    pending_pool_etc_total,
    should_use_heuristic,
)
from dark_store_sim.schemas import RankingPolicy, load_ranking_policy

ROOT = Path(__file__).resolve().parents[1]


def load_baseline() -> dict[str, object]:
    path = ROOT / "tests" / "fixtures" / "baseline_metrics.json"
    return cast(dict[str, object], json.loads(path.read_text(encoding="utf-8")))


def test_etc_matches_baseline_fixture() -> None:
    policy = load_ranking_policy(ROOT / "config" / "ranking_policy.json")
    baseline = load_baseline()
    cases = cast(list[dict[str, object]], baseline["etc_cases"])

    for case in cases:
        item_count = int(case["item_count"])
        distinct_rows = int(case["distinct_rows"])
        cooler_touched = bool(case["cooler_row_touched"])
        rows = list(range(distinct_rows))
        if cooler_touched:
            rows[-1] = 5
        sku_ids = tuple(range(item_count))
        sku_rows = {sku_id: rows[sku_id % distinct_rows] for sku_id in sku_ids}
        restocking_rows = {rows[0]} if case["restocking_row_touched"] else set()

        assert calc_etc(
            sku_ids,
            policy,
            sku_rows,
            cooler_row_id=5,
            restocking_row_ids=restocking_rows,
        ) == pytest.approx(case["expected_seconds"])


def test_backlog_threshold_switches_at_configured_boundary() -> None:
    policy = RankingPolicy(
        sku_process_time=8.5,
        row_change_penalty=12.0,
        restock_delay_multiplier=2.8,
        cooler_row_constant=15.0,
        backlog_threshold_seconds=180.0,
    )

    assert not should_use_heuristic(179.9, policy)
    assert should_use_heuristic(180.0, policy)
    assert should_use_heuristic(180.1, policy)


def test_pending_pool_total_sums_precomputed_etc() -> None:
    orders = [
        OrderRecord(1, 0.0, (1,), etc_seconds=8.5),
        OrderRecord(2, 1.0, (2, 3), etc_seconds=44.0),
    ]

    assert pending_pool_etc_total(orders) == pytest.approx(52.5)
