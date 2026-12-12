"""Stage 0 configuration and reference-metric checks."""

import json
from pathlib import Path
from typing import cast

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


def load_json(path: Path) -> dict[str, object]:
    return cast(dict[str, object], json.loads(path.read_text(encoding="utf-8")))


def test_configurations_load_and_have_single_layout_source() -> None:
    store_config = cast(
        dict[str, object],
        yaml.safe_load(
            (ROOT / "config" / "store_config.yaml").read_text(encoding="utf-8")
        ),
    )
    ranking_policy = load_json(ROOT / "config" / "ranking_policy.json")

    layout = cast(dict[str, object], store_config["layout"])
    special_skus = cast(list[str], store_config["special_skus"])
    inventory = cast(list[dict[str, object]], store_config["inventory"])
    generator = cast(dict[str, object], store_config["generator"])
    sku_weights = cast(dict[str, float], generator["sku_popularity_weights"])
    basket_weights = cast(dict[int, float], generator["basket_size_weights"])

    assert layout == {"rows": 6, "cols": 5, "cooler_rule": "last_row"}
    assert special_skus
    assert all(sku in {item["name"] for item in inventory} for sku in special_skus)
    assert set(sku_weights) == {str(item["name"]) for item in inventory}
    assert all(weight > 0 for weight in sku_weights.values())
    assert sum(basket_weights.values()) == pytest.approx(1.0)
    assert not {"layout", "store_layout", "cooler_rows"} & ranking_policy.keys()
    assert set(ranking_policy) == {
        "sku_process_time",
        "row_change_penalty",
        "restock_delay_multiplier",
        "cooler_row_constant",
        "backlog_threshold_seconds",
    }


def test_baseline_formula_references() -> None:
    baseline = load_json(ROOT / "tests" / "fixtures" / "baseline_metrics.json")
    policy = cast(dict[str, float], baseline["etc_policy"])
    etc_cases = cast(list[dict[str, object]], baseline["etc_cases"])

    for case in etc_cases:
        item_count = int(case["item_count"])
        distinct_rows = int(case["distinct_rows"])
        seconds = (
            item_count * policy["sku_process_time"]
            + max(0, distinct_rows - 1) * policy["row_change_penalty"]
            + int(bool(case["cooler_row_touched"])) * policy["cooler_row_constant"]
        )
        if case["restocking_row_touched"]:
            seconds *= policy["restock_delay_multiplier"]
        assert round(seconds, 1) == pytest.approx(case["expected_seconds"])

    store_config = cast(
        dict[str, object],
        yaml.safe_load(
            (ROOT / "config" / "store_config.yaml").read_text(encoding="utf-8")
        ),
    )
    timing = cast(dict[str, float], store_config["timing"])
    manhattan_cases = cast(list[dict[str, object]], baseline["manhattan_cases"])

    for case in manhattan_cases:
        start = cast(list[int], case["start"])
        end = cast(list[int], case["end"])
        distance = abs(start[0] - end[0]) + abs(start[1] - end[1])
        travel_seconds = distance / timing["picker_speed_cells_per_second"]
        assert distance == case["expected_distance_cells"]
        assert travel_seconds == pytest.approx(case["expected_travel_seconds"])

    bounds = cast(
        dict[str, dict[str, float]],
        baseline["legacy_distributional_reference_bounds"],
    )
    generator = cast(dict[str, object], store_config["generator"])
    basket_weights = cast(dict[int, float], generator["basket_size_weights"])
    sku_weights = cast(dict[str, float], generator["sku_popularity_weights"])
    basket_bounds = bounds["basket_size"]
    assert basket_bounds["minimum"] <= min(basket_weights)
    assert basket_bounds["maximum"] >= max(basket_weights)
    probability_bounds = bounds["basket_size_probability"]
    assert all(
        probability_bounds["minimum"] <= probability <= probability_bounds["maximum"]
        for probability in basket_weights.values()
    )
    sku_weight_bounds = bounds["sku_weight"]
    assert all(
        sku_weight_bounds["minimum"] <= weight <= sku_weight_bounds["maximum"]
        for weight in sku_weights.values()
    )
