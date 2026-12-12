"""Determinism and weighted-distribution tests for order generation."""

import random
from itertools import accumulate

import pytest

from dark_store_sim.engine.generator import WeightedOrderGenerator


def make_generator(seed: int) -> WeightedOrderGenerator:
    sku_weights = (1.0, 2.0, 4.0, 8.0)
    return WeightedOrderGenerator(
        seed=seed,
        sku_count=len(sku_weights),
        cum_weights=tuple(accumulate(sku_weights)),
        basket_sizes=(1, 2, 3),
        basket_weights=(0.2, 0.5, 0.3),
        mean_interarrival_s=10.0,
        peak_window=(20.0, 40.0),
    )


def test_generator_replays_identically_and_uses_compact_tuples() -> None:
    first = make_generator(73).next_batch(50, start_sim_t=3.0)
    replay = make_generator(73).next_batch(50, start_sim_t=3.0)

    assert first == replay
    assert all(
        isinstance(order_id, int)
        and isinstance(arrival_sim_t, float)
        and isinstance(sku_ids, tuple)
        for order_id, arrival_sim_t, sku_ids in first
    )
    assert all(len(sku_ids) == len(set(sku_ids)) for _, _, sku_ids in first)


def test_generator_preserves_global_random_state() -> None:
    state = random.getstate()
    make_generator(91).next_batch(100, start_sim_t=0.0)

    assert random.getstate() == state


def test_generator_preserves_popularity_skew() -> None:
    orders = make_generator(13).next_batch(5000, start_sim_t=0.0)
    frequencies = [0] * 4
    basket_sizes = [0] * 4
    for _, _, sku_ids in orders:
        basket_sizes[len(sku_ids)] += 1
        for sku_id in sku_ids:
            frequencies[sku_id] += 1

    assert frequencies[3] > frequencies[2] > frequencies[1] > frequencies[0]
    assert basket_sizes[2] > basket_sizes[3] > basket_sizes[1]


def test_peak_window_increases_arrival_rate_at_supplied_simulation_time() -> None:
    baseline = make_generator(57).next_batch(2, start_sim_t=10.0)
    peak_generator = WeightedOrderGenerator(
        seed=57,
        sku_count=4,
        cum_weights=(1.0, 3.0, 7.0, 15.0),
        basket_sizes=(1, 2, 3),
        basket_weights=(0.2, 0.5, 0.3),
        mean_interarrival_s=10.0,
        peak_window=(0.0, 100.0),
        peak_rate_multiplier=2.0,
    )
    peak = peak_generator.next_batch(2, start_sim_t=10.0)

    assert peak[1][1] - peak[0][1] == pytest.approx(
        (baseline[1][1] - baseline[0][1]) / 2
    )


def test_generator_rejects_rewinding_batch_start() -> None:
    generator = make_generator(29)
    generator.next_batch(2, start_sim_t=10.0)

    try:
        generator.next_batch(1, start_sim_t=0.0)
    except ValueError as error:
        assert "cannot precede" in str(error)
    else:
        raise AssertionError("generator accepted a backward start time")
