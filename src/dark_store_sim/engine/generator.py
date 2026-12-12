"""Deterministic weighted generation of compact order records."""

import math
import random
from bisect import bisect_left
from itertools import accumulate, pairwise

type OrderTuple = tuple[int, float, tuple[int, ...]]


class WeightedOrderGenerator:
    """Generate weighted orders using an isolated, seeded random number source."""

    def __init__(
        self,
        seed: int,
        sku_count: int,
        cum_weights: tuple[float, ...] | list[float],
        basket_sizes: tuple[int, ...] | list[int],
        basket_weights: tuple[float, ...] | list[float],
        mean_interarrival_s: float = 60.0,
        peak_window: tuple[float, float] | None = None,
        peak_rate_multiplier: float = 2.0,
    ) -> None:
        if sku_count <= 0:
            raise ValueError("sku_count must be greater than zero")
        if len(cum_weights) != sku_count:
            raise ValueError("cum_weights must contain one entry per SKU")
        if not basket_sizes or len(basket_sizes) != len(basket_weights):
            raise ValueError("basket sizes and weights must be nonempty and aligned")
        if any(size < 1 or size > sku_count for size in basket_sizes):
            raise ValueError("basket sizes must be between 1 and sku_count")
        if any(not math.isfinite(weight) or weight <= 0 for weight in cum_weights):
            raise ValueError("cumulative SKU weights must be finite and positive")
        if any(left >= right for left, right in pairwise(cum_weights)):
            raise ValueError("cum_weights must be strictly increasing")
        if any(not math.isfinite(weight) or weight <= 0 for weight in basket_weights):
            raise ValueError("basket weights must be finite and positive")
        if not math.isfinite(mean_interarrival_s) or mean_interarrival_s <= 0:
            raise ValueError("mean_interarrival_s must be finite and positive")
        if not math.isfinite(peak_rate_multiplier) or peak_rate_multiplier < 1:
            raise ValueError("peak_rate_multiplier must be finite and at least 1")
        if peak_window is not None and (
            len(peak_window) != 2
            or not all(math.isfinite(value) for value in peak_window)
            or peak_window[0] < 0
            or peak_window[0] >= peak_window[1]
        ):
            raise ValueError("peak_window must be an increasing nonnegative pair")

        self._rng = random.Random(seed)
        self._sku_count = sku_count
        self._sku_cum_weights = tuple(cum_weights)
        self._sku_weights = self._differences(self._sku_cum_weights)
        self._basket_sizes = tuple(basket_sizes)
        self._basket_cum_weights = tuple(accumulate(basket_weights))
        self._mean_interarrival_s = mean_interarrival_s
        self._peak_window = peak_window
        self._peak_rate_multiplier = peak_rate_multiplier
        self._next_order_id = 1
        self._last_sim_t = 0.0
        self._has_generated = False

    @staticmethod
    def _differences(cum_weights: tuple[float, ...]) -> tuple[float, ...]:
        previous = 0.0
        weights: list[float] = []
        for cumulative in cum_weights:
            weights.append(cumulative - previous)
            previous = cumulative
        if any(weight <= 0 for weight in weights):
            raise ValueError("cum_weights must represent positive individual weights")
        return tuple(weights)

    def _choose_index(
        self,
        cum_weights: tuple[float, ...] | list[float],
    ) -> int:
        threshold = self._rng.random() * cum_weights[-1]
        return bisect_left(cum_weights, threshold)

    def _draw_basket(self) -> tuple[int, ...]:
        basket_size_index = self._choose_index(self._basket_cum_weights)
        basket_size = self._basket_sizes[basket_size_index]
        available_ids = list(range(self._sku_count))
        available_weights = list(self._sku_weights)
        selected: list[int] = []

        for pick_index in range(basket_size):
            if pick_index == 0:
                cumulative_weights = self._sku_cum_weights
            else:
                cumulative_weights = tuple(accumulate(available_weights))
            selected_index = self._choose_index(cumulative_weights)
            selected.append(available_ids.pop(selected_index))
            available_weights.pop(selected_index)
        return tuple(selected)

    def _next_arrival_sim_t(self) -> float:
        if not self._has_generated:
            self._has_generated = True
            return self._last_sim_t
        mean_interarrival = self._mean_interarrival_s
        if self._peak_window is not None and (
            self._peak_window[0] <= self._last_sim_t < self._peak_window[1]
        ):
            mean_interarrival /= self._peak_rate_multiplier
        self._last_sim_t += self._rng.expovariate(1.0 / mean_interarrival)
        return self._last_sim_t

    def next_batch(
        self,
        count: int,
        start_sim_t: float | None = None,
    ) -> list[OrderTuple]:
        """Return a batch of ``(order_id, arrival_sim_t, sku_ids)`` tuples."""
        if count < 0:
            raise ValueError("count cannot be negative")
        if start_sim_t is not None:
            if not math.isfinite(start_sim_t) or start_sim_t < 0:
                raise ValueError("start_sim_t must be finite and nonnegative")
            if self._has_generated and start_sim_t < self._last_sim_t:
                raise ValueError("start_sim_t cannot precede the last generated order")
            self._last_sim_t = start_sim_t

        orders: list[OrderTuple] = []
        for _ in range(count):
            arrival_sim_t = self._next_arrival_sim_t()
            orders.append((self._next_order_id, arrival_sim_t, self._draw_basket()))
            self._next_order_id += 1
        return orders
