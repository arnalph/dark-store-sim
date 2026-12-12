"""Pure order-ranking calculations."""

from collections.abc import Iterable, Mapping, Sequence, Set

from dark_store_sim.domain import OrderRecord
from dark_store_sim.schemas import RankingPolicy


def calc_etc(
    sku_ids: Sequence[int],
    policy: RankingPolicy,
    sku_rows: Mapping[int, int],
    cooler_row_id: int,
    restocking_row_ids: Set[int],
) -> float:
    """Calculate ETC from line count, distinct rows, cooler access, and restocking."""
    if not sku_ids:
        return 0.0

    missing_skus = set(sku_ids).difference(sku_rows)
    if missing_skus:
        raise ValueError(f"SKU row mapping is missing IDs: {sorted(missing_skus)}")

    rows = {sku_rows[sku_id] for sku_id in sku_ids}
    etc_seconds = (
        len(sku_ids) * policy.sku_process_time
        + max(0, len(rows) - 1) * policy.row_change_penalty
        + int(cooler_row_id in rows) * policy.cooler_row_constant
    )
    if rows.intersection(restocking_row_ids):
        etc_seconds *= policy.restock_delay_multiplier
    return round(etc_seconds, 1)


def pending_pool_etc_total(orders: Iterable[OrderRecord]) -> float:
    """Sum the precomputed ETC values for orders in a pending pool."""
    return sum(order.etc_seconds for order in orders)


def should_use_heuristic(
    pending_pool_etc_seconds: float,
    policy: RankingPolicy,
) -> bool:
    """Return whether pending work has reached the configured ranking threshold."""
    return pending_pool_etc_seconds >= policy.backlog_threshold_seconds
