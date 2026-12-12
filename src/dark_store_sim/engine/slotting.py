"""Popularity-weighted Golden Zone slotting optimizer."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from dark_store_sim.domain import SKUCell


@dataclass(frozen=True, slots=True)
class SlottingResult:
    placements: tuple[SKUCell, ...]
    stock_by_sku: dict[int, int]
    efficiency_gain: float
    before_travel: float
    after_travel: float


def optimize_slotting(
    sku_cells: Sequence[SKUCell],
    pick_counts: Mapping[int, int],
    *,
    rows: int,
    cols: int,
    cooler_row_id: int | None = None,
    stock_by_sku: Mapping[int, int] | None = None,
) -> SlottingResult:
    """Place popular non-cooler SKUs in the nearest existing slots to the origin.

    ``efficiency_gain`` is the percentage reduction in demand-weighted Manhattan
    travel distance from ``(0, 0)``. Cooler-row locations are never changed.
    """
    if rows <= 0 or cols <= 0:
        raise ValueError("rows and cols must be greater than zero")
    cooler_row = rows - 1 if cooler_row_id is None else cooler_row_id
    if not 0 <= cooler_row < rows:
        raise ValueError("cooler_row_id must identify a row in the layout")
    if len({cell.sku_id for cell in sku_cells}) != len(sku_cells):
        raise ValueError("each SKU must have one warehouse cell")

    sku_ids = {cell.sku_id for cell in sku_cells}
    if any(sku_id not in sku_ids for sku_id in pick_counts):
        raise ValueError("pick counts cannot reference unknown SKUs")
    if any(count < 0 for count in pick_counts.values()):
        raise ValueError("pick counts cannot be negative")
    for cell in sku_cells:
        if not (0 <= cell.row_id < rows and 0 <= cell.col_id < cols):
            raise ValueError(f"SKU {cell.sku_id} has an out-of-layout position")

    if stock_by_sku is None:
        stock = {sku_id: 0 for sku_id in sku_ids}
    else:
        if set(stock_by_sku) != sku_ids:
            raise ValueError("stock_by_sku must contain exactly the configured SKUs")
        if any(units < 0 for units in stock_by_sku.values()):
            raise ValueError("stock counts cannot be negative")
        stock = dict(stock_by_sku)

    movable_cells = [cell for cell in sku_cells if cell.row_id != cooler_row]
    sorted_skus = sorted(
        movable_cells,
        key=lambda cell: (-pick_counts.get(cell.sku_id, 0), cell.sku_id),
    )
    sorted_slots = sorted(
        ((cell.row_id, cell.col_id) for cell in movable_cells),
        key=lambda position: (position[0] + position[1], position[0], position[1]),
    )
    new_positions = {
        cell.sku_id: position
        for cell, position in zip(sorted_skus, sorted_slots, strict=True)
    }

    placements = tuple(
        SKUCell(
            sku_id=cell.sku_id,
            row_id=(
                cell.row_id
                if cell.row_id == cooler_row
                else new_positions[cell.sku_id][0]
            ),
            col_id=(
                cell.col_id
                if cell.row_id == cooler_row
                else new_positions[cell.sku_id][1]
            ),
            special=cell.special,
        )
        for cell in sku_cells
    )

    def travel_cost(cells: Sequence[SKUCell]) -> float:
        return float(
            sum(
                pick_counts.get(cell.sku_id, 0) * (cell.row_id + cell.col_id)
                for cell in cells
            )
        )

    before_travel = travel_cost(sku_cells)
    after_travel = travel_cost(placements)
    efficiency_gain = (
        0.0
        if before_travel == 0
        else (before_travel - after_travel) / before_travel * 100.0
    )
    return SlottingResult(
        placements=placements,
        stock_by_sku=stock,
        efficiency_gain=efficiency_gain,
        before_travel=before_travel,
        after_travel=after_travel,
    )
