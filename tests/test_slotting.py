"""Golden Zone slotting tests."""

from dark_store_sim.domain import SKUCell
from dark_store_sim.engine.slotting import optimize_slotting


def test_slotting_improves_travel_and_keeps_cooler_and_stock_fixed() -> None:
    original_cells = (
        SKUCell(1, 1, 0),
        SKUCell(2, 0, 1),
        SKUCell(3, 1, 1),
        SKUCell(4, 2, 0, special=True),
        SKUCell(5, 2, 1, special=True),
    )
    stock = {1: 7, 2: 12, 3: 4, 4: 9, 5: 3}

    result = optimize_slotting(
        original_cells,
        {1: 1, 2: 2, 3: 10, 4: 8, 5: 3},
        rows=3,
        cols=2,
        stock_by_sku=stock,
    )
    by_sku = {cell.sku_id: cell for cell in result.placements}

    assert result.efficiency_gain > 0
    assert result.after_travel < result.before_travel
    assert by_sku[3].row_id + by_sku[3].col_id < 2
    assert by_sku[4] == original_cells[3]
    assert by_sku[5] == original_cells[4]
    assert result.stock_by_sku == stock
