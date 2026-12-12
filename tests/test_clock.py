"""Monotonicity checks for the simulation clock."""

import pytest

from dark_store_sim.engine.clock import SimClock


def test_clock_advances_monotonically_and_resets() -> None:
    clock = SimClock(time_scale=2.0)

    assert clock.advance_by(2.5) == pytest.approx(2.5)
    assert clock.advance_to(7.0) == pytest.approx(7.0)
    assert clock.wall_duration_for(6.0) == pytest.approx(3.0)
    with pytest.raises(ValueError, match="cannot move backwards"):
        clock.advance_to(6.0)
    clock.reset()
    assert clock.sim_t == 0.0
