"""A monotonic relative simulation clock."""

import math


class SimClock:
    """Track relative simulation time without wall-clock side effects."""

    __slots__ = ("_sim_t", "time_scale")

    def __init__(self, time_scale: float = 1.0) -> None:
        self._validate_nonnegative(time_scale, "time_scale")
        if time_scale == 0:
            raise ValueError("time_scale must be greater than zero")
        self.time_scale = time_scale
        self._sim_t = 0.0

    @property
    def sim_t(self) -> float:
        return self._sim_t

    def advance_to(self, target_sim_t: float) -> float:
        """Advance to an absolute time, rejecting backward movement."""
        self._validate_nonnegative(target_sim_t, "target_sim_t")
        if target_sim_t < self._sim_t:
            raise ValueError("simulation time cannot move backwards")
        self._sim_t = target_sim_t
        return self._sim_t

    def advance_by(self, dt: float) -> float:
        """Advance by a nonnegative relative duration."""
        self._validate_nonnegative(dt, "dt")
        return self.advance_to(self._sim_t + dt)

    def reset(self, sim_t: float = 0.0) -> None:
        """Reset the relative clock to a supplied origin."""
        self._validate_nonnegative(sim_t, "sim_t")
        self._sim_t = sim_t

    def wall_duration_for(self, sim_duration_s: float) -> float:
        """Convert simulated duration to pacing duration at the configured scale."""
        self._validate_nonnegative(sim_duration_s, "sim_duration_s")
        return sim_duration_s / self.time_scale

    @staticmethod
    def _validate_nonnegative(value: float, name: str) -> None:
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"{name} must be finite and nonnegative")
