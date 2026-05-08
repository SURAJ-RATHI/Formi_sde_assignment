"""
Backpressure helper used by diallers to slow down gracefully instead of freezing.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class CapacitySignal:
    should_allow_call: bool
    suggested_delay_seconds: int
    utilization: float


class PostCallCircuitBreaker:
    def __init__(self, warning_threshold: float = 0.8) -> None:
        self.warning_threshold = warning_threshold

    async def check_capacity(self, utilization: float) -> CapacitySignal:
        if utilization < self.warning_threshold:
            return CapacitySignal(True, 0, utilization)
        if utilization >= 1.0:
            return CapacitySignal(False, 5, utilization)
        delay = max(1, int((utilization - self.warning_threshold) * 20))
        return CapacitySignal(True, delay, utilization)


circuit_breaker = PostCallCircuitBreaker()
