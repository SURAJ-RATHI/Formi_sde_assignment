from collections import defaultdict, deque
from dataclasses import dataclass
import time
from typing import Callable, Deque, Dict, Iterable, Optional, Tuple


@dataclass(frozen=True)
class AdmissionDecision:
    allowed: bool
    retry_after_seconds: int = 0
    reason: str = "allowed"


class SlidingWindowCounter:
    def __init__(self, window_seconds: int, now_fn: Callable[[], float]):
        self.window_seconds = window_seconds
        self.now_fn = now_fn
        self._events: Deque[Tuple[float, int]] = deque()

    def add(self, amount: int) -> None:
        self._purge()
        self._events.append((self.now_fn(), amount))

    def total(self) -> int:
        self._purge()
        return sum(amount for _, amount in self._events)

    def _purge(self) -> None:
        cutoff = self.now_fn() - self.window_seconds
        while self._events and self._events[0][0] <= cutoff:
            self._events.popleft()


class RateLimitScheduler:
    def __init__(
        self,
        requests_per_minute: int,
        tokens_per_minute: int,
        customer_reserved_tokens_per_minute: Optional[Dict[str, int]] = None,
        now_fn: Optional[Callable[[], float]] = None,
    ) -> None:
        self.requests_per_minute = requests_per_minute
        self.tokens_per_minute = tokens_per_minute
        self.customer_reserved_tokens_per_minute = (
            customer_reserved_tokens_per_minute or {}
        )
        self.now_fn = now_fn or time.time
        self._request_window = SlidingWindowCounter(60, self.now_fn)
        self._token_window = SlidingWindowCounter(60, self.now_fn)
        self._customer_token_windows: Dict[str, SlidingWindowCounter] = defaultdict(
            lambda: SlidingWindowCounter(60, self.now_fn)
        )

    def admit(
        self,
        customer_id: str,
        estimated_tokens: int,
        active_customers: Iterable[str],
    ) -> AdmissionDecision:
        active = set(active_customers) | {customer_id}
        if self._request_window.total() >= self.requests_per_minute:
            return AdmissionDecision(False, retry_after_seconds=1, reason="rpm_exhausted")

        if self._token_window.total() + estimated_tokens > self.tokens_per_minute:
            return AdmissionDecision(False, retry_after_seconds=1, reason="tpm_exhausted")

        reserved_for_customer = self.customer_reserved_tokens_per_minute.get(customer_id, 0)
        customer_used = self._customer_token_windows[customer_id].total()

        total_reserved_active = sum(
            self.customer_reserved_tokens_per_minute.get(active_customer, 0)
            for active_customer in active
        )
        shared_pool = max(self.tokens_per_minute - total_reserved_active, 0)

        total_overage_after_admit = 0
        for active_customer in active:
            used = self._customer_token_windows[active_customer].total()
            reserved = self.customer_reserved_tokens_per_minute.get(active_customer, 0)
            if active_customer == customer_id:
                used += estimated_tokens
            total_overage_after_admit += max(0, used - reserved)

        customer_within_reserved = customer_used + estimated_tokens <= reserved_for_customer
        if customer_within_reserved or total_overage_after_admit <= shared_pool:
            return AdmissionDecision(True)

        return AdmissionDecision(
            False,
            retry_after_seconds=1,
            reason="customer_budget_exhausted",
        )

    def record_usage(self, customer_id: str, tokens_used: int) -> None:
        self._request_window.add(1)
        self._token_window.add(tokens_used)
        self._customer_token_windows[customer_id].add(tokens_used)

    def snapshot(self) -> dict:
        return {
            "requests_used": self._request_window.total(),
            "tokens_used": self._token_window.total(),
            "customer_tokens_used": {
                customer_id: window.total()
                for customer_id, window in self._customer_token_windows.items()
            },
        }
