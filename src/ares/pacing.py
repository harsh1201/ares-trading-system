"""Conservative request-start budgets for the native Dhan collector."""

import asyncio
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum, auto
from time import perf_counter


@dataclass(eq=False)
class Waiter:
    lane: str
    priority: int
    queued_at: float = field(default_factory=perf_counter, init=False)


class StartResult(Enum):
    STARTED = auto()
    VETOED = auto()
    EXHAUSTED = auto()


class NativePacer:
    """Schedule eligible requests by urgency under the existing combined ceiling."""

    FAIR_WAIT = 2.02  # Two aggregate windows before an eligible waiter ages ahead.
    ORDER_WINDOWS = ((1, 10), (60, 250), (3600, 1000), (86400, 7000))

    def __init__(self, order_rps: float, scope_rps: float):
        order_rps = min(order_rps, 2)
        scope_rps = min(scope_rps, 4)
        self.aggregate = max(1, int(order_rps + scope_rps))
        self.spacing = {
            "mutation": 1 / order_rps,
            "detail": 1 / order_rps,
            "fills": 1 / order_rps,
            "funds": 1 / order_rps,
            "health": 1 / order_rps,
            "scope": 1 / scope_rps,
            "quote": 1.0,
        }
        self.next_start: dict[str, float] = {}
        self.starts: deque[float] = deque(maxlen=self.aggregate)
        self.orders: deque[float] = deque(maxlen=self.ORDER_WINDOWS[-1][1])
        self.pending: list[Waiter] = []
        self.changed = asyncio.Event()

    @staticmethod
    def classify(
        method: str,
        path: str,
        quote: bool,
        *,
        entry: bool = False,
        recovery: bool = False,
    ) -> Waiter:
        if quote:
            return Waiter("quote", 4)
        if method != "GET":
            return Waiter("mutation", 2 if entry else 0)
        if path.startswith("orders/"):
            return Waiter("detail", 1)
        if path.startswith("trades/"):
            return Waiter("fills", 1)
        if path == "fundlimit":
            return Waiter("funds", 2)
        if path in {"positions", "orders", "super/orders"}:
            return Waiter("scope", 1 if recovery else 3)
        return Waiter("health", 4)

    def deadline(self, waiter: Waiter) -> float:
        deadline = self.next_start.get(waiter.lane, 0.0)
        if len(self.starts) == self.aggregate:
            deadline = max(deadline, self.starts[0] + 1.010)
        if waiter.lane == "mutation":
            for seconds, limit in self.ORDER_WINDOWS:
                if len(self.orders) >= limit:
                    deadline = max(deadline, self.orders[-limit] + seconds)
        return deadline

    def signal(self) -> None:
        self.changed.set()
        self.changed = asyncio.Event()

    def _charge(self, waiter: Waiter) -> None:
        now = perf_counter()
        self.next_start[waiter.lane] = now + self.spacing[waiter.lane]
        self.starts.append(now)
        if waiter.lane == "mutation":
            self.orders.append(now)

    async def acquire(
        self, waiter: Waiter, before: Callable[[], bool] | None = None
    ) -> StartResult:
        """Select, fence and charge in one turn, before waking other waiters."""
        waiter.queued_at = perf_counter()
        self.pending.append(waiter)
        self.signal()
        try:
            while True:
                now = perf_counter()
                # Do not hold the engine lock while a placement budget is exhausted.
                if waiter.lane == "mutation" and any(
                    len(self.orders) >= limit and self.orders[-limit] + seconds > now
                    for seconds, limit in self.ORDER_WINDOWS
                    if seconds > 1
                ):
                    return StartResult.EXHAUSTED
                ready = min(
                    (item for item in self.pending if self.deadline(item) <= now),
                    key=lambda item: (
                        0
                        if item.priority == 0
                        else (
                            1
                            if now - item.queued_at >= self.FAIR_WAIT
                            else item.priority + 1
                        ),
                        item.queued_at,
                    ),
                    default=None,
                )
                if ready is waiter:
                    if before is not None and not before():
                        return StartResult.VETOED
                    self._charge(waiter)
                    return StartResult.STARTED
                changed = self.changed
                if ready is not None:
                    # Eligibility and aging can change without any task sending.
                    # Two waiters may otherwise each defer to the other.
                    delay = 0.010
                else:
                    deadline = min(self.deadline(item) for item in self.pending)
                    delay = max(0, deadline - perf_counter())
                try:
                    async with asyncio.timeout(delay):
                        await changed.wait()
                except TimeoutError:
                    pass
        finally:
            self.pending.remove(waiter)
            self.signal()
