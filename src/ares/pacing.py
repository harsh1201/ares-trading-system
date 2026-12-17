"""Conservative request-start budgets for the native Dhan collector."""

import asyncio
from collections import deque
from dataclasses import dataclass
from time import perf_counter


@dataclass(eq=False)
class Waiter:
    lane: str
    priority: int


class NativePacer:
    """Schedule eligible requests by urgency under the existing combined ceiling."""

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
    def classify(method: str, path: str, quote: bool) -> Waiter:
        if quote:
            return Waiter("quote", 3)
        if method != "GET":
            return Waiter("mutation", 0)
        if path.startswith("orders/"):
            return Waiter("detail", 1)
        if path.startswith("trades/"):
            return Waiter("fills", 1)
        if path == "fundlimit":
            return Waiter("funds", 1)
        if path in {"positions", "orders", "super/orders"}:
            return Waiter("scope", 2)
        return Waiter("health", 3)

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

    def start(self, waiter: Waiter) -> None:
        """Charge the grant immediately before transport, after the send fence."""
        now = perf_counter()
        self.next_start[waiter.lane] = now + self.spacing[waiter.lane]
        self.starts.append(now)
        if waiter.lane == "mutation":
            self.orders.append(now)

    async def acquire(self, waiter: Waiter) -> bool:
        """Grant a slot. Call start without yielding if the request will be sent."""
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
                    return False
                ready = min(
                    (item for item in self.pending if self.deadline(item) <= now),
                    key=lambda item: item.priority,
                    default=None,
                )
                if ready is waiter:
                    return True
                changed = self.changed
                if ready is not None:
                    await changed.wait()
                else:
                    deadline = min(self.deadline(item) for item in self.pending)
                    try:
                        async with asyncio.timeout(max(0, deadline - perf_counter())):
                            await changed.wait()
                    except TimeoutError:
                        pass
        finally:
            self.pending.remove(waiter)
            self.signal()
