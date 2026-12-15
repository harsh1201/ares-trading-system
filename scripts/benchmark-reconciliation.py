"""Compare identical mocked reconciliation reads and first protective submit."""

import asyncio
import json
import statistics
from decimal import Decimal
from time import perf_counter

import httpx

from ares.broker import Dhan
from ares.models import Side, Ticket
from ares.super_orders import SuperOrderAdapter

# Same account, exchange shape and 60 ms RTT for both pacing policies. No network.
RTT = 0.06


async def measure(split: bool) -> list[float]:
    async def read(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(RTT)
        if request.method == "GET":
            assert request.url.path in {
                "/v2/positions",
                "/v2/orders",
                "/v2/super/orders",
            }
            return httpx.Response(200, json=[])
        assert request.method == "POST" and request.url.path == "/v2/orders"
        return httpx.Response(200, json={"orderId": "1"})

    # Before, all starts were spaced by the same two-request/s pacing budget.
    class SharedBudget(Dhan):
        async def request(self, method, path, *args, **kwargs):
            if method == "GET" and path in {"positions", "orders", "super/orders"}:
                self.next_account_read = self.next_request
                try:
                    return await super().request(method, path, *args, **kwargs)
                finally:
                    self.next_request = self.next_account_read
            return await super().request(method, path, *args, **kwargs)

    client = (Dhan if split else SharedBudget)(
        "fixture",
        "mock-only",
        2,
        httpx.MockTransport(read),
        account_read_rps=4 if split else None,
    )
    native = SuperOrderAdapter(client, approved_account="fixture", intraday_only=True)
    try:
        start = perf_counter()
        assert await client.account(intraday_only=True) == ({}, set())
        assert not await native.active_parents()
        verified = perf_counter()
        ticket = Ticket(
            "fixture",
            "9001",
            Side.SELL,
            130,
            Decimal("74.95"),
            "INTRADAY",
            Decimal("75.00"),
        )
        assert await client.submit(ticket, lambda: True) == "1"
        return [(verified - start) * 1000, (perf_counter() - verified) * 1000]
    finally:
        await client.http.aclose()


async def main() -> None:
    results = {}
    for case in ("before", "after"):
        rows = [await measure(case == "after") for _ in range(3)]
        results[case] = {
            "samples": rows,
            "median_ms": [statistics.median(x) for x in zip(*rows, strict=True)],
        }
    print(
        json.dumps(
            {
                "mock_rtt_ms": RTT * 1000,
                "stages": [
                    "verified scoped account refresh",
                    "then protective submit to ack",
                ],
                "results": results,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
