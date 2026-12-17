"""Candidate pacing envelope, failure propagation and passive alert identity."""

import asyncio
from collections import deque
from time import perf_counter

import httpx
import pytest

from ares.broker import BrokerError, Dhan, order_alert_id
from ares.pacing import NativePacer


def test_native_pacer_bounds_and_priority() -> None:
    async def run() -> None:
        pacer = NativePacer(2, 4)
        # The previous 6 starts still count against every lane.
        prior = perf_counter() - 0.80
        pacer.starts.extend([prior] * 6)
        results = []

        async def enter(method: str, path: str) -> None:
            waiter = pacer.classify(method, path, False)
            assert await pacer.acquire(waiter)
            pacer.start(waiter)
            results.append((waiter.lane, perf_counter()))

        await asyncio.gather(
            enter("GET", "positions"),
            enter("GET", "orders/33"),
            enter("GET", "trades/33"),
            enter("POST", "orders"),
            enter("GET", "fundlimit"),
            enter("GET", "ip/getIP"),
        )
        assert [lane for lane, _ in results] == [
            "mutation",
            "detail",
            "fills",
            "funds",
            "scope",
            "health",
        ]
        assert results[0][1] - prior >= 1

        for seconds, limit in pacer.ORDER_WINDOWS[1:]:
            pacer.orders = deque([perf_counter() - seconds / 2] * limit, maxlen=7000)
            assert not await pacer.acquire(pacer.classify("PUT", "orders/33", False))
            assert not pacer.pending

    asyncio.run(run())


def test_native_pacer_cancellation_leaves_no_waiter() -> None:
    async def run() -> None:
        pacer = NativePacer(2, 4)
        pacer.next_start["scope"] = perf_counter() + 10
        task = asyncio.create_task(
            pacer.acquire(pacer.classify("GET", "orders", False))
        )
        await asyncio.sleep(0)
        assert pacer.pending
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not pacer.pending and not pacer.starts

    asyncio.run(run())


@pytest.mark.parametrize("fail", ["429", "timeout"])
@pytest.mark.parametrize("method,path", [("GET", "orders/42"), ("POST", "orders")])
def test_native_transport_does_not_retry_failures(
    fail: str, method: str, path: str
) -> None:
    async def run() -> None:
        paths = []

        def transport(request: httpx.Request) -> httpx.Response:
            paths.append(request.url.path)
            if fail == "timeout":
                raise httpx.ReadTimeout("mock-only", request=request)
            return httpx.Response(429)

        adapter = Dhan(
            "fixture",
            "mock-only",
            2,
            httpx.MockTransport(transport),
            account_read_rps=4,
            native_pacing=True,
        )
        try:
            with pytest.raises(BrokerError, match="429|transport"):
                await adapter.request(method, path)
            assert paths == [f"/v2/{path}"]
        finally:
            await adapter.http.aclose()

    asyncio.run(run())


def test_order_alert_identity_is_passive_and_repeatable() -> None:
    alert = {"Type": "order_alert", "Data": {"OrderNo": "42", "Status": "TRADED"}}
    assert [order_alert_id(alert), order_alert_id(alert)] == ["42", "42"]
    assert order_alert_id({"Data": {"orderNo": "42"}}) == "42"
    assert order_alert_id({"Data": {"OrderNo": "../42"}}) is None
    assert order_alert_id({"Data": {"OrderNo": 42}}) is None
    assert order_alert_id({"Data": []}) is None
