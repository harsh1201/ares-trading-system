"""Candidate pacing envelope, failure propagation and passive alert identity."""

import asyncio
import json
from collections import deque
from collections.abc import Callable
from time import perf_counter

import httpx
import pytest

from ares.broker import ABORTED, BrokerError, Dhan, order_alert_id
from ares.pacing import NativePacer, StartResult, Waiter


def test_native_pacer_bounds_and_priority() -> None:
    async def run() -> None:
        pacer = NativePacer(2, 4)
        # The previous 6 starts still count against every lane.
        prior = perf_counter() - 0.80
        pacer.starts.extend([prior] * 6)
        results = []

        async def enter(method: str, path: str) -> None:
            waiter = pacer.classify(method, path, False)
            assert await pacer.acquire(waiter) is StartResult.STARTED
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
            assert (
                await pacer.acquire(pacer.classify("PUT", "orders/33", False))
                is StartResult.EXHAUSTED
            )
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


@pytest.mark.parametrize("aged", [False, True])
def test_recovery_priority_and_starvation_escape(aged: bool) -> None:
    async def run() -> None:
        pacer = NativePacer(2, 4)
        pacer.starts.extend([perf_counter()] * 6)
        flat = pacer.classify("GET", "positions", False)
        recovery = pacer.classify("GET", "orders", False, recovery=True)
        stop = pacer.classify("POST", "orders", False)
        entry = pacer.classify("POST", "orders", False, entry=True)
        assert stop.priority < recovery.priority < entry.priority < flat.priority
        sequence = []

        async def invoke(waiter, name):
            assert await pacer.acquire(waiter) is StartResult.STARTED
            sequence.append(name)

        tasks = [
            asyncio.create_task(invoke(flat, "flat")),
            asyncio.create_task(invoke(recovery, "recovery")),
            asyncio.create_task(invoke(stop, "stop")),
            asyncio.create_task(invoke(entry, "entry")),
        ]
        await asyncio.sleep(0)
        assert len(pacer.pending) == 4
        if aged:
            flat.queued_at -= pacer.FAIR_WAIT + 0.1
        pacer.starts.clear()
        pacer.signal()
        await asyncio.gather(*tasks)
        assert sequence == (
            ["stop", "flat", "recovery", "entry"]
            if aged
            else ["stop", "recovery", "flat", "entry"]
        )

    asyncio.run(run())


def test_waiter_rechecks_selection_without_a_queue_notification() -> None:
    async def run() -> None:
        pacer = NativePacer(2, 4)
        health = pacer.classify("GET", "ip/getIP", False)
        recovery = pacer.classify("GET", "positions", False, recovery=True)
        pacer.pending.append(health)
        pacer.next_start["scope"] = perf_counter() + 0.020
        # The selected health task is delayed. Recovery becomes eligible while
        # neither task consumes a slot or signals a queue change.
        assert (
            await asyncio.wait_for(pacer.acquire(recovery), 0.5) is StartResult.STARTED
        )
        assert pacer.pending == [health]

    asyncio.run(run())


def test_wire_slot_is_charged_before_the_grant_can_yield(monkeypatch) -> None:
    async def run() -> None:
        now = 100.0
        monkeypatch.setattr("ares.pacing.perf_counter", lambda: now)
        first_granted = asyncio.Event()
        allow_transport = asyncio.Event()
        first_on_wire = asyncio.Event()
        fence_yield = asyncio.Event()
        grant_order: list[int] = []
        fences: list[str] = []
        wires: list[str] = []
        tasks: list[asyncio.Task[object]] = []

        async def wait_for_event(event: asyncio.Event, phase: str) -> None:
            try:
                await asyncio.wait_for(event.wait(), timeout=1)
            except TimeoutError:
                pytest.fail(f"Timed out waiting for {phase}")

        async def transport(request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(0)
            side = json.loads(request.content)["transactionType"]
            assert side in fences
            wires.append(side)
            if side == "BUY":
                first_on_wire.set()
            return httpx.Response(200, json={"orderId": "1"})

        adapter = Dhan(
            "fixture",
            "mock-only",
            2,
            httpx.MockTransport(transport),
            account_read_rps=4,
            native_pacing=True,
        )
        pacer = adapter.pacer
        assert pacer is not None
        pacer.starts.extend([now] * 5)
        acquire = pacer.acquire

        async def interrupt_grant(
            waiter: Waiter, before: Callable[[], bool] | None = None
        ) -> StartResult:
            await asyncio.sleep(0)
            result = await acquire(waiter, before)
            if result is StartResult.STARTED:
                grant_order.append(waiter.priority)
                if waiter.priority == 2:
                    first_granted.set()
                    await wait_for_event(allow_transport, "transport release")
            return result

        monkeypatch.setattr(pacer, "acquire", interrupt_grant)

        def fence(side: str) -> bool:
            fences.append(side)
            if side == "BUY":
                # This callback can schedule work but the fence itself is synchronous.
                asyncio.get_running_loop().call_soon(fence_yield.set)
            return True

        try:
            buy = asyncio.create_task(
                adapter.request(
                    "POST",
                    "orders",
                    {"transactionType": "BUY"},
                    before=lambda: fence("BUY"),
                )
            )
            tasks.append(buy)
            await wait_for_event(first_granted, "the first pacing grant")
            await wait_for_event(fence_yield, "the durable send fence")
            assert fences == ["BUY"] and len(pacer.starts) == 6 and not wires

            stop = asyncio.create_task(
                adapter.request(
                    "POST",
                    "orders",
                    {"transactionType": "SELL", "orderType": "STOP_LOSS"},
                    before=lambda: fence("SELL"),
                )
            )
            tasks.append(stop)
            async with asyncio.timeout(1):
                while not pacer.pending:
                    await asyncio.sleep(0)
            assert grant_order == [2] and fences == ["BUY"] and not wires
            allow_transport.set()
            await wait_for_event(first_on_wire, "the first transport start")
            assert len(wires) == 1 and not stop.done()
            now += 1.011
            pacer.signal()
            await asyncio.wait_for(asyncio.gather(buy, stop), 1)
            assert grant_order == [2, 0] and fences == wires == ["BUY", "SELL"]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await adapter.http.aclose()

    asyncio.run(run())


@pytest.mark.parametrize(
    "method,path,body",
    [
        ("POST", "orders", {"transactionType": "SELL", "orderType": "STOP_LOSS"}),
        ("DELETE", "orders/7", None),
        ("POST", "orders", {"transactionType": "SELL", "orderType": "LIMIT"}),
    ],
    ids=["place-stop", "cancel", "exit-sell"],
)
def test_protection_and_recovery_precede_queued_entry(
    monkeypatch, method: str, path: str, body: dict[str, str] | None
) -> None:
    async def run() -> None:
        now = 100.0
        monkeypatch.setattr("ares.pacing.perf_counter", lambda: now)
        sequence: list[str] = []
        fences: list[str] = []

        async def transport(request: httpx.Request) -> httpx.Response:
            endpoint = request.url.path
            if request.method == "GET":
                sequence.append(endpoint)
                return httpx.Response(200, json=[])
            side = (
                json.loads(request.content).get("transactionType")
                if request.content
                else None
            )
            name = "entry" if side == "BUY" else "protection"
            assert name in fences
            sequence.append(name)
            await asyncio.sleep(0)
            return httpx.Response(200, json={"orderId": "7"})

        adapter = Dhan(
            "fixture",
            "mock-only",
            2,
            httpx.MockTransport(transport),
            account_read_rps=4,
            native_pacing=True,
        )
        pacer = adapter.pacer
        assert pacer is not None
        pacer.starts.extend([now] * 6)

        def fence(name: str) -> bool:
            fences.append(name)
            return True

        try:
            entry = asyncio.create_task(
                adapter.request(
                    "POST",
                    "orders",
                    {"transactionType": "BUY"},
                    before=lambda: fence("entry"),
                )
            )
            recovery = [
                asyncio.create_task(adapter.request("GET", endpoint, recovery=True))
                for endpoint in ("positions", "orders/7", "trades/7")
            ]
            protection = asyncio.create_task(
                adapter.request(method, path, body, before=lambda: fence("protection"))
            )
            await asyncio.sleep(0)
            assert len(pacer.pending) == 5 and not fences
            now += 1.011
            pacer.signal()
            await asyncio.wait_for(asyncio.gather(protection, *recovery), 1)
            assert sequence == [
                "protection",
                "/v2/positions",
                "/v2/orders/7",
                "/v2/trades/7",
            ]
            assert fences == ["protection"] and not entry.done()
            now += 0.501
            pacer.signal()
            await asyncio.wait_for(entry, 1)
            assert sequence[-1] == "entry" and fences == ["protection", "entry"]
        finally:
            await adapter.http.aclose()

    asyncio.run(run())


def test_declined_send_fence_does_not_charge_a_slot(monkeypatch) -> None:
    async def run() -> None:
        monkeypatch.setattr("ares.pacing.perf_counter", lambda: 100.0)
        calls: list[str] = []

        def transport(request: httpx.Request) -> httpx.Response:
            calls.append(request.method)
            return httpx.Response(200, json={"orderId": "7"})

        adapter = Dhan(
            "fixture",
            "mock-only",
            2,
            httpx.MockTransport(transport),
            account_read_rps=4,
            native_pacing=True,
        )
        pacer = adapter.pacer
        assert pacer is not None
        pacer.starts.extend([100.0] * 5)
        try:
            assert (
                await adapter.request("DELETE", "orders/7", before=lambda: False)
                is ABORTED
            )
            assert len(pacer.starts) == 5 and not pacer.orders and not calls
            await asyncio.wait_for(
                adapter.request("DELETE", "orders/7", before=lambda: True), 1
            )
            assert len(pacer.starts) == 6 and len(pacer.orders) == 1
            assert calls == ["DELETE"]
        finally:
            await adapter.http.aclose()

    asyncio.run(run())


def test_execution_log_retains_session_across_size_and_restart(tmp_path, monkeypatch):
    import logging
    import time

    from ares import runtime_log

    monkeypatch.setattr(runtime_log, "ROOT", tmp_path)
    logger = logging.Logger("capture-test")
    monkeypatch.setattr(runtime_log, "LOGGER", logger)
    path = tmp_path / "logs/execution.jsonl"
    for event in ("startup", "close"):
        runtime_log.configure()
        handler = logger.handlers[0]
        try:
            logger.info(event)
            if event == "startup":
                for _ in range(9):
                    logger.info("x" * 1_000_000)
            else:
                # Advance the clock to the next UTC rollover without sleeping.
                rollover = handler.rolloverAt
                monkeypatch.setattr(time, "time", lambda: rollover)
                logger.info("next-session")
        finally:
            handler.close()
            logger.removeHandler(handler)
    (archive,) = path.parent.glob("execution.jsonl.*")
    evidence = archive.read_text()
    assert evidence.startswith("startup") and evidence.endswith("close\n")
    assert path.read_text().strip() == "next-session"
