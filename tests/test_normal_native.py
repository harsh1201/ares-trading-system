"""Exercise the native normal-order lifecycle against Dhan HTTP fixtures."""

import asyncio
import json
import sqlite3
from dataclasses import replace
from datetime import time, timedelta
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns
from typing import Any

import httpx
import pytest
from test_independent_shadow import CONTRACT, NOW, TRADE, Clock, book, make_engine
from test_representative_replay import FIXTURES, replay_message

from ares.broker import TERMINAL, BrokerError, Dhan
from ares.execution import Engine
from ares.ledger import Ledger, enqueue_command
from ares.manual_exit import candidate, evidence, record
from ares.market_data import Quotes
from ares.models import Mode, Quote, Side, Ticket
from ares.replay import SOURCE
from ares.super_orders import SuperOrderAdapter


class OrderBook:
    def __init__(self, scenario: str) -> None:
        self.scenario = scenario
        self.orders: dict[str, dict[str, Any]] = {}
        self.mutations: list[tuple[str, str]] = []
        self.account_offline = False
        self.ambiguous_order_lookup = False

    def fill(self, order_id: str, units: int) -> None:
        row = self.orders[order_id]
        row["filledQty"] = units
        row["orderStatus"] = "TRADED" if units == row["quantity"] else "PART_TRADED"

    def __call__(self, request: httpx.Request) -> httpx.Response:
        endpoint = request.url.path.removeprefix("/v2/")
        if request.method == "POST" and endpoint == "orders":
            row = json.loads(request.content)
            assert (
                row["productType"] == "INTRADAY" and row["exchangeSegment"] == "NSE_FNO"
            )
            identifier = str(len(self.orders) + 1)
            self.orders[identifier] = {
                **row,
                "orderId": identifier,
                "orderStatus": "PENDING",
                "filledQty": 0,
            }
            self.mutations.append(("POST", identifier))
            if row["transactionType"] == "BUY":
                assert row["orderType"] == "LIMIT" and row["price"] == 96.6
                if self.scenario == "funds":
                    self.orders[identifier].update(
                        orderStatus="REJECTED", omsErrorDescription="Insufficient funds"
                    )
            elif row["orderType"] == "STOP_LOSS":
                assert (row["triggerPrice"], row["price"], row["validity"]) in {
                    (75.25, 75.2, "DAY"),
                    (96.6, 96.55, "DAY"),
                }
                if self.scenario == "reject":
                    self.orders[identifier]["orderStatus"] = "REJECTED"
            else:
                assert row["orderType"] == "LIMIT" and row["validity"] in {"IOC", "DAY"}
                if (
                    self.scenario in {"partial_exit", "ioc_retry"} and identifier == "3"
                ) or (self.scenario == "partial_t1" and identifier == "3"):
                    self.fill(identifier, 20 if self.scenario == "partial_t1" else 65)
                    self.orders[identifier]["orderStatus"] = "CANCELLED"
                elif self.scenario == "t1_zero_fill":
                    self.orders[identifier]["orderStatus"] = "CANCELLED"
                elif self.scenario == "day_zero_and_retry":
                    assert row["validity"] == "DAY"
                elif self.scenario == "day_partial_cancel" and identifier == "3":
                    assert row["validity"] == "DAY"
                    self.fill(identifier, 65)
                else:
                    self.fill(identifier, row["quantity"])
            if self.scenario == "entry_ack_lost" and row["transactionType"] == "BUY":
                raise httpx.ReadTimeout(
                    "entry accepted before response loss", request=request
                )
            if self.scenario == "stop_ack" and row["orderType"] == "STOP_LOSS":
                raise httpx.ReadTimeout("stop response lost", request=request)
            return httpx.Response(200, json={"orderId": identifier})
        if request.method == "DELETE":
            identifier = endpoint.removeprefix("orders/")
            row = self.orders[identifier]
            self.mutations.append(("DELETE", identifier))
            failed_cancels = {
                "cancel_lost": 1,
                "t1_book_lost_retry_2": 1,
                "t1_book_lost_retry_3": 2,
            }.get(self.scenario, 0)
            if self.mutations.count(("DELETE", identifier)) <= failed_cancels:
                raise httpx.ConnectTimeout(
                    "cancel never reached broker", request=request
                )
            if self.scenario == "race" and row["orderType"] == "STOP_LOSS":
                self.fill(identifier, row["quantity"])
            else:
                row["orderStatus"] = "CANCELLED"
            if self.scenario == "day_zero_and_retry" and identifier == "3":
                raise httpx.ReadTimeout(
                    "DAY cancel accepted before response loss", request=request
                )
            if self.scenario == "restart" and row["orderType"] == "STOP_LOSS":
                raise httpx.ReadTimeout("cancel response lost", request=request)
            return httpx.Response(204)
        if endpoint == "super/orders":
            return httpx.Response(200, json=[])
        if endpoint == "positions":
            if self.account_offline:
                return httpx.Response(429)
            net = sum(
                row["filledQty"] * (1 if row["transactionType"] == "BUY" else -1)
                for row in self.orders.values()
            )
            return httpx.Response(
                200,
                json=[
                    {
                        "exchangeSegment": "NSE_FNO",
                        "securityId": CONTRACT.security_id,
                        "productType": "INTRADAY",
                        "netQty": net,
                    },
                    {
                        "exchangeSegment": "NSE_FNO",
                        "securityId": CONTRACT.security_id,
                        "productType": "MARGIN",
                        "netQty": -65,
                    },
                ],
            )
        if endpoint == "orders":
            working = [
                row
                for row in self.orders.values()
                if row["orderStatus"] not in TERMINAL
            ]
            return httpx.Response(
                200,
                json=[
                    *working,
                    {
                        "orderId": "999",
                        "exchangeSegment": "NSE_FNO",
                        "productType": "MARGIN",
                        "orderStatus": "PENDING",
                    },
                ],
            )
        if endpoint.startswith("orders/external/"):
            correlation = endpoint.rsplit("/", 1)[1]
            return httpx.Response(
                200,
                json=next(
                    row
                    for row in self.orders.values()
                    if row["correlationId"] == correlation
                ),
            )
        if endpoint.startswith("orders/"):
            row = self.orders[endpoint.rsplit("/", 1)[1]]
            # The production order-by-ID read wraps one order. Correlation reads
            # above return an object, while positions, orders and fills are lists.
            return httpx.Response(
                200, json=[row, row] if self.ambiguous_order_lookup else [row]
            )
        if endpoint.startswith("trades/"):
            row = self.orders[endpoint.rsplit("/", 1)[1]]
            return httpx.Response(
                200,
                json=[
                    {
                        "orderId": row["orderId"],
                        "exchangeTradeId": f"fill-{row['orderId']}",
                        "securityId": row["securityId"],
                        "transactionType": row["transactionType"],
                        "exchangeSegment": row["exchangeSegment"],
                        "productType": row["productType"],
                        "tradedQuantity": row["filledQty"],
                        "tradedPrice": row["price"],
                    }
                ]
                if row["filledQty"]
                else [],
            )
        raise AssertionError((request.method, endpoint))


@pytest.mark.parametrize(
    ("shape", "valid"),
    [
        ("object", True),
        ("singleton", True),
        ("empty", False),
        ("ambiguous", False),
        ("nested", False),
        ("null", False),
        ("wrong_id", False),
        ("wrong_correlation", False),
        ("wrong_quantity", False),
        ("wrong_product", False),
        ("wrong_security", False),
        ("wrong_fills", False),
    ],
)
def test_dhan_order_snapshot_shape_and_ownership(shape: str, valid: bool) -> None:
    remote = OrderBook("snapshot")
    correlation = "ares-fixture-correlation"
    order: dict[str, Any] = {
        "orderId": "1",
        "correlationId": correlation,
        "securityId": CONTRACT.security_id,
        "transactionType": "BUY",
        "exchangeSegment": "NSE_FNO",
        "productType": "INTRADAY",
        "orderType": "LIMIT",
        "orderStatus": "TRADED",
        "quantity": 130,
        "filledQty": 130,
        "remainingQuantity": 0,
        "price": 75.05,
        "averageTradedPrice": 75.05,
    }
    remote.orders["1"] = order

    def read(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        if request.url.path == "/v2/orders/1":
            payload: Any = {
                "object": order,
                "singleton": [order],
                "empty": [],
                "ambiguous": [order, order],
                "nested": [[order]],
                "null": [None],
                "wrong_id": [order | {"orderId": "2"}],
                "wrong_correlation": [order | {"correlationId": "unowned"}],
                "wrong_quantity": [order | {"quantity": 65}],
                "wrong_product": [order | {"productType": "MARGIN"}],
                "wrong_security": [order | {"securityId": "000"}],
                "wrong_fills": [order],
            }[shape]
            return httpx.Response(200, json=payload)
        response = remote(request)
        if shape == "wrong_fills":
            (fill,) = response.json()
            return httpx.Response(200, json=[fill | {"tradedQuantity": 65}])
        return response

    async def check() -> None:
        broker = Dhan("9901", "mock-token", 1000, httpx.MockTransport(read))
        ticket = Ticket(
            correlation,
            CONTRACT.security_id,
            Side.BUY,
            130,
            Decimal("75.70"),
            "INTRADAY",
        )
        try:
            if valid:
                snapshot = await broker.snapshot(ticket, "1")
                assert snapshot.status == "TRADED"
                (fill,) = snapshot.fills
                assert (fill.quantity, fill.price) == (130, Decimal("75.05"))
            else:
                with pytest.raises(BrokerError):
                    await broker.snapshot(ticket, "1")
        finally:
            await broker.http.aclose()

    asyncio.run(check())


@pytest.mark.parametrize(
    ("scenario", "lots"),
    [("ladder", n) for n in range(1, 11)]
    + [
        ("t1", 1),
        ("partial", 2),
        ("race", 2),
        ("restart", 2),
        ("reject", 2),
        ("partial_exit", 2),
        ("stop_ack", 1),
        ("validation", 1),
        ("startup_resume_signature", 1),
        ("scheduled_live", 1),
        ("funds", 1),
        ("expired_without_quote", 1),
        ("partial_t1", 2),
        ("partial_entry_t1", 3),
        ("supersede_t1", 2),
        ("t1_book_lost", 2),
        ("t1_book_lost_retry_2", 2),
        ("t1_book_lost_retry_3", 2),
        ("t1_oscillating_book", 2),
        ("t1_zero_fill", 2),
        ("cancel_lost", 2),
        ("ioc_retry", 2),
        ("entry_restart", 2),
        ("snapshot_close_recovery", 2),
        ("day_zero_and_retry", 2),
        ("day_partial_cancel", 2),
        ("entry_ack_lost", 2),
        ("t2_book_lost", 2),
        ("stop_through_bid", 2),
        ("snapshot_manual_close", 2),
        ("database_locked", 1),
        ("pause_inflight", 1),
        ("overlap", 1),
    ],
)
def test_normal_orders_reconcile_owned_stops_and_residual(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scenario: str, lots: int
) -> None:
    class SessionClock(Clock):
        current = NOW

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    monkeypatch.setattr("ares.execution.datetime", SessionClock)
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "ares.execution.lifecycle",
        lambda name, *_args, **fields: events.append((name, fields)),
    )
    path = tmp_path / "normal.sqlite3"
    fixture = make_engine(path, lots=lots)
    fixture.ledger.db.close()
    settings = replace(
        fixture.settings,
        live=replace(
            fixture.settings.shadow,
            confirmed=True,
            exclusive_intraday=True,
            session_day=NOW.date(),
            session_start=time(9, 15),
            session_end=time(15),
            entry_buffer_inr=None,
        ),
        native_live_account="9901",
        normal_live_verified=False,
        normal_live_validation_day=NOW.date(),
        native_startup_live=True,
        native_auto_resume_day=NOW.date() if scenario == "scheduled_live" else None,
        max_active=1,
        trusted_senders={SOURCE: frozenset({SOURCE})},
    )

    async def run() -> None:
        remote = OrderBook(scenario)
        submitted, release = asyncio.Event(), asyncio.Event()

        async def transport(request: httpx.Request) -> httpx.Response:
            if (
                scenario == "pause_inflight"
                and request.method == "POST"
                and json.loads(request.content)["transactionType"] == "BUY"
            ):
                submitted.set()
                await release.wait()
            return remote(request)

        broker = Dhan("9901", "mock-token", 1000, httpx.MockTransport(transport))

        def open_engine() -> Engine:
            engine = Engine(
                settings,
                Ledger(path),
                fixture.instruments,
                Quotes(3, 8),
                broker,
                "controls",
                native=SuperOrderAdapter(
                    broker, approved_account="9901", intraday_only=True
                ),
                normal_native=True,
                legacy_native_fixture=True,
            )
            engine.recover()
            engine.native_order_access = True
            engine.telegram_ready = True
            engine.market_state(True)
            return engine

        engine = open_engine()
        try:
            await engine.reconcile_once()
            if scenario == "scheduled_live":
                engine.paused = True
                engine.ledger.status("paused", "true")
                SessionClock.current = NOW.replace(hour=9, minute=14)
                engine.control()
                assert engine.paused and engine.mode == Mode.SHADOW
                SessionClock.current = NOW.replace(hour=9, minute=15)
                engine.control()
                assert engine.paused and engine.mode == Mode.SHADOW
                engine.observe_market_quote(
                    CONTRACT.security_id,
                    Quote(
                        Decimal("95"),
                        Decimal("96"),
                        650,
                        650,
                        perf_counter_ns(),
                        Decimal("95.5"),
                    ),
                )
                engine.control()
                assert not engine.paused and engine.mode == Mode.LIVE
                enqueue_command(path, "pause")
                engine.control()
                assert engine.paused and not remote.mutations
                return
            assert engine.live_ready() and engine.startup_live_pending
            assert not settings.normal_live_verified
            assert not engine.live_configured(NOW + timedelta(days=1))
            if scenario == "startup_resume_signature":
                engine.paused = True
                engine.ledger.status("paused", "true")
                enqueue_command(path, "resume")
                engine.control()
                assert engine.mode == Mode.SHADOW and engine.startup_live_pending
                assert engine.paused and engine.ledger.setting("paused") == "true"
                rejected = engine.ledger.one(
                    "SELECT result FROM commands ORDER BY rowid DESC"
                )
                assert rejected is not None
                assert rejected["result"] == "invalid control authorization"

                engine.market_state(False)
                enqueue_command(path, "resume", "controls")
                engine.control()
                assert engine.paused and engine.mode == Mode.SHADOW
                blocked = engine.ledger.one(
                    "SELECT result FROM commands ORDER BY rowid DESC"
                )
                assert (
                    blocked is not None
                    and blocked["result"] == "LIVE readiness blocked"
                )

                engine.market_state(True)
                enqueue_command(path, "resume", "controls")
                engine.control()
                assert engine.mode == Mode.LIVE and not engine.startup_live_pending
                assert not engine.paused and not remote.mutations
                return
            engine.control()
            assert engine.mode == Mode.LIVE
            if scenario == "validation":
                invalid = (
                    FIXTURES[0]
                    .replace("LAB-472", "LAB-470")
                    .replace("₹141.20", "₹110.00")
                )
                assert engine.ingest(replay_message(invalid, 10, NOW)) == (
                    "valid tick-aligned option SL, T1 and T2 required"
                )
                assert not remote.mutations
            assert (
                engine.ingest(replay_message(FIXTURES[0], 1, NOW)) == "entry prepared"
            )
            await engine.dispatch_once()
            assert not remote.mutations
            prepared = engine.ledger.active()[0]
            assert prepared["note"] == "awaiting fresh executable quote"
            wait = next(
                fields for event, fields in events if event == "entry_dispatch_wait"
            )
            assert wait["correlation"] == prepared["id"]
            assert (
                wait["blocker"] == prepared["note"]
                and wait["admission_to_observation_ms"] >= 0
            )
            if scenario == "expired_without_quote":
                SessionClock.current = NOW + timedelta(seconds=settings.max_age + 1)
                await engine.dispatch_once()
                expired = engine.ledger.one("SELECT status,note FROM orders")
                assert expired is not None and expired["status"] == "SKIPPED"
                assert expired["note"] == (
                    "entry retired: Telegram freshness window elapsed; "
                    "last blocker: awaiting fresh executable quote"
                )
                assert not remote.mutations
                return
            book(engine, "95.95", "96.10", units=65 if scenario == "partial" else 650)
            if scenario == "database_locked":
                with sqlite3.connect(path) as writer:
                    writer.execute("BEGIN IMMEDIATE")
                    with pytest.raises(sqlite3.OperationalError, match="locked"):
                        await engine.dispatch_once()
                    assert not remote.mutations
                    writer.rollback()
            if scenario == "pause_inflight":
                dispatch = asyncio.create_task(engine.dispatch_once())
                try:
                    await asyncio.wait_for(submitted.wait(), timeout=2)
                    assert engine.ledger.active()[0]["status"] == "SENDING"
                    enqueue_command(path, "pause", "controls")
                    engine.control()
                    assert engine.paused
                finally:
                    release.set()
                    await dispatch
            else:
                await engine.dispatch_once()
            assert (
                remote.mutations == [("POST", "1")]
                and remote.orders["1"]["quantity"] == lots * CONTRACT.lot
            )
            dispatched = next(
                fields for event, fields in events if event == "order_dispatch"
            )
            assert dispatched["correlation"] == prepared["id"]
            assert (
                dispatched["admission_to_dispatch_ms"]
                >= wait["admission_to_observation_ms"]
            )
            if scenario == "funds":
                await engine.reconcile_once()
                rejected = engine.ledger.one("SELECT status,note FROM orders")
                assert rejected is not None and tuple(rejected) == (
                    "REJECTED",
                    "Insufficient funds",
                )
                assert engine.ledger.trade(TRADE)["remaining"] == 0
                return
            units = (
                2 * CONTRACT.lot
                if scenario == "partial_entry_t1"
                else CONTRACT.lot
                if scenario == "partial"
                else lots * CONTRACT.lot
            )
            remote.fill("1", units)
            if scenario == "entry_ack_lost":
                order = engine.ledger.active()[0]
                assert order["status"] == "UNCERTAIN" and order["broker_id"] is None
                engine.ledger.db.close()
                engine = open_engine()
                book(engine, "95.95", "96.10")
                await engine.reconcile_once()
                assert engine.ledger.trade(TRADE)["bought"] == 130
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.mutations == [("POST", "1"), ("POST", "2")]
                assert remote.orders["2"]["orderType"] == "STOP_LOSS"
                assert remote.orders["2"]["quantity"] == 130
                return
            if scenario in {"snapshot_close_recovery", "snapshot_manual_close"}:
                remote.ambiguous_order_lookup = True
                await engine.reconcile_once()
                unresolved = engine.ledger.active()[0]
                assert unresolved["status"] == "UNCERTAIN"
                assert (
                    unresolved["note"]
                    == "Dhan order snapshot must contain exactly one order"
                )
                assert engine.ledger.trade(TRADE)["bought"] == 0
                assert not engine.live_ready()
                assert (
                    engine.ingest(replay_message(FIXTURES[-1], 2, NOW))
                    == "full exit requested"
                )
                assert remote.mutations == [("POST", "1")]

                if scenario == "snapshot_manual_close":
                    remote.orders["2"] = remote.orders["1"] | {
                        "orderId": "2",
                        "correlationId": "separate-manual-order",
                        "transactionType": "SELL",
                    }

                remote.ambiguous_order_lookup = False
                engine.ledger.db.close()
                engine = open_engine()
                book(engine, "95.95", "96.10")
                await engine.reconcile_once()
                assert engine.ledger.trade(TRADE)["bought"] == units
                await engine.dispatch_once()
                if scenario == "snapshot_manual_close":
                    assert remote.mutations == [("POST", "1")]
                    assert engine.ledger.trade(TRADE)["remaining"] == units
                    assert (
                        "differ from tracked LIVE ownership"
                        in engine.live_entry_block()
                    )
                else:
                    await engine.reconcile_once()
                    assert remote.mutations == [("POST", "1"), ("POST", "2")]
                    assert remote.orders["2"]["transactionType"] == "SELL"
                    assert remote.orders["2"]["quantity"] == units
                    assert engine.ledger.trade(TRADE)["remaining"] == 0
                return

            if scenario == "entry_restart":
                engine.ledger.db.close()
                engine = open_engine()
                book(engine, "95.95", "96.10")
            await engine.reconcile_once()
            assert not engine.live_ready()
            if scenario in {"partial", "partial_entry_t1"}:
                assert remote.mutations[-1] == ("DELETE", "1")
                await engine.reconcile_once()
            await engine.dispatch_once()
            assert remote.orders["2"]["orderType"] == "STOP_LOSS"
            assert remote.orders["2"]["quantity"] == units
            if scenario == "stop_ack":
                assert engine.ledger.active()[0]["status"] == "UNCERTAIN"
                engine.ledger.db.close()
                engine = open_engine()
            await engine.reconcile_once()
            if scenario == "stop_ack":
                assert engine.ledger.active()[0]["status"] == "OPEN"
                assert remote.mutations == [("POST", "1"), ("POST", "2")]

            if scenario == "stop_through_bid":
                assert (
                    engine.ingest(replay_message(FIXTURES[-1], 2, NOW))
                    == "full exit requested"
                )
                book(engine, "74.75", "74.80")
                await engine.reconcile_once()
                await engine.dispatch_once()
                assert remote.mutations == [("POST", "1"), ("POST", "2")]
                assert remote.orders["2"]["orderStatus"] == "PENDING"
                assert not engine.live_ready()
                remote.fill("2", units)
                await engine.reconcile_once()
                assert engine.ledger.trade(TRADE)["remaining"] == 0
                assert engine.ledger.trade(TRADE)["exit_trigger"] == "option SL"
                assert remote.mutations == [("POST", "1"), ("POST", "2")]
                return

            if scenario == "day_partial_cancel":
                assert (
                    engine.ingest(replay_message(FIXTURES[-1], 2, NOW))
                    == "full exit requested"
                )
                await engine.reconcile_once()
                await engine.reconcile_once()
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.orders["3"]["orderStatus"] == "PART_TRADED"
                assert engine.ledger.trade(TRADE)["remaining"] == 65
                SessionClock.current += timedelta(seconds=4)
                book(engine, "95.95", "96.10")
                await engine.reconcile_once()
                assert remote.mutations[-1] == ("DELETE", "3")
                await engine.dispatch_once()
                assert len(remote.orders) == 3
                await engine.reconcile_once()
                await engine.dispatch_once()
                assert remote.orders["4"]["orderType"] == "STOP_LOSS"
                assert remote.orders["4"]["quantity"] == 65
                await engine.reconcile_once()
                SessionClock.current += timedelta(seconds=4)
                book(engine, "95.65", "95.70")
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.orders["4"]["orderStatus"] == "PENDING"
                assert len(remote.orders) == 4
                book(engine, "95.95", "96.10")
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.mutations[-1] == ("DELETE", "4")
                await engine.reconcile_once()
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.orders["5"]["quantity"] == 65
                assert engine.ledger.trade(TRADE)["remaining"] == 0
                return

            if scenario == "day_zero_and_retry":
                assert (
                    engine.ingest(replay_message(FIXTURES[-1], 2, NOW))
                    == "full exit requested"
                )
                for attempt in range(3):
                    stop_id = str(len(remote.orders))
                    assert remote.orders[stop_id]["orderType"] == "STOP_LOSS"
                    assert remote.orders[stop_id]["orderStatus"] == "PENDING"
                    await engine.reconcile_once()
                    assert remote.mutations[-1] == ("DELETE", stop_id)
                    await engine.reconcile_once()
                    await engine.dispatch_once()
                    exit_id = str(len(remote.orders))
                    assert exit_id != stop_id
                    assert remote.orders[exit_id]["validity"] == "DAY"
                    assert remote.orders[exit_id]["orderStatus"] == "PENDING"
                    await engine.reconcile_once()
                    assert remote.orders[exit_id]["orderStatus"] == "PENDING"
                    SessionClock.current += timedelta(seconds=4)
                    book(engine, "95.95", "96.10")
                    await engine.reconcile_once()
                    assert remote.mutations[-1] == ("DELETE", exit_id)
                    await engine.dispatch_once()
                    assert len(remote.orders) == int(exit_id)
                    await engine.reconcile_once()
                    if attempt == 0:
                        # Miss the retry time before there is any confirmed protection.
                        SessionClock.current += timedelta(seconds=4)
                        book(engine, "95.95", "96.10")
                    await engine.dispatch_once()
                    working = [
                        r
                        for r in remote.orders.values()
                        if r["orderStatus"] == "PENDING"
                    ]
                    assert len(working) == 1 and working[0]["orderType"] == "STOP_LOSS"
                    assert working[0]["quantity"] == 130
                    await engine.dispatch_once()
                    assert len(remote.orders) == int(exit_id) + 1
                    await engine.reconcile_once()
                    if attempt < 2:
                        SessionClock.current += timedelta(seconds=4)
                        book(engine, "95.95", "96.10")
                        await engine.dispatch_once()
                trade = engine.ledger.trade(TRADE)
                assert trade["remaining"] == 130 and trade["exit_block"] == 1
                assert trade["exit_retries"] == 2 and trade["exit_retry_at"] is None
                assert trade["exit_floor"] == "95.75"
                await engine.dispatch_once()
                assert remote.mutations[-1] == ("POST", str(len(remote.orders)))
                return

            if scenario in {"t1_oscillating_book", "t1_zero_fill"}:
                for attempt in range(1, 4):
                    stop_id = str(len(remote.orders))
                    book(engine, "119.60", "119.70")
                    await engine.reconcile_once()
                    assert remote.mutations[-1] == ("DELETE", stop_id)
                    await engine.reconcile_once()
                    if scenario == "t1_oscillating_book":
                        book(engine, "118.80", "118.90")
                    await engine.dispatch_once()
                    await engine.reconcile_once()
                    await engine.dispatch_once()
                    replacement = remote.orders[str(len(remote.orders))]
                    assert replacement["orderType"] == "STOP_LOSS"
                    assert replacement["triggerPrice"] == 75.25
                    assert replacement["quantity"] == units
                    assert engine.ledger.trade(TRADE)["t1_attempts"] == attempt
                    assert engine.ledger.trade(TRADE)["sold"] == 0
                    await engine.reconcile_once()

                engine.ledger.db.close()
                engine = open_engine()
                await engine.reconcile_once()
                mutations = remote.mutations.copy()
                for bid, ask in [("119.60", "119.70"), ("118.80", "118.90")] * 2:
                    book(engine, bid, ask)
                    await engine.reconcile_once()
                    await engine.dispatch_once()
                assert remote.mutations == mutations
                remote.scenario = "emergency"
                engine.emergency()
                await engine.reconcile_once()
                await engine.reconcile_once()
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert engine.ledger.trade(TRADE)["remaining"] == 0
                return

            if scenario in {
                "ladder",
                "partial_entry_t1",
                "partial_t1",
                "supersede_t1",
                "t1_book_lost",
                "t1_book_lost_retry_2",
                "t1_book_lost_retry_3",
                "t2_book_lost",
            }:
                trade = engine.ledger.trade(TRADE)
                first = (
                    (units // CONTRACT.lot // 2) * CONTRACT.lot
                    if units > CONTRACT.lot
                    else units
                )
                assert trade["t1_quantity"] == first
                assert trade["runner_stop"] is None
                book(engine, "119.60", "119.70")
                await engine.reconcile_once()
                assert remote.mutations[-1] == ("DELETE", "2")
                if scenario.startswith("t1_book_lost_retry"):
                    attempts = int(scenario[-1])
                    for _ in range(attempts - 1):
                        assert remote.orders["2"]["orderStatus"] == "PENDING"
                        SessionClock.current += timedelta(seconds=11)
                        await engine.reconcile_once()
                    assert remote.mutations.count(("DELETE", "2")) == attempts
                await engine.dispatch_once()
                assert (
                    "3" not in remote.orders
                )  # The old stop must be terminal before the sell.
                await engine.reconcile_once()
                if scenario == "supersede_t1":
                    engine.emergency()
                if scenario.startswith("t1_book_lost"):
                    book(engine, "118.80", "118.90")
                    if scenario == "t1_book_lost":
                        await engine.dispatch_once()
                        assert "3" not in remote.orders
                    else:
                        stop = engine.ledger.one(
                            "SELECT status,cancel_sent FROM orders WHERE broker_id='2'"
                        )
                        assert stop is not None
                        assert tuple(stop) == ("CANCELLED", int(scenario[-1]))
                        # Recover a withdrawn T1 reservation with no sell intent.
                        with engine.ledger.db:
                            engine.ledger.write(
                                "UPDATE trades SET exit_target=0 WHERE id=?", (TRADE,)
                            )
                            engine.ledger.finalize(TRADE)
                    await engine.dispatch_once()
                    assert remote.orders["3"]["orderType"] == "STOP_LOSS"
                    assert remote.orders["3"]["triggerPrice"] == 75.25
                    assert remote.orders["3"]["quantity"] == units
                    return
                await engine.dispatch_once()
                assert remote.orders["3"]["quantity"] == (
                    units if scenario == "supersede_t1" else first
                )
                await engine.reconcile_once()
                if first == units or scenario == "supersede_t1":
                    assert engine.ledger.trade(TRADE)["remaining"] == 0
                    return

                if scenario == "partial_t1":
                    assert engine.ledger.trade(TRADE)["runner_stop"] is None
                    await engine.dispatch_once()
                    assert remote.orders["4"]["triggerPrice"] == 75.25
                    assert remote.orders["4"]["quantity"] == units - 20
                    await engine.reconcile_once()
                    book(engine, "119.60", "119.70")
                    await engine.reconcile_once()
                    await engine.reconcile_once()
                    await engine.dispatch_once()
                    assert remote.orders["5"]["quantity"] == first - 20
                    await engine.reconcile_once()

                assert engine.ledger.trade(TRADE)["runner_stop"] == "96.60"
                # Recover the tranche and desired stop before the replacement was sent.
                engine.ledger.db.close()
                engine = open_engine()
                book(engine, "120.00", "120.10")
                await engine.reconcile_once()
                await engine.dispatch_once()
                stop_id = str(len(remote.orders))
                residual = units - first
                assert remote.orders[stop_id]["orderType"] == "STOP_LOSS"
                assert remote.orders[stop_id]["triggerPrice"] == 96.6
                assert remote.orders[stop_id]["quantity"] == residual
                await engine.reconcile_once()
                book(engine, "119.60", "119.70")
                await engine.reconcile_once()
                assert remote.orders[stop_id]["orderStatus"] == "PENDING"
                book(engine, "141.20", "141.25")
                await engine.reconcile_once()
                assert remote.mutations[-1] == ("DELETE", stop_id)
                await engine.reconcile_once()
                if scenario == "t2_book_lost":
                    book(engine, "120.00", "120.10")
                    await engine.dispatch_once()
                    await engine.dispatch_once()
                    await engine.reconcile_once()
                    replacement = remote.orders[str(len(remote.orders))]
                    assert replacement["orderType"] == "STOP_LOSS"
                    assert replacement["quantity"] == residual
                    assert replacement["triggerPrice"] == 96.6
                    assert engine.ledger.trade(TRADE)["remaining"] == residual
                    return
                await engine.dispatch_once()
                assert remote.orders[str(len(remote.orders))]["quantity"] == residual
                await engine.reconcile_once()
                assert engine.ledger.trade(TRADE)["remaining"] == 0
                assert engine.ledger.trade(TRADE)["sold"] == units
                assert engine.ledger.trade(TRADE)["exit_trigger"] == "option T2"
                return

            if scenario == "validation":
                assert engine.live_ready()
                another = replay_message(
                    FIXTURES[0].replace("LAB-472", "LAB-473"), 2, NOW
                )
                assert engine.ingest(another) == "entry prepared"
                assert engine.ingest(another) == "duplicate revision"
                return
            if scenario == "overlap":
                other = replay_message(
                    FIXTURES[0].replace("LAB-472", "LAB-473"), 2, NOW
                )
                assert engine.ingest(other) == "entry prepared"
                await engine.dispatch_once()
                remote.fill("3", CONTRACT.lot)
                await engine.reconcile_once()
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.orders["4"]["orderType"] == "STOP_LOSS"
                assert (
                    engine.ingest(replay_message(FIXTURES[-1], 3, NOW))
                    == "full exit requested"
                )
                await engine.reconcile_once()
                await engine.reconcile_once()
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.orders["5"]["quantity"] == CONTRACT.lot
                assert remote.orders["4"]["orderStatus"] == "PENDING"
                assert engine.ledger.trade(TRADE)["remaining"] == 0
                assert engine.ledger.trade(f"{SOURCE}/2")["remaining"] == CONTRACT.lot
                return
            if scenario == "partial":
                engine.emergency()
            elif scenario in {"restart", "cancel_lost", "entry_restart"}:
                assert (
                    engine.ingest(replay_message(FIXTURES[-1], 2, NOW))
                    == "full exit requested"
                )
            elif scenario in {"partial_exit", "ioc_retry"}:
                SessionClock.current = NOW.replace(hour=15, minute=10)
                engine.intraday_tick(SessionClock.current)
            elif scenario != "reject":
                book(engine, "119.60", "119.70")

            await engine.reconcile_once()
            if scenario == "cancel_lost":
                assert remote.mutations.count(("DELETE", "2")) == 1
                assert remote.orders["2"]["orderStatus"] == "PENDING"
                engine.ledger.db.close()
                engine = open_engine()
                await engine.reconcile_once()
                await engine.dispatch_once()
                assert "3" not in remote.orders
                SessionClock.current += timedelta(seconds=11)
                book(engine, "119.60", "119.70")
                await engine.reconcile_once()
                assert remote.mutations.count(("DELETE", "2")) == 2
                assert remote.orders["2"]["orderStatus"] == "CANCELLED"
            if scenario != "reject":
                assert remote.mutations[-1] == ("DELETE", "2")
                await engine.dispatch_once()
                assert (
                    "3" not in remote.orders
                )  # A cancel reply alone cannot release the exit.
                if scenario == "restart":
                    engine.ledger.db.close()
                    engine = open_engine()
                    book(engine, "95.95", "96.10")
                await engine.reconcile_once()

            await engine.dispatch_once()
            await engine.reconcile_once()
            if scenario == "race":
                assert len(remote.orders) == 2
            else:
                assert remote.orders["3"]["quantity"] == units
                expected = (
                    "DAY"
                    if scenario
                    in {
                        "partial",
                        "restart",
                        "cancel_lost",
                        "entry_restart",
                        "partial_exit",
                        "ioc_retry",
                        "reject",
                    }
                    else "IOC"
                )
                assert remote.orders["3"]["validity"] == expected
            if scenario == "cancel_lost":
                snapshots = [
                    fields for event, fields in events if event == "broker_snapshot"
                ]
                filled_buy, working_stop, cancelled_stop, filled_exit = (
                    next(
                        x
                        for x in snapshots
                        if x["order"] == order and x["status"] == status
                    )
                    for order, status in (
                        ("1", "TRADED"),
                        ("2", "PENDING"),
                        ("2", "CANCELLED"),
                        ("3", "TRADED"),
                    )
                )
                assert filled_buy["side"] == "BUY" and filled_buy["residual"] == units
                assert (
                    working_stop["trigger"] == "75.25"
                    and working_stop["quantity"] == units
                )
                assert working_stop["observed_ns"] >= filled_buy["observed_ns"]
                assert cancelled_stop["filled"] == 0 and not filled_exit["t1_tranche"]
                assert (
                    filled_exit["residual"] == 0
                    and filled_exit["observed_ns"] >= cancelled_stop["observed_ns"]
                )
            if scenario in {"partial_exit", "ioc_retry"}:
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.orders["4"]["orderType"] == "STOP_LOSS"
                assert remote.orders["4"]["quantity"] == 65
                assert not engine.live_ready()
                assert engine.ledger.trade(TRADE)["remaining"] == 65
                if scenario == "ioc_retry":
                    engine.ledger.db.close()
                    engine = open_engine()
                    SessionClock.current += timedelta(seconds=5)
                    book(engine, "95.95", "96.10")
                    remote.account_offline = True
                    await engine.reconcile_once()
                    await engine.dispatch_once()
                    assert remote.mutations[-1] == ("POST", "4")
                    remote.account_offline = False
                    await engine.reconcile_once()
                    await engine.dispatch_once()
                    await engine.reconcile_once()
                    assert remote.mutations[-1] == ("DELETE", "4")
                    await engine.reconcile_once()
                    await engine.dispatch_once()
                    await engine.reconcile_once()
                    assert remote.orders["5"]["quantity"] == 65
                    assert engine.ledger.trade(TRADE)["remaining"] == 0
            else:
                assert engine.ledger.trade(TRADE)["remaining"] == 0
        finally:
            engine.ledger.db.close()
            await broker.http.aclose()

    asyncio.run(run())


def test_record_verified_manual_broker_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    engine = make_engine(tmp_path / "manual-exit.sqlite3", lots=2)
    ledger = engine.ledger
    engine.market_state(True)
    assert engine.ingest(replay_message(FIXTURES[0], 1, NOW)) == "entry prepared"
    entry = ledger.active()[0]["id"]
    with ledger.db:
        ledger.write(
            "UPDATE trades SET mode='LIVE',normal_order=1,state='EXIT',close_all=1"
        )
        ledger.write("UPDATE orders SET status='UNCERTAIN',price='75.70',broker_id='1'")
    with pytest.raises(ValueError, match="Pause new entries"):
        candidate(ledger.db, entry, "1")
    ledger.status("paused", "true")
    row = candidate(ledger.db, entry, "1")
    remote = OrderBook("manual")
    buy = {
        "dhanClientId": "9901",
        "orderId": "1",
        "correlationId": entry,
        "securityId": CONTRACT.security_id,
        "transactionType": "BUY",
        "exchangeSegment": "NSE_FNO",
        "productType": "INTRADAY",
        "orderType": "LIMIT",
        "orderStatus": "TRADED",
        "quantity": 130,
        "filledQty": 130,
        "price": 75.70,
    }
    sell = buy | {
        "orderId": "2",
        "correlationId": "NA",
        "transactionType": "SELL",
        "orderType": "MARKET",
        "price": 57.40,
    }
    remote.orders.update({"1": buy, "2": sell})

    def read(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        path = request.url.path
        if path == "/v2/profile":
            return httpx.Response(200, json={"dhanClientId": "9901"})
        if path == "/v2/orders":
            return httpx.Response(200, json=[buy, sell])
        response = remote(request)
        if path.startswith("/v2/trades/"):
            (fill,) = response.json()
            is_buy = path.endswith("/1")
            when = NOW if is_buy else NOW + timedelta(minutes=4, seconds=21)
            payload = fill | {
                "tradedPrice": 75.05 if is_buy else 57.40,
                "exchangeTime": when.strftime("%Y-%m-%d %H:%M:%S"),
            }
            return httpx.Response(200, json=[payload])
        return response

    async def verify() -> None:
        broker = Dhan(
            "9901",
            "mock-token",
            1000,
            httpx.MockTransport(read),
            read_only=True,
            account_read=True,
        )
        try:
            effects = await evidence(broker, "9901", row, "2")
            record(ledger.db, row, *effects)
            with pytest.raises(ValueError, match="unresolved native entry"):
                record(ledger.db, row, *effects)
        finally:
            await broker.http.aclose()

    try:
        asyncio.run(verify())
        closed = ledger.trade(TRADE)
        assert (closed["bought"], closed["sold"], closed["remaining"]) == (130, 130, 0)
        assert (closed["state"], closed["exit_trigger"]) == (
            "CLOSED",
            "manual broker exit",
        )
        assert [
            (r["quantity"], r["price"])
            for r in ledger.all("SELECT quantity,price FROM fills ORDER BY observed_at")
        ] == [(130, "75.05"), (130, "57.4")]
        assert ledger.setting("paused") == "true"
        assert not remote.mutations
    finally:
        ledger.db.close()


def test_actual_wire_shapes_keep_order_identity_and_split_fills() -> None:
    calls = []
    fixtures = json.loads(
        (Path(__file__).parent / "fixtures/dhan_wire_orders.json").read_text(
            encoding="utf-8"
        )
    )

    def read(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        route = request.url.path.removeprefix("/v2/")
        calls.append(route)
        return httpx.Response(200, json=fixtures[route])

    async def check() -> None:
        broker = Dhan(
            "9901",
            "mock",
            1000,
            httpx.MockTransport(read),
            read_only=True,
            account_read=True,
        )
        try:
            for oid in ("1001", "1002", "1003", "1004", "1005"):
                (order,) = fixtures[f"orders/{oid}"]
                ticket = Ticket(
                    order["correlationId"],
                    order["securityId"],
                    Side(order["transactionType"]),
                    order["quantity"],
                    Decimal(str(order["price"])),
                    order["productType"],
                    Decimal(str(order["triggerPrice"]))
                    if order["orderType"] == "STOP_LOSS"
                    else None,
                )
                result = await broker.snapshot(ticket, oid)
                assert result.status == order["orderStatus"]
                assert sum(f.quantity for f in result.fills) == int(order["filledQty"])
                recorded = fixtures.get(f"trades/{oid}", [])
                assert [(f.quantity, f.price) for f in result.fills] == [
                    (r["tradedQuantity"], Decimal(str(r["tradedPrice"])))
                    for r in recorded
                ]
                if ticket.correlation != "NA":
                    by_correlation = await broker.snapshot(ticket, None)
                    assert (by_correlation.order_id, by_correlation.fills) == (
                        result.order_id,
                        result.fills,
                    )
            assert await broker.account(intraday_only=True) == ({}, set())
        finally:
            await broker.http.aclose()

    asyncio.run(check())
    assert {
        "orders",
        "positions",
        "orders/external/ares-fixture-4",
        "trades/1005",
    } <= set(calls)
