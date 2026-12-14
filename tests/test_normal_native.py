"""Exercise the native normal-order lifecycle against Dhan HTTP fixtures."""

import asyncio
import json
from dataclasses import replace
from datetime import time, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from test_independent_shadow import CONTRACT, NOW, TRADE, Clock, book, make_engine
from test_representative_replay import FIXTURES, replay_message

from ares.broker import TERMINAL, Dhan
from ares.execution import Engine
from ares.ledger import Ledger
from ares.market_data import Quotes
from ares.models import Mode
from ares.replay import SOURCE
from ares.super_orders import SuperOrderAdapter


class OrderBook:
    def __init__(self, scenario: str) -> None:
        self.scenario = scenario
        self.orders: dict[str, dict[str, Any]] = {}
        self.mutations: list[tuple[str, str]] = []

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
                assert row["orderType"] == "LIMIT" and row["validity"] == "IOC"
                if self.scenario == "partial_exit" or (
                    self.scenario == "partial_t1" and identifier == "3"
                ):
                    self.fill(identifier, 65 if self.scenario == "partial_exit" else 20)
                    self.orders[identifier]["orderStatus"] = "CANCELLED"
                else:
                    self.fill(identifier, row["quantity"])
            if self.scenario == "stop_ack" and row["orderType"] == "STOP_LOSS":
                raise httpx.ReadTimeout("stop response lost", request=request)
            return httpx.Response(200, json={"orderId": identifier})
        if request.method == "DELETE":
            identifier = endpoint.removeprefix("orders/")
            row = self.orders[identifier]
            self.mutations.append(("DELETE", identifier))
            if self.scenario == "race" and row["orderType"] == "STOP_LOSS":
                self.fill(identifier, row["quantity"])
            else:
                row["orderStatus"] = "CANCELLED"
            if self.scenario == "restart" and row["orderType"] == "STOP_LOSS":
                raise httpx.ReadTimeout("cancel response lost", request=request)
            return httpx.Response(204)
        if endpoint == "super/orders":
            return httpx.Response(200, json=[])
        if endpoint == "positions":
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
            return httpx.Response(200, json=self.orders[endpoint.rsplit("/", 1)[1]])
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
        ("funds", 1),
        ("expired_without_quote", 1),
        ("partial_t1", 2),
        ("partial_entry_t1", 3),
        ("supersede_t1", 2),
        ("t1_book_lost", 2),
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
        max_active=1,
        trusted_senders={SOURCE: frozenset({SOURCE})},
    )

    async def run() -> None:
        remote = OrderBook(scenario)
        broker = Dhan("9901", "mock-token", 1000, httpx.MockTransport(remote))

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
            )
            engine.recover()
            engine.native_order_access = True
            engine.telegram_ready = True
            engine.market_state(True)
            return engine

        engine = open_engine()
        try:
            await engine.reconcile_once()
            assert engine.live_ready() and engine.startup_live_pending
            assert not settings.normal_live_verified
            assert not engine.live_configured(NOW + timedelta(days=1))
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
            await engine.dispatch_once()
            assert (
                remote.mutations == [("POST", "1")]
                and remote.orders["1"]["quantity"] == lots * CONTRACT.lot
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

            if scenario in {
                "ladder",
                "partial_entry_t1",
                "partial_t1",
                "supersede_t1",
                "t1_book_lost",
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
                await engine.dispatch_once()
                assert (
                    "3" not in remote.orders
                )  # The old stop must be terminal before the sell.
                await engine.reconcile_once()
                if scenario == "supersede_t1":
                    engine.emergency()
                if scenario == "t1_book_lost":
                    book(engine, "118.80", "118.90")
                    await engine.dispatch_once()
                    assert "3" not in remote.orders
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
            if scenario == "partial":
                engine.emergency()
            elif scenario == "restart":
                assert (
                    engine.ingest(replay_message(FIXTURES[-1], 2, NOW))
                    == "full exit requested"
                )
            elif scenario == "partial_exit":
                SessionClock.current = NOW.replace(hour=15, minute=10)
                engine.intraday_tick(SessionClock.current)
            elif scenario != "reject":
                book(engine, "119.60", "119.70")

            await engine.reconcile_once()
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
                assert remote.orders["3"]["validity"] == "IOC"
            if scenario == "partial_exit":
                await engine.dispatch_once()
                await engine.reconcile_once()
                assert remote.orders["4"]["orderType"] == "STOP_LOSS"
                assert remote.orders["4"]["quantity"] == 65
                assert not engine.live_ready()
                assert engine.ledger.trade(TRADE)["remaining"] == 65
            else:
                assert engine.ledger.trade(TRADE)["remaining"] == 0
        finally:
            engine.ledger.db.close()
            await broker.http.aclose()

    asyncio.run(run())
