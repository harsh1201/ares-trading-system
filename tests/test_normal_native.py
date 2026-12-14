"""Exercise the native normal-order lifecycle against Dhan HTTP fixtures."""

import asyncio
import json
from dataclasses import replace
from datetime import time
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
            elif row["orderType"] == "STOP_LOSS":
                assert (row["triggerPrice"], row["price"], row["validity"]) == (
                    75.25,
                    75.2,
                    "DAY",
                )
                if self.scenario == "reject":
                    self.orders[identifier]["orderStatus"] = "REJECTED"
            else:
                assert row["orderType"] == "LIMIT" and row["validity"] == "IOC"
                if self.scenario == "partial_exit":
                    self.fill(identifier, 65)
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
    "scenario",
    ["t1", "partial", "race", "restart", "reject", "partial_exit", "stop_ack"],
)
def test_normal_orders_reconcile_owned_stops_and_residual(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scenario: str
) -> None:
    class SessionClock(Clock):
        current = NOW

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    monkeypatch.setattr("ares.execution.datetime", SessionClock)
    path = tmp_path / "normal.sqlite3"
    fixture = make_engine(path, lots=2)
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
        normal_live_verified=True,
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
            book(engine, "95.95", "96.10")
            return engine

        engine = open_engine()
        try:
            await engine.reconcile_once()
            assert engine.live_ready()
            engine.mode = Mode.LIVE
            assert (
                engine.ingest(replay_message(FIXTURES[0], 1, NOW)) == "entry prepared"
            )
            await engine.dispatch_once()
            assert (
                remote.mutations == [("POST", "1")]
                and remote.orders["1"]["quantity"] == 130
            )
            units = 65 if scenario == "partial" else 130
            remote.fill("1", units)
            await engine.reconcile_once()
            assert not engine.live_ready()
            if scenario == "partial":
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
