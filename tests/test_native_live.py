import asyncio
import json
from dataclasses import replace
from datetime import time, timedelta
from pathlib import Path

import httpx
import pytest
from test_independent_shadow import CONTRACT, NOW, TRADE, Clock, book, make_engine
from test_representative_replay import FIXTURES, replay_message

from ares.broker import BrokerError, Dhan
from ares.config import load_secrets
from ares.execution import Engine
from ares.ledger import Ledger, enqueue_command
from ares.market_data import Quotes
from ares.models import Mode
from ares.replay import SOURCE
from ares.super_orders import SuperOrderAdapter


class NativeTransport:
    def __init__(self, quantity: int):
        self.quantity = quantity
        self.correlation = ""
        self.filled = False
        self.partial_fill = 0
        self.entry_expired = False
        self.native_target_filled = False
        self.target = "PENDING"
        self.stop = "PENDING"
        self.mutations: list[str] = []
        self.external = False
        self.external_parked = False
        self.external_margin = False
        self.lose_ack = False

    @property
    def entry_filled(self) -> int:
        return self.quantity if self.filled else self.partial_fill

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/v2/")
        if request.method == "POST" and path == "super/orders":
            data = json.loads(request.content)
            self.correlation = data["correlationId"]
            assert (
                data["price"],
                data["targetPrice"],
                data["stopLossPrice"],
                data["trailingJump"],
                data["quantity"],
            ) == (96.6, 119.6, 75.25, 0, self.quantity)
            self.mutations.append(path)
            if self.lose_ack:
                raise httpx.ReadTimeout("mock response lost", request=request)
            return httpx.Response(
                200, json={"orderId": "1001", "orderStatus": "PENDING"}
            )
        if path == "positions":
            rows = (
                [
                    {
                        "exchangeSegment": "NSE_FNO",
                        "securityId": CONTRACT.security_id,
                        "productType": "INTRADAY",
                        "netQty": self.entry_filled,
                    }
                ]
                if self.entry_filled and not self.native_target_filled
                else []
            )
            if self.external_margin:
                rows.append(
                    {
                        "exchangeSegment": "NSE_FNO",
                        "securityId": CONTRACT.security_id,
                        "productType": "MARGIN",
                        "netQty": -65,
                    }
                )
            return httpx.Response(200, json=rows)
        if path == "orders" and request.method == "GET":
            rows = (
                [
                    {
                        "exchangeSegment": "NSE_FNO",
                        "productType": "INTRADAY",
                        "orderStatus": "PENDING",
                        "orderId": "8000",
                    }
                ]
                if self.external
                else []
            )
            if self.external_margin:
                rows.append(
                    {
                        "exchangeSegment": "NSE_FNO",
                        "productType": "MARGIN",
                        "orderStatus": "PENDING",
                        "orderId": "8001",
                    }
                )
            return httpx.Response(200, json=rows)
        if path == "super/orders" and request.method == "GET":
            rows = (
                [
                    {
                        "orderId": "1001",
                        "dhanClientId": "9901",
                        "correlationId": self.correlation,
                        "securityId": CONTRACT.security_id,
                        "productType": "INTRADAY",
                        "exchangeSegment": "NSE_FNO",
                        "transactionType": "BUY",
                        "orderType": "LIMIT",
                        "legName": "ENTRY_LEG",
                        "filledQty": self.entry_filled,
                        "price": 96.6,
                        "quantity": self.quantity,
                        "orderStatus": (
                            "EXPIRED"
                            if self.entry_expired
                            else "TRADED"
                            if self.filled
                            else "PART_TRADED"
                            if self.entry_filled
                            else "PENDING"
                        ),
                        "legDetails": [
                            {
                                "orderId": "1001",
                                "legName": name,
                                "transactionType": "SELL",
                                "totalQuatity": self.entry_filled,
                                "orderStatus": status,
                                "price": 119.60 if name == "TARGET_LEG" else 75.25,
                                "trailingJump": 0,
                            }
                            for name, status in (
                                ("TARGET_LEG", self.target),
                                ("STOP_LOSS_LEG", self.stop),
                            )
                        ],
                    }
                ]
                if self.correlation
                else []
            )
            for active, product in (
                (self.external_parked, "INTRADAY"),
                (self.external_margin, "MARGIN"),
            ):
                if active:
                    rows.append(
                        {
                            "dhanClientId": "9901",
                            "exchangeSegment": "NSE_FNO",
                            "productType": product,
                            "orderId": "900" + product[0],
                            "orderStatus": "TRADED",
                            "legDetails": [{"orderStatus": "INACTIVE"}],
                        }
                    )
            return httpx.Response(200, json=rows)
        if path == "trades/1001":
            rows = [self.trade("BUY", "entry", 96.1)] if self.entry_filled else []
            if self.native_target_filled:
                rows.append(
                    {**self.trade("SELL", "exit", 119.65), "legName": "TARGET_LEG"}
                )
            return httpx.Response(200, json=rows)
        if request.method == "DELETE" and path.startswith("super/orders/1001/"):
            self.mutations.append(path)
            if path.endswith("TARGET_LEG"):
                self.target = "CANCELLED"
            elif path.endswith("STOP_LOSS_LEG"):
                self.stop = "CANCELLED"
            else:
                raise AssertionError(path)
            return httpx.Response(204)
        if request.method == "POST" and path == "orders":
            assert json.loads(request.content)["transactionType"] == "SELL"
            self.mutations.append("standalone exit")
            return httpx.Response(
                200, json={"orderId": "2001", "orderStatus": "PENDING"}
            )
        raise AssertionError((request.method, path))

    def trade(self, side: str, identity: str, price: float) -> dict:
        return {
            "dhanClientId": "9901",
            "orderId": "1001",
            "exchangeTradeId": identity,
            "tradedPrice": price,
            "tradedQuantity": self.entry_filled,
            "transactionType": side,
            "securityId": CONTRACT.security_id,
            "exchangeSegment": "NSE_FNO",
            "productType": "INTRADAY",
        }


@pytest.mark.parametrize(
    "external_or_target",
    [
        "early",
        "external",
        "parked",
        "margin",
        "target",
        "restart",
        "startup",
        "multi_target",
        "unfilled_close",
        "partial_expiry",
    ],
)
def test_native_engine_production_transport_is_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, external_or_target: str
) -> None:
    class SessionClock(Clock):
        current = NOW

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    monkeypatch.setattr("ares.execution.datetime", SessionClock)
    path = tmp_path / "native.sqlite3"
    fixture = make_engine(path)
    fixture.ledger.db.close()
    scoped = external_or_target in {"parked", "margin", "multi_target"}
    lots = 2 if external_or_target in {"multi_target", "partial_expiry"} else 1
    quantity = lots * CONTRACT.lot
    config = replace(
        fixture.settings,
        live=replace(
            fixture.settings.shadow,
            confirmed=True,
            dedicated_account=not scoped,
            exclusive_intraday=scoped,
            session_day=NOW.date(),
            session_start=time(9, 15),
            session_end=time(15),
            entry_buffer_inr=None,
        ),
        native_live_account="9901",
        native_live_verified=True,
        native_startup_live=external_or_target == "startup",
        native_provider_max_age=180,
        trusted_senders={SOURCE: frozenset({SOURCE})},
    )
    remote = NativeTransport(quantity)
    remote.lose_ack = external_or_target == "restart"
    remote.external_margin = external_or_target == "margin"
    broker = Dhan("9901", "mock-token", 1000, httpx.MockTransport(remote))
    engine = Engine(
        config,
        Ledger(path),
        fixture.instruments,
        Quotes(3, 8),
        broker,
        "controls",
        native=SuperOrderAdapter(broker, approved_account="9901", intraday_only=scoped),
    )

    async def run() -> None:
        nonlocal engine
        engine.recover()
        engine.telegram_ready = True
        engine.market_state(True)
        book(engine, "95.95", "96.10", quantity)
        await engine.reconcile_once()
        enqueue_command(path, "live", "incorrect")
        engine.control()
        assert engine.mode == Mode.SHADOW
        if external_or_target == "startup":
            blocked = replay_message(FIXTURES[0], 22, NOW)
            assert (
                engine.ingest(blocked)
                == "LIVE startup requested; waiting for runtime safety checks"
            )
        else:
            enqueue_command(path, "live", "controls")
            engine.control()
            assert engine.mode == Mode.SHADOW
            enqueue_command(path, "live", "controls")
        engine.native_order_access = True
        engine.control()
        assert engine.mode == Mode.LIVE
        if lots > 1:
            enqueue_command(path, f"lots:LIVE:{lots}", "controls")
            engine.control()
            assert engine.ledger.setting("lots_override_LIVE") == str(lots)
        stale = replay_message(
            FIXTURES[0], 20, NOW - timedelta(seconds=9), observed=NOW
        )
        assert engine.ingest(stale) == "edited or stale entry"
        entry = replay_message(FIXTURES[0], 1, NOW)
        overdue = replace(
            entry, message_id=21, text=entry.text.replace("10:00:00", "09:56:59", 1)
        )
        assert engine.ingest(overdue) == "provider and Telegram timestamps disagree"
        delayed = replace(entry, text=entry.text.replace("10:00:00", "09:57:00", 1))
        assert engine.ingest(delayed) == "entry prepared"
        await engine.dispatch_once()
        assert remote.mutations == ["super/orders"]
        if external_or_target == "unfilled_close":
            assert (
                engine.ingest(replay_message(FIXTURES[-1], 2, NOW))
                == "full exit requested"
            )
            await engine.reconcile_once()
            assert "entry remainder still working" in engine.ledger.setting(
                "native_protection"
            )
            assert not engine.live_ready()
            assert remote.mutations == ["super/orders"]
            return
        if external_or_target == "partial_expiry":
            remote.partial_fill = CONTRACT.lot
            await engine.reconcile_once()
            assert engine.live_ready()
            assert engine.protection is not None
            assert engine.protection.protection(remote.correlation) == (
                "protected",
                CONTRACT.lot,
            )

            SessionClock.current = NOW + timedelta(seconds=config.max_age + 1)
            await engine.reconcile_once()
            assert "entry remainder still working" in engine.ledger.setting(
                "native_protection"
            )
            assert not engine.live_ready()
            assert engine.ledger.trade(TRADE)["remaining"] == CONTRACT.lot
            assert remote.mutations == ["super/orders"]

            SessionClock.current = NOW + timedelta(days=1)
            await engine.reconcile_once()
            assert "Prior-session native exposure" in engine.ledger.setting(
                "native_protection"
            )
            assert not engine.live_ready()
            assert remote.mutations == ["super/orders"]

            remote.entry_expired = True
            remote.native_target_filled = True
            remote.target, remote.stop = "TRADED", "CANCELLED"
            await engine.reconcile_once()
            assert engine.ledger.trade(TRADE)["remaining"] == 0
            assert engine.ledger.trade(TRADE)["sold"] == CONTRACT.lot
            assert remote.mutations == ["super/orders"]
            return
        if remote.lose_ack:
            assert engine.ledger.active()[0]["status"] == "UNCERTAIN"
            engine.ledger.db.close()
            engine = Engine(
                config,
                Ledger(path),
                fixture.instruments,
                Quotes(3, 8),
                broker,
                "controls",
                native=SuperOrderAdapter(broker, approved_account="9901"),
            )
            engine.recover()
            assert engine.mode == Mode.SHADOW
            book(engine, "95.95", "96.10", quantity)
        remote.filled = True
        await engine.reconcile_once()
        assert engine.ledger.trade(TRADE)["remaining"] == quantity
        if external_or_target in {"target", "restart", "startup", "multi_target"}:
            if external_or_target == "startup":
                enqueue_command(path, "shadow", "controls")
                engine.control()
                assert engine.mode == Mode.SHADOW
                engine.recover()
                engine.control()
                assert engine.mode == Mode.SHADOW and not engine.startup_live_pending
            remote.native_target_filled = True
            remote.target, remote.stop = "TRADED", "CANCELLED"
            await engine.reconcile_once()
            await engine.reconcile_once()
            assert engine.ledger.trade(TRADE)["remaining"] == 0
            assert engine.ledger.trade(TRADE)["exit_trigger"] == "option T1"
            assert engine.ledger.trade(TRADE)["sold"] == quantity
            assert remote.mutations == ["super/orders"]
            return
        assert (
            engine.ingest(replay_message(FIXTURES[-1], 2, NOW)) == "full exit requested"
        )
        if external_or_target == "early":
            enqueue_command(path, "shadow", "controls")
            engine.control()
            assert engine.mode == Mode.SHADOW
        remote.external = external_or_target == "external"
        remote.external_parked = external_or_target == "parked"
        await engine.dispatch_once()
        assert remote.mutations == ["super/orders"]
        for _ in range(3):
            await engine.reconcile_once()
            await engine.dispatch_once()
        if remote.external or remote.external_parked:
            assert remote.mutations == ["super/orders"] and not engine.live_ready()
        else:
            assert remote.mutations == ["super/orders"]
            assert engine.ledger.trade(TRADE)["remaining"] == quantity
            assert "protective legs remain" in engine.ledger.setting(
                "native_protection"
            )
            remote.native_target_filled = True
            remote.target, remote.stop = "TRADED", "CANCELLED"
            await engine.reconcile_once()
            assert engine.ledger.trade(TRADE)["remaining"] == 0
            assert engine.ledger.trade(TRADE)["exit_trigger"] == "option T1"
            assert remote.mutations == ["super/orders"]

    try:
        asyncio.run(run())
    finally:
        asyncio.run(broker.http.aclose())
        engine.ledger.db.close()


def test_read_only_and_mismatched_account_cannot_mutate() -> None:
    def fail(_: httpx.Request) -> httpx.Response:
        raise AssertionError("gated transport reached the network boundary")

    async def run() -> None:
        for read_only, approved in ((True, "9901"), (False, "9902")):
            broker = Dhan(
                "9901",
                "mock-token",
                1000,
                httpx.MockTransport(fail),
                read_only=read_only,
            )
            try:
                adapter = SuperOrderAdapter(broker, approved_account=approved)
                with pytest.raises(BrokerError, match="disabled"):
                    await adapter.submit({}, lambda: True)
            finally:
                await broker.http.aclose()

    asyncio.run(run())


@pytest.mark.parametrize(
    ("allowed", "detected", "secondary", "passes"),
    [
        (True, "2001:db8::1", None, True),
        (True, "2001:db8::1", "NA", True),
        (True, "2001:db8::2", "2001:db8::2", True),
        (True, "2001:db8::2", "NA", False),
        (True, "2001:db8::1", "invalid-ip", False),
        (False, "2001:db8::1", "NA", False),
        (None, "2001:db8::1", "NA", False),
    ],
)
def test_order_access_requires_broker_verdict_and_ip_match(
    allowed: bool | None, detected: str, secondary: str | None, passes: bool
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET" and request.url.path == "/v2/ip/getIP"
        return httpx.Response(
            200,
            json={
                "detectedIP": detected,
                "primaryIP": "2001:0db8::1",
                "secondaryIP": secondary,
                "ordersAllowed": allowed,
            },
        )

    async def run() -> None:
        broker = Dhan(
            "9901",
            "test",
            1000,
            httpx.MockTransport(respond),
            read_only=True,
            account_read=True,
        )
        try:
            if passes:
                await broker.verify_order_access()
            else:
                with pytest.raises(BrokerError):
                    await broker.verify_order_access()
        finally:
            await broker.http.aclose()

    asyncio.run(run())


def test_native_dhan_credentials_never_fall_back_to_shadow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    private = tmp_path / "private"
    private.mkdir()
    monkeypatch.setattr("ares.config.ROOT", tmp_path)
    monkeypatch.setattr("ares.config.PRIVATE", private)
    monkeypatch.setenv("ARES_DHAN_CLIENT_ID", "9901")
    monkeypatch.setenv("ARES_DHAN_ACCESS_TOKEN", "shadow-token")
    assert load_secrets().dhan_id == "9901"
    assert load_secrets(native=True).dhan_id == ""
    assert load_secrets(native=True).dhan_token == ""

    (private / ".env.native").write_text(
        "ARES_DHAN_CLIENT_ID=9902\nARES_DHAN_ACCESS_TOKEN=native-token\n",
        encoding="utf-8",
    )
    assert load_secrets(native=True).dhan_id == "9902"
    assert load_secrets(native=True).dhan_token == "native-token"
    assert load_secrets().dhan_token == "shadow-token"
