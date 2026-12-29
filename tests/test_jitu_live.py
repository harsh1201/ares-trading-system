"""Offline provider isolation, management and TALOS lifecycle tests."""

import asyncio
from dataclasses import replace
from datetime import datetime, time, timedelta
from decimal import Decimal as D
from time import perf_counter_ns

import httpx
import pytest
from test_independent_shadow import (
    CONTRACT,
    FIXTURES,
    NOW,
    SOURCE,
    make_engine,
    replay_message,
)
from test_talos import DhanBook

from ares.broker import Dhan
from ares.execution import Engine
from ares.instruments import Instruments
from ares.ledger import Ledger
from ares.market_data import Quotes
from ares.models import Message, Mode, Quote
from ares.providers import JITU
from ares.super_orders import SuperOrderAdapter

PLAN = "25100 call me 14:04 ki candle close hone ke baad green candle banne par call side entry with 8 points sl"
FREE = "152🔥, make it risk free"


class Portfolio(DhanBook):
    def __call__(self, request):
        if request.method == "GET" and request.url.path.endswith("/positions"):
            net = {}
            for o in self.orders.values():
                k = o["securityId"]
                net[k] = net.get(k, 0) + o["filledQty"] * (
                    1 if o["transactionType"] == "BUY" else -1
                )
            return httpx.Response(
                200,
                json=[
                    dict(
                        securityId=k,
                        dhanClientId="9901",
                        exchangeSegment="NSE_FNO",
                        productType="INTRADAY",
                        netQty=v,
                    )
                    for k, v in net.items()
                ],
            )
        return super().__call__(request)


@pytest.mark.parametrize(
    "case",
    [
        "exit",
        "retry_buy",
        "lost_stop_ack",
        "paused_span",
        "capital",
        "sl_fill",
        "buy_ack",
        "target",
        "stop_failed",
        "improvement",
        "cancel",
        "pause",
        "crossed",
        "shadow",
        "retry",
        "restart",
        "conflict",
        "trail",
    ],
)
def test_jitu_native(tmp_path, monkeypatch, case):
    async def run():
        now = NOW.replace(hour=14, minute=3, second=22)

        monkeypatch.setattr("ares.trading_calendar.BUNDLED_VERIFIED_AT", NOW)

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now.astimezone(tz)

        monkeypatch.setattr("ares.execution.datetime", Clock)
        base = make_engine(tmp_path / "fixture.db", lots=2)
        base.ledger.db.close()
        cfg = replace(
            base.settings,
            live=replace(
                base.settings.shadow,
                entry_buffer_inr=None,
                confirmed=True,
                exclusive_intraday=True,
                session_day=NOW.date(),
                session_start=time(9, 15),
                session_end=time(15),
            ),
            native_live_account="9901",
            normal_live_validation_day=NOW.date(),
            native_startup_live=True,
            trusted_senders={SOURCE: frozenset({SOURCE})},
            talos_broker_verified=True,
        )
        remote = Portfolio()

        def transport(request):
            response = remote(request)
            if request.method == "POST" and len(remote.orders) == 3:
                if case == "buy_ack":
                    raise httpx.ReadTimeout("lost Jitu ack", request=request)
                if case == "improvement":
                    remote.fills["3"][0]["tradedPrice"] = 143.75
            return response

        broker = Dhan("9901", "mock-only", 1000, httpx.MockTransport(transport))
        if case != "shadow":
            monkeypatch.setattr("ares.models.JITU_LIVE_AUTHORIZED", True)
        db = Ledger(tmp_path / "ledger.db")
        other = replace(CONTRACT, security_id="63787", strike=D(25100), option="CE")

        def create():
            e = Engine(
                cfg,
                db,
                Instruments([CONTRACT, other]),
                Quotes(3, 8),
                broker,
                "mock",
                native=SuperOrderAdapter(
                    broker, approved_account="9901", intraday_only=True
                ),
                normal_native=True,
            )
            e.recover()
            e.mode = Mode.LIVE
            e.startup_live_pending = False
            e.telegram_ready = e.native_order_access = True
            e.market_state(True)
            db.status("jitu_health", "connected")
            assert e.jitu.enabled() == (case != "shadow")
            return e

        e = create()

        def quote(value):
            px = D(value)
            return Quote(px, px + D(".15"), 650, 650, perf_counter_ns(), px)

        def feed(value):
            q = quote(value)
            e.observe_market_quote(other.security_id, q)
            e.research.tick(
                "NSE_FNO", other.security_id, q, now, False, int(now.timestamp())
            )

        def msg(mid, text, parent=None):
            return e.ingest(
                Message(
                    JITU,
                    mid,
                    "new",
                    "new",
                    text,
                    now,
                    now,
                    perf_counter_ns(),
                    sender=JITU,
                    reply_to=parent,
                )
            )

        async def pump(n=5, price="144"):
            for _ in range(n):
                e.observe_market_quote(CONTRACT.security_id, quote("96"))
                feed(price)
                await e.reconcile_once()

        key = f"{JITU}/3448"
        try:
            await pump(1)
            assert e.ingest(replay_message(FIXTURES[0], 1, now)) == "entry prepared"
            await pump()
            assert remote.net == 130
            span_stop = remote.orders["2"].copy()
            if case == "conflict":
                assert "awaiting book" in msg(
                    3448,
                    "BUY NIFTY PE 25000 EXPIRY 2026-12-15 ENTRY: 97 TARGET: 110 SL: 88",
                )
                e.research.tick(
                    "NSE_FNO", CONTRACT.security_id, quote("96"), now, False
                )
                assert (
                    db.one("SELECT reason FROM simulations")["reason"]
                    == "provider ownership conflict"
                )
                return
            if case == "capital":
                from ares.providers import configure

                configure(db, "provider:jitu:on:capital:200000")
            if case == "paused_span":
                db.status("span_enabled", "off")
            plan = (
                PLAN
                if case != "target"
                else "BUY NIFTY CE 25100 EXPIRY 2026-12-15 ENTRY: 140 TARGET: 150 SL: 136 REJECTION"
            )
            assert "awaiting confirmation" in msg(3448, plan)
            for sec, price in [(0, "140.05"), (20, "141"), (40, "142"), (59, "143.90")]:
                now = now.replace(minute=6, second=sec)
                feed(price)
            now = now.replace(minute=7, second=0)
            await e.reconcile_once()
            feed("144")
            if case == "shadow":
                assert db.one("select buy from simulations")["buy"] == "144.15"
                assert len(remote.orders) == 2
                return
            assert (
                db.one("select state,reason from simulations")["state"] == "ROUTED"
            ), dict(db.one("select * from simulations"))
            if case in ("cancel", "pause"):
                if case == "cancel":
                    msg(3450, "Inactive this", 3448)
                else:
                    db.status("jitu_enabled", "off")
                await pump()
                assert len(remote.orders) == 2
                return
            if case == "retry_buy":
                remote.scenario = "retry503-buy"
                await pump(1)
                assert remote.orders["3"]["orderStatus"] == "PENDING"
                msg(3450, "Inactive this", 3448)
                await pump()
                assert (
                    remote.orders["3"]["orderStatus"] == "PENDING"
                    and len(remote.orders) == 3
                )
                now += timedelta(seconds=11)
                await pump()
                assert (
                    remote.orders["3"]["orderStatus"] == "CANCELLED"
                    and remote.net == 130
                )
                return
            if case == "lost_stop_ack":
                remote.scenario = "lost-put"
            if case == "stop_failed":
                remote.scenario = "hard-stop-failure"
                await pump(12)
                assert remote.net == 130 and db.trade(key)["state"] == "CLOSED"
                assert remote.orders["2"] == span_stop
                return
            await pump()
            assert remote.net == 195, [dict(x) for x in db.all("select * from orders")]
            if case == "improvement":
                assert remote.orders["4"]["triggerPrice"] == 135.75
                return
            if case == "target":
                await pump(price="151")
                assert remote.net == 130 and db.trade(key)["state"] == "CLOSED"
                return
            assert remote.orders["4"]["triggerPrice"] == 136.15
            if case == "sl_fill":
                remote.fill("4", 65, 135.5)
                await pump(price="135")
                msg(3450, "Sl in this", 3448)
                await pump()
                assert (
                    remote.net == 130
                    and len(remote.orders) == 4
                    and db.trade(key)["state"] == "CLOSED"
                )
                return
            assert remote.orders["4"]["quantity"] == 65
            if case == "restart":
                e = create()
                await pump()
                assert len(remote.orders) == 4
            feed("142" if case == "crossed" else "152")
            assert "stop requested" in msg(3450, FREE, 3448)
            if case != "crossed":
                await pump(price="152")
                assert remote.orders["4"]["triggerPrice"] == 144.15
                if case == "trail":
                    for sec in (20, 40, 59):
                        now = now.replace(second=sec)
                        feed("165")
                    now = now.replace(minute=8, second=0)
                    await pump(price="164")
                    assert remote.orders["4"]["triggerPrice"] == 149.0
                if case == "retry":
                    remote.scenario = "retry503"
                msg(3451, "EXIT", 3450)
            await pump(6, "142")
            if case == "retry":
                assert remote.net == 195 and len(remote.orders) == 4
                now += timedelta(seconds=11)
                await pump(6, "142")
            assert db.trade(key)["state"] == "CLOSED"
            assert remote.net == 130 and remote.orders["2"] == span_stop
            assert remote.orders["5"]["quantity"] == 65
        finally:
            db.db.close()
            await broker.http.aclose()

    asyncio.run(run())
