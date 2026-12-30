"""Verify the live TALOS entry point with a deterministic Dhan order book."""

import asyncio
import json
import sqlite3
from dataclasses import replace
from datetime import datetime, timedelta
from datetime import time as clock_time
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns
from typing import Any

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

from ares.broker import BrokerError, Dhan
from ares.config import Policy, Settings
from ares.execution import Engine
from ares.instruments import Instruments
from ares.ledger import Ledger
from ares.main import reconcile
from ares.market_data import Quotes
from ares.models import Kind, Mode, Quote
from ares.parsers import provisional
from ares.replay import fixture
from ares.super_orders import SuperOrderAdapter
from ares.talos import (
    ExitScope,
    entry_ceiling,
    exit_seed,
    order_lots,
    round_tick,
    stop_limit,
)

D = Decimal
RUNNER_LOCK_CASES = {
    "runner-lock-restart",
    "runner-step",
    "runner-step-rejected",
    "runner-lock-crossed",
    "runner-lock-crossed-before-send",
}


class DhanBook:
    def __init__(self, *, scenario: str = ""):
        self.orders: dict[str, dict[str, Any]] = {}
        self.fills: dict[str, list[dict[str, Any]]] = {}
        self.transcript: list[tuple[str, str, dict[str, Any]]] = []
        self.scenario = scenario
        self.external_reduction = 0
        self.reject_read = False
        self.reject_profit_lock = True

    @property
    def net(self) -> int:
        return (
            sum(
                (1 if row["transactionType"] == "BUY" else -1) * row["filledQty"]
                for row in self.orders.values()
            )
            - self.external_reduction
        )

    def fill(self, oid: str, units: int, price: float) -> None:
        row = self.orders[oid]
        fills = self.fills.setdefault(oid, [])
        fills.append(
            {
                **row,
                "exchangeTradeId": f"{oid}-{len(fills)}",
                "tradedQuantity": units,
                "tradedPrice": price,
                "exchangeTime": "2026-12-14 10:00:01",
            }
        )
        row["filledQty"] += units
        row["orderStatus"] = (
            "TRADED" if row["filledQty"] == row["quantity"] else "PART_TRADED"
        )
        assert self.net >= 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/v2/")
        method = request.method
        body = json.loads(request.content) if request.content else {}
        self.transcript.append((method, path, body))
        if method == "GET":
            if path == "fundlimit":
                result: Any = {"dhanClientId": "9901", "availabelBalance": 100000}
            elif path == "positions":
                result = [
                    {
                        "securityId": CONTRACT.security_id,
                        "dhanClientId": "9901",
                        "exchangeSegment": "NSE_FNO",
                        "productType": "INTRADAY",
                        "netQty": self.net,
                    },
                    {
                        "securityId": CONTRACT.security_id,
                        "exchangeSegment": "NSE_FNO",
                        "productType": "MARGIN",
                        "netQty": 10000,
                    },
                ]
            elif path == "super/orders":
                result = []
            elif path == "orders":
                result = list(self.orders.values())
            elif path.startswith("orders/external/"):
                result = next(
                    row
                    for row in self.orders.values()
                    if row["correlationId"] == path.split("/")[-1]
                )
            elif path.startswith("orders/"):
                if self.reject_read:
                    self.reject_read = False
                    return httpx.Response(503)
                result = [self.orders[path.split("/")[-1]]]
            elif path.startswith("trades/"):
                result = self.fills.get(path.split("/")[-1], [])
            else:
                raise AssertionError(path)
            return httpx.Response(200, json=result)
        if method == "POST":
            assert path == "orders" and body["validity"] == "DAY"
            oid = str(len(self.orders) + 1)
            assert body["orderType"] in {"LIMIT", "STOP_LOSS"}
            self.orders[oid] = {
                **body,
                "orderId": oid,
                "orderStatus": "PENDING",
                "filledQty": 0,
            }
            if body["orderType"] == "LIMIT":
                if body["transactionType"] == "BUY":
                    if self.scenario in {"partial-entry", "partial-entry-working"}:
                        self.fill(oid, 65, body["price"])
                    elif self.scenario in RUNNER_LOCK_CASES:
                        self.fill(oid, 65, 95.25)
                        self.fill(oid, 130, 95.40)
                    elif self.scenario not in {
                        "entry-chase",
                        "uncertain-entry",
                        "retry503-buy",
                        "retry503-limit",
                        "retry503-fill",
                    }:
                        self.fill(oid, body["quantity"], body["price"])
                else:
                    working = sum(
                        row["quantity"] - row["filledQty"]
                        for row in self.orders.values()
                        if row["transactionType"] == "SELL"
                        and row["orderStatus"] in {"PENDING", "PART_TRADED"}
                    )
                    assert working <= self.net
                    if self.scenario == "partial-exit" and oid == "3":
                        self.fill(oid, 65, body["price"])
                    elif self.scenario not in {
                        "zero-exit",
                        "uncertain-exit",
                        "partial-exit",
                    }:
                        self.fill(oid, body["quantity"], body["price"])
            elif self.scenario == "hard-stop-failure":
                self.orders[oid]["orderStatus"] = "REJECTED"
            return httpx.Response(
                200,
                json={"orderId": oid, "orderStatus": self.orders[oid]["orderStatus"]},
            )
        oid = path.split("/")[-1]
        row = self.orders[oid]
        if method == "PUT":
            assert body["orderId"] == oid and body["legName"] == "ENTRY_LEG"
            if (
                self.scenario == "reject-preshrink"
                and body["quantity"] < row["quantity"]
            ):
                self.reject_read = True
                return httpx.Response(
                    400,
                    json={
                        "errorCode": "DH-FIXTURE",
                        "errorMessage": "amendment declined",
                    },
                )
            if self.scenario == "wick":
                self.fill(oid, row["quantity"] - row["filledQty"], row["price"])
                return httpx.Response(
                    400, json={"errorCode": "DH-FIXTURE", "errorMessage": "stop filled"}
                )
            if (
                self.scenario == "runner-step-rejected"
                and self.reject_profit_lock
                and body["triggerPrice"] == 104.65
                or self.scenario in {"lock-retry", "lock-to-floor", "lock-to-atr"}
                and self.reject_profit_lock
                and D(str(body["triggerPrice"]))
                == round_tick(
                    (D(str(self.orders["1"]["price"])) + D("119.60")) / 2, D(".05")
                )
                and body["quantity"] == row["quantity"]
            ):
                return httpx.Response(
                    400,
                    json={
                        "errorCode": "DH-FIXTURE",
                        "errorMessage": "temporary rejection",
                    },
                )
            if self.scenario == "atr-retry-budget" and body["triggerPrice"] == 103:
                return httpx.Response(
                    400,
                    json={"errorCode": "DH-FIXTURE", "errorMessage": "invalid trigger"},
                )
            if self.scenario == "atr-rejected" and body["triggerPrice"] > 145:
                return httpx.Response(
                    400,
                    json={"errorCode": "DH-FIXTURE", "errorMessage": "invalid trigger"},
                )
            row.update(body)
            if self.scenario == "lost-put":
                raise httpx.ReadTimeout("fixture lost acknowledgement", request=request)
        elif method == "DELETE":
            if self.scenario.startswith("retry503") and (
                self.scenario == "retry503-limit"
                or sum(m == "DELETE" for m, _, _ in self.transcript) == 1
            ):
                return httpx.Response(503, json={"errorMessage": "fixture unavailable"})
            if (
                self.scenario == "phase1-late-stop-fill"
                and row["orderType"] == "STOP_LOSS"
            ):
                self.fill(oid, row["quantity"], row["price"])
                return httpx.Response(202, json={"orderId": oid})
            if (
                self.scenario
                not in {"uncertain-exit", "uncertain-entry", "partial-entry-working"}
                or row["orderType"] == "STOP_LOSS"
            ):
                row["orderStatus"] = "CANCELLED"
        else:
            raise AssertionError(method)
        return httpx.Response(
            202, json={"orderId": oid, "orderStatus": row["orderStatus"]}
        )

    @property
    def mutations(self) -> list[tuple[str, str, dict[str, Any]]]:
        return [item for item in self.transcript if item[0] != "GET"]


def test_prices_sizing_and_rounding() -> None:
    cfg = make_config()
    args = D("100"), D("90")
    assert entry_ceiling(*args, D("110"), D(".05"), cfg) == D("101.50")
    assert entry_ceiling(*args, D("101"), D(".05"), cfg) == D("100.95")
    assert entry_ceiling(*args, D("0"), D(".05"), cfg) == D("101.50")
    assert stop_limit(D("96.40"), D(".05"), D(2)) == D("94.40")
    assert round_tick(D("96.425"), D(".05")) == D("96.45")
    assert exit_seed(D(50), D(".05")) == D("49.50")
    assert order_lots(D("6597"), D("101.50"), D(90), 65, 1, cfg)[0] == 0
    assert order_lots(D("6597.50"), D("101.50"), D(90), 65, 1, cfg)[0] == 1
    dynamic = replace(cfg, dynamic_sizing_enabled=True)
    assert order_lots(D(100000), D("101.50"), D(90), 65, 1, dynamic) == (5, "")
    assert order_lots(D(100000), D("101.50"), D(90), 65, 1, dynamic, D(20)) == (3, "")
    assert order_lots(
        D(100000), D("101.50"), D(90), 65, 1, replace(dynamic, max_lots_cap=3)
    ) == (3, "")


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"availabelBalance": "123.45", "availableBalance": 900}, D("123.45")),
        ({"availableBalance": "12"}, D(12)),
        ({"availabelBalance": 0, "availableBalance": 100}, None),
        ({"availabelBalance": -1}, None),
        ({"availabelBalance": True}, None),
        ({"availabelBalance": "Infinity"}, None),
        ({"availabelBalance": "NaN"}, None),
        ({"availabelBalance": "malformed"}, None),
        ({"availabelBalance": 99, "dhanClientId": "different"}, None),
        ([], None),
    ],
)
def test_raw_fundlimit(payload: Any, expected: Decimal | None) -> None:
    def read(request: httpx.Request) -> httpx.Response:
        assert (request.method, request.url.path) == ("GET", "/v2/fundlimit")
        return httpx.Response(200, json=payload)

    async def check() -> None:
        broker = Dhan(
            "9901",
            "mock-only",
            1000,
            httpx.MockTransport(read),
            read_only=True,
            account_read=True,
        )
        try:
            assert await broker.available_balance() == expected
        finally:
            await broker.http.aclose()

    asyncio.run(check())


@pytest.mark.parametrize("units", [True, 0.9, "-0.4", "NaN"])
def test_position_scope_rejects_non_integral_units(units: Any) -> None:
    def read(request: httpx.Request) -> httpx.Response:
        payload = (
            []
            if request.url.path.endswith("/orders")
            else [
                {
                    "securityId": "100",
                    "productType": "INTRADAY",
                    "exchangeSegment": "NSE_FNO",
                    "netQty": units,
                }
            ]
        )
        return httpx.Response(200, json=payload)

    async def check() -> None:
        broker = Dhan("9901", "mock-only", 1000, httpx.MockTransport(read))
        try:
            with pytest.raises(BrokerError, match="snapshot invalid"):
                await broker.account(intraday_only=True)
            with pytest.raises(BrokerError, match="positions invalid"):
                await broker.scoped_positions()
        finally:
            await broker.http.aclose()

    asyncio.run(check())


def make_config() -> Settings:
    return Settings(sources={}, shadow=Policy(1, CONTRACT.expiry, 0, "INTRADAY", D(0)))


@pytest.mark.parametrize(
    "action",
    [
        "Initial option-premium SL hit. Trade Closed (Score: 0).",
        "Index Stop Loss Hit before T1. 100% Closed (Score: 0).",
        "Option Stop Loss Hit. Remaining 50% Closed (Score: 50 retained).",
        "Option Stop Loss Hit. Final 20% Runner Closed (Score: 80 retained).",
        "Completed 5-minute close crossed Option ATR Stop. Remaining 50% Closed (Score: 50 retained).",
        "Option Stop Loss Hit on 5-Minute Close. Final 20% Runner Closed (Score: 80 retained).",
        "Option SL Floor Hit. Final 20% Runner Closed (Score: 80 retained).",
        "Option SL Floor Hit on 5-Minute Close. Final 20% Runner Closed (Score: 80 retained).",
        "Trailing Stop Loss Hit at Entry. Remaining 50% Closed (Score: 50 retained).",
        "Trailing Stop Loss Hit at Entry. Final 20% Runner Closed (Score: 80 retained).",
        "Option-premium break-even stop hit. Remaining 50% Closed (Score: 50 retained).",
        "Option-premium break-even stop hit. Final 20% Runner Closed (Score: 80 retained).",
        "Stop Loss Hit. Trade Closed.",
        "Trade Closed.",
        "Exit full position.",
    ],
)
def test_terminal_parser(action: str) -> None:
    assert (
        provisional(f"#LAB-472 TRADE UPDATE\nAction: {action}\nStatus: CLOSED").kind
        == Kind.EXIT
    )


@pytest.mark.parametrize(
    "status",
    [
        "SL_HIT",
        "STOPPED_OUT",
        "STOPPED_OUT_PRE_T1",
        "ATR_SL_HIT",
        "OPTION_SL_FLOOR_HIT",
    ],
)
def test_terminal_status_aliases(status: str) -> None:
    assert provisional(f"#LAB-472 TRADE UPDATE\nStatus: {status}").kind == Kind.EXIT


def test_t2_touch_is_informational() -> None:
    text = "#LAB-472 TRADE UPDATE\nStatus: T2_TOUCHED\nSpot T2: 25040\nTime reference: 10:15 IST"
    event = provisional(text)
    assert (event.kind, event.status) == (Kind.INFO, "T2_TOUCHED")


@pytest.mark.parametrize("status", ["T1_HIT", "T2_REACHED"])
@pytest.mark.parametrize(
    "action",
    [
        "Option ATR Protection Activated.",
        "Option ATR Stop Loss Tightened.",
        "ATR trailing stop tightened.",
    ],
)
def test_atr_parser(action: str, status: str) -> None:
    event = provisional(
        f"#LAB-472 TRADE UPDATE\nAction: {action}\nStatus: {status}\nActive Option SL: ₹ 101.50"
    )
    assert event.kind == Kind.STOP and event.active_option_stop == D("101.50")


@pytest.mark.parametrize("status", ["T2_HIT", "T2_REACHED"])
@pytest.mark.parametrize("suffix", ["Moved to T1; ATR above", "ATR Trailing retained"])
def test_t2_parser(status: str, suffix: str) -> None:
    event = provisional(
        f"#LAB-472 TRADE UPDATE\nAction: Target 2 Reached!\nStatus: {status}\nOption SL: ₹ 120 ({suffix})"
    )
    assert (
        event.kind == Kind.INFO
        and event.status == "T2_HIT"
        and event.option_stop == 120
    )


@pytest.mark.parametrize(
    "broker_case",
    [
        "",
        "lost-put",
        "partial-entry",
        "hard-stop-failure",
        "entry-chase",
        "zero-exit",
        "uncertain-exit",
        "hold-one",
        "uncertain-entry",
        "partial-entry-working",
        "partial-exit",
        "wick",
        "external-stop",
        "atr-rejected",
        "atr-retry-budget",
        "partial-stop",
        "external-trim",
        "external-flat",
        "reject-preshrink",
        "after-close",
        "open-stop",
        "lock-retry",
        "lock-to-floor",
        "lock-to-atr",
        "closed-retry",
        "telegram-time-only",
        "flat-reconciliation",
        "filled-stop-reported-as-limit",
        "phase1-crash-after-cancel",
        "phase1-same-contract",
        "phase1-buy-ack-timeout",
        "urgent-stop-scope",
        "recovery-prepared-buy",
        "phase1-late-stop-fill",
        "phase2-adaptive-stop",
        "phase2-stop-fill-during-verification",
        "retry503-buy",
        "retry503-limit",
        "retry503-fill",
        "retry503-stop",
        "retry503-late-stop",
        "retry503-unreadable",
        "providerpause-prepared",
        "capital-budget",
        "providerpause-send",
        "scheduled-three-lots",
        *sorted(RUNNER_LOCK_CASES),
    ],
)
def test_native_talos_lifecycle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, broker_case: str
) -> None:
    async def run() -> None:
        lot_count = (
            2
            if broker_case.startswith(("retry503", "providerpause"))
            else (
                1
                if broker_case
                in {"hold-one", "telegram-time-only", "filled-stop-reported-as-limit"}
                else 3
            )
        )
        scheduled = broker_case == "scheduled-three-lots"
        base = make_engine(tmp_path / "shadow.sqlite3", lots=lot_count)
        base.ledger.db.close()
        settings = replace(
            base.settings,
            live=replace(
                base.settings.shadow,
                entry_buffer_inr=None,
                confirmed=True,
                exclusive_intraday=True,
                session_day=NOW.date(),
                session_start=clock_time(9, 15),
                session_end=clock_time(15),
            ),
            native_live_account="9901",
            normal_live_validation_day=NOW.date(),
            native_startup_live=True,
            native_auto_resume_day=NOW.date() if scheduled else None,
            fixed_lots=lot_count if scheduled else 1,
            trusted_senders={SOURCE: frozenset({SOURCE})},
            talos_broker_verified=True,
            native_provider_max_age=180
            if broker_case == "telegram-time-only"
            else None,
            one_lot_hold_t1=broker_case == "hold-one",
        )
        now = NOW

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now.astimezone(tz)

        events: list[tuple[str, dict[str, Any]]] = []

        def log(event: str, *_args, **fields: Any) -> None:
            events.append((event, fields))

        monkeypatch.setattr("ares.talos.lifecycle", log)
        monkeypatch.setattr("ares.execution.datetime", Clock)
        remote = DhanBook(scenario=broker_case)
        waiting, release = asyncio.Event(), asyncio.Event()
        delay_positions = False
        delay_stop_detail = False
        fail_positions = False
        scope_started = asyncio.Event()
        lose_stop_ack = broker_case == "urgent-stop-scope"
        lose_buy_ack = broker_case == "phase1-buy-ack-timeout"

        async def transport(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/positions"):
                if delay_positions:
                    waiting.set()
                    await release.wait()
                if fail_positions:
                    raise httpx.ReadTimeout("fixture timeout", request=request)
            nonlocal lose_buy_ack, lose_stop_ack
            if delay_positions and request.url.path.endswith("/super/orders"):
                scope_started.set()
            response = remote(request)
            if (
                delay_stop_detail
                and request.method == "GET"
                and request.url.path.endswith("/orders/2")
                and not waiting.is_set()
            ):
                waiting.set()
                await asyncio.wait_for(release.wait(), 2)
            if lose_stop_ack and request.method == "POST" and "2" in remote.orders:
                lose_stop_ack = False
                raise httpx.ReadTimeout("lost stop acknowledgement", request=request)
            if lose_buy_ack and request.method == "POST":
                lose_buy_ack = False
                raise httpx.ReadTimeout("lost BUY acknowledgement", request=request)
            return response

        adapter = Dhan(
            "9901",
            "mock-only",
            1000,
            httpx.MockTransport(transport),
            account_read_rps=4 if broker_case == "urgent-stop-scope" else None,
            native_pacing=broker_case == "urgent-stop-scope",
        )
        ledger = Ledger(tmp_path / "talos.sqlite3")
        engine = Engine(
            settings,
            ledger,
            Instruments([replace(CONTRACT, strike=D("25850"), option="CE")])
            if broker_case == "telegram-time-only"
            else base.instruments,
            Quotes(3, 8),
            adapter,
            "secret",
            native=SuperOrderAdapter(
                adapter, approved_account="9901", intraday_only=True
            ),
            normal_native=True,
        )
        engine.recover()
        if not scheduled:
            engine.mode = Mode.LIVE
            engine.startup_live_pending = False
        engine.telegram_ready = engine.native_order_access = True
        engine.market_state(True)

        def quote(bid: str = "96.00") -> None:
            price = D(bid)
            engine.observe_market_quote(
                CONTRACT.security_id,
                Quote(price, price + D(".10"), 650, 650, perf_counter_ns(), price),
            )

        async def pump(n: int, seconds: float = 0, bid: str = "96.00") -> None:
            nonlocal now
            for _ in range(n):
                now += timedelta(seconds=seconds)
                quote(bid)
                await engine.reconcile_once()

        try:
            if broker_case == "flat-reconciliation":
                await engine.reconcile_once()
                assert engine.live_ready()
                delay_positions = True
                fail_positions = True
                task = asyncio.create_task(engine.reconcile_once())
                try:
                    await asyncio.wait_for(waiting.wait(), 2)
                    assert engine.live_ready()
                finally:
                    release.set()
                    await task
                assert engine.live_entry_block() == "broker account unavailable"
                fail_positions = delay_positions = False
                await pump(1)
                assert engine.account_fresh() and not engine.live_ready()
                assert "two consecutive" in engine.ingest(
                    replay_message(FIXTURES[0], 1, now)
                )
                fail_positions = True
                await pump(1)
                fail_positions = False
                await pump(1)
                assert not engine.live_ready()
                # A stale first success cannot be paired with a fresh second one.
                engine._first_healthy_ns -= 60_000_000_000
                await pump(1)
                assert not engine.live_ready()
                await pump(1)
                assert engine.live_ready() and not remote.mutations
                assert not ledger.setting("buy_recovery")
                # An independent request can fail while the account is still fresh.
                fail_positions = True
                with pytest.raises(BrokerError):
                    await adapter.account_positions(intraday_only=True)
                assert engine.account_fresh() and not engine.live_ready()
                fail_positions = False
                await pump(1)
                assert not engine.live_ready()
                await pump(1)
                assert engine.live_ready()
                return
            if broker_case == "telegram-time-only":
                text = fixture("4067.txt").strip()
                quote("185.30")
                await engine.reconcile_once()
                assert engine.live_ready()
                assert (
                    engine.ingest(
                        replace(
                            replay_message(text, 1, now - timedelta(seconds=9)),
                            observed_at=now,
                        )
                    )
                    == "edited or stale entry"
                )
                assert (
                    engine.ingest(
                        replace(replay_message(text, 2, now), historical=True)
                    )
                    == "historical; audit only"
                )
                assert (
                    engine.ingest(replace(replay_message(text, 3, now), sender=123))
                    == "unverified LIVE signal sender"
                )
                assert (
                    engine.ingest(
                        replay_message(
                            text + "\nTime: 14-Dec-2026 09:00:00 IST",
                            4,
                            now,
                            rebase=False,
                        )
                    )
                    == "provider and Telegram timestamps disagree"
                )
                assert not remote.mutations
                assert (
                    engine.ingest(
                        replay_message(
                            text,
                            7,
                            now + timedelta(seconds=5, milliseconds=1),
                            observed=now,
                        )
                    )
                    == "edited or stale entry"
                )
                assert (
                    engine.ingest(
                        replace(
                            replay_message(
                                text, 8, now - timedelta(seconds=8), observed=now
                            ),
                            sender=123,
                        )
                    )
                    == "unverified LIVE signal sender"
                )
                signal = replay_message(
                    text, 5, now + timedelta(seconds=5), observed=now
                )
                assert engine.ingest(signal) == "entry prepared"
                assert engine.ingest(signal) == "duplicate revision"
                assert (
                    engine.ingest(replay_message(text, 6, now))
                    == "duplicate signal lifecycle"
                )
                await pump(6, bid="185.30")
                assert remote.net == remote.orders["2"]["quantity"] == 65
                assert remote.orders["2"]["triggerPrice"] == 173.70
                assert remote.orders["2"]["price"] == 171.70
                timing = ledger.one("SELECT exchange_at FROM fill_exchange_times")
                assert (
                    timing is not None
                    and timing["exchange_at"] == "2026-12-14T04:30:01+00:00"
                )
                dispatch = next(
                    fields
                    for event, fields in events
                    if event == "order_dispatch" and fields["side"] == "BUY"
                )
                assert dispatch["pricing_ltp"] == dispatch["bid"] == D("185.30")
                assert dispatch["ask"] == D("185.40") and dispatch["quote_age_ms"] >= 0
                return
            if scheduled:
                with pytest.raises(ValueError, match="matching fixed lots"):
                    replace(settings, fixed_lots=2)
                now = NOW.replace(hour=9, minute=14)
                await pump(1)
                engine.paused = True
                engine.control()
                assert engine.mode == Mode.SHADOW and engine.startup_live_pending

                now = now.replace(minute=15)
                engine.observe_market_quote(
                    CONTRACT.security_id,
                    Quote(D("96"), D("96.10"), 195, 130, perf_counter_ns(), D("96")),
                )
                assert (
                    engine.live_entry_block()
                    == "awaiting a fresh executable LIVE option book"
                )
                engine.control()
                assert engine.mode == Mode.SHADOW

                quote()
                ledger.status("lots_override_LIVE", "1")
                assert engine.live_entry_block() == (
                    "automatic LIVE startup lot override differs from authorized fixed lots"
                )
                engine.control()
                assert engine.mode == Mode.SHADOW
                ledger.status("lots_override_LIVE", "")
                engine.control()
                assert engine.mode == Mode.LIVE and not engine.startup_live_pending
                assert not engine.paused and not remote.mutations

            quote()
            await engine.reconcile_once()
            if broker_case == "capital-budget":
                from ares.providers import configure

                configure(ledger, "provider:span:on:capital:50000")
            entry_text = FIXTURES[0]
            if broker_case in RUNNER_LOCK_CASES:
                entry_text = entry_text.replace("119.60", "111.90")
            if broker_case == "filled-stop-reported-as-limit":
                entry_text = entry_text.replace("LAB-472", "3315")
            assert engine.ingest(replay_message(entry_text, 1, now)) == "entry prepared"
            if broker_case == "recovery-prepared-buy":
                fail_positions = True
                await pump(1)
                fail_positions = False
                await pump(1)
                await engine.dispatch_once()
                assert engine.account_fresh() and not remote.mutations
                await pump(1)
                assert len(remote.orders) == 1
                assert remote.orders["1"]["transactionType"] == "BUY"
                return
            if broker_case.startswith("providerpause"):
                if broker_case == "providerpause-prepared":
                    ledger.status("span_enabled", "off")
                else:
                    original_submit = adapter.submit

                    async def pause_before_send(ticket, before):
                        ledger.status("span_enabled", "off")
                        return await original_submit(ticket, before)

                    monkeypatch.setattr(adapter, "submit", pause_before_send)
                await pump(2)
                assert not remote.mutations
                ledger.status("span_enabled", "on")
                await pump(2)
                assert not remote.mutations
                return
            await pump(1)
            assert remote.orders["1"]["transactionType"] == "BUY"
            if broker_case == "urgent-stop-scope":
                # Delay positions after a durable BUY. No protective order may be
                # sent until all required reads succeed, even on a concurrent wake.
                delay_positions = fail_positions = True
                cycle = asyncio.create_task(engine.reconcile_once())
                try:
                    await asyncio.wait_for(waiting.wait(), 2)
                    await asyncio.wait_for(scope_started.wait(), 3)
                    assert len(remote.orders) == 1
                    wake = asyncio.create_task(engine.dispatch_once())
                    await asyncio.sleep(0)
                    assert not wake.done()
                finally:
                    release.set()
                    await cycle
                await wake
                assert ledger.setting("reconciliation") == "broker account unavailable"
                assert len(remote.orders) == 1
                delay_positions = fail_positions = False
                await pump(1)
                assert engine.buy_recovery_block()
                assert not lose_stop_ack
                await pump(3)
                assert len(remote.mutations) == 2
                assert remote.orders["2"]["orderType"] == "STOP_LOSS"
                assert remote.orders["2"]["quantity"] == remote.net == 195
                assert any(
                    path == "orders/external/" + remote.orders["2"]["correlationId"]
                    for _, path, _ in remote.transcript
                )
                return
            if broker_case == "capital-budget":
                await pump(5)
                quantity = remote.orders["1"]["quantity"]
                assert quantity > 0 and quantity % 65 == 0
                assert remote.orders["2"]["quantity"] == quantity
                trade = ledger.one("select * from ownership")
                free = ledger.available_allocation("span", "LIVE")
                assert free == D(50000) - quantity * D(str(trade["avg_buy"])) - D(
                    trade["fee"]
                )
                assert (
                    engine.ingest(
                        replay_message(entry_text.replace("LAB-472", "LAB-473"), 2, now)
                    )
                    == "entry prepared"
                )
                await pump(5)
                assert (
                    sum(
                        D(str(t["avg_buy"])) * t["remaining"]
                        for t in ledger.all("select * from ownership")
                        if t["remaining"]
                    )
                    <= 50000
                )
                assert ledger.available_allocation("span", "LIVE") <= free
                return
            if broker_case.startswith("retry503"):
                stop_case = broker_case in {
                    "retry503-stop",
                    "retry503-late-stop",
                    "retry503-unreadable",
                }
                oid = "2" if stop_case else "1"

                def deletes():
                    return [p for m, p, _ in remote.mutations if m == "DELETE"]

                if stop_case:
                    await pump(5)
                    assert remote.net == remote.orders["2"]["quantity"] == 130
                    owned = ledger.one("SELECT id FROM trades")
                    assert owned is not None
                    key = owned["id"]
                    ledger.status("span_enabled", "off")
                    with ledger.db:
                        engine.request_close(key)
                await pump(1, 2)
                assert deletes() == ["orders/" + oid]
                if broker_case == "retry503-stop":
                    engine.recover()
                    engine.startup_live_pending = False
                    engine.telegram_ready = engine.native_order_access = True
                    engine.market_state(True)
                await pump(3, 3)
                assert len(deletes()) == 1 and len(remote.orders) == int(oid)
                if broker_case in {"retry503-fill", "retry503-late-stop"}:
                    assert engine.talos
                    original_detail = engine.talos.snapshot
                    reads = 0

                    async def fill_during_retry(order):
                        nonlocal reads
                        reads += 1
                        if reads == 2:
                            remote.fill(oid, 130, remote.orders[oid]["price"])
                        return await original_detail(order)

                    monkeypatch.setattr(engine.talos, "snapshot", fill_during_retry)
                    await pump(1, 1)
                    assert reads == 2
                    monkeypatch.setattr(engine.talos, "snapshot", original_detail)
                    await pump(5, 1)
                    assert len(deletes()) == 1
                    assert remote.net == (0 if stop_case else 130)
                    assert len(remote.orders) == 2
                    return
                if broker_case == "retry503-unreadable":
                    assert engine.talos
                    original_snapshot = engine.talos.snapshot

                    attempts = 0

                    async def unavailable(order):
                        from ares.broker import BrokerError

                        nonlocal attempts
                        attempts += 1
                        if attempts == 1:
                            return await original_snapshot(order)
                        raise BrokerError("fixture detail unavailable")

                    monkeypatch.setattr(engine.talos, "snapshot", unavailable)
                    await pump(2, 1)
                    assert attempts >= 2
                    assert len(deletes()) == 1 and len(remote.orders) == 2
                    monkeypatch.setattr(engine.talos, "snapshot", original_snapshot)
                await pump(1, 1)
                assert deletes() == ["orders/" + oid] * 2
                if broker_case == "retry503-limit":
                    await pump(5, 11)
                    assert len(deletes()) == 3 and len(remote.orders) == 1
                    return
                await pump(6)
                assert remote.orders[oid]["orderStatus"] == "CANCELLED"
                assert remote.net == 0 and len(remote.orders) == (3 if stop_case else 1)
                if stop_case:
                    assert remote.orders["3"]["quantity"] == 130
                return
            if broker_case == "uncertain-entry":
                await pump(5, 1.0)
                assert len(remote.orders) == 1
                assert [(method, path) for method, path, _ in remote.mutations] == [
                    ("POST", "orders"),
                    ("DELETE", "orders/1"),
                ]
                state = ledger.one("SELECT note FROM trades")
                assert state is not None and state["note"] == "ENTRY_CANCEL_UNCONFIRMED"
                return
            if broker_case == "entry-chase":
                await pump(8, 1.25)
                buy = [item for item in remote.mutations if item[0] == "POST"]
                assert 2 <= len(buy) <= 3
                assert [item[2]["price"] for item in buy] == sorted(
                    {item[2]["price"] for item in buy}
                )
                assert remote.net == 0
                return
            await pump(5)
            row = ledger.one("SELECT * FROM ownership")
            assert row is not None
            if broker_case == "phase1-buy-ack-timeout":
                assert row["remaining"] == 195
                assert any(
                    path.startswith("orders/external/")
                    for _, path, _ in remote.transcript
                )
                assert (
                    len(remote.mutations) == 2
                    and remote.orders["2"]["orderType"] == "STOP_LOSS"
                )
                return
            if broker_case == "hard-stop-failure":
                assert row["remaining"] == 0 and row["state"] == "CLOSED"
                assert [order["orderType"] for order in remote.orders.values()] == [
                    "LIMIT",
                    "STOP_LOSS",
                    "STOP_LOSS",
                    "LIMIT",
                ]
                return
            assert remote.orders["2"]["orderType"] == "STOP_LOSS"
            assert (
                D(str(remote.orders["2"]["triggerPrice"]))
                - D(str(remote.orders["2"]["price"]))
                == 2
            )
            if broker_case in {"partial-entry", "partial-entry-working"}:
                assert len(remote.orders) == 2 and remote.orders["2"]["quantity"] == 65
                if broker_case == "partial-entry-working":
                    assert (
                        engine.live_entry_block(now)
                        == "existing LIVE buy has unsettled capital"
                    )
                    assert (
                        ledger.trade(row["id"])["note"]
                        == "ENTRY_PARTIAL_CANCEL_UNCONFIRMED"
                    )
                    remote.fill("1", 130, remote.orders["1"]["price"])
                    await pump(3)
                    assert remote.orders["2"]["quantity"] == 195
                return
            if broker_case in {"external-trim", "external-flat"}:
                remote.external_reduction = (
                    65 if broker_case == "external-trim" else 195
                )
                await pump(3)
                assert (
                    ledger.trade(row["id"])["note"]
                    == "EXTERNAL_REDUCTION_REQUIRES_FILL_ATTRIBUTION"
                )
                assert ledger.trade(row["id"])["remaining"] == 195
                assert "differ" in ledger.setting("reconciliation")
                if broker_case == "external-trim":
                    assert remote.orders["2"]["quantity"] == 130
                else:
                    assert remote.orders["2"]["orderStatus"] == "CANCELLED"
                assert len(remote.orders) == 2
                return
            if broker_case.startswith("phase1-"):
                first_id = row["id"]
                before_fills = ledger.all("SELECT * FROM fills")
                engine.reconcile_wakeup.clear()
                monkeypatch.setattr("ares.execution.lifecycle", log)
                for stamp in (1, 2):
                    engine.observe_order_alert("1", stamp)
                engine.observe_order_alert("9999", 3)
                assert engine.reconcile_wakeup.is_set()
                assert ledger.all("SELECT * FROM fills") == before_fills
                assert [
                    fields["observed_ns"]
                    for name, fields in events
                    if name == "owned_order_alert"
                ] == [1, 2]

                if broker_case == "phase1-same-contract":
                    second = FIXTURES[0].replace("#LAB-472", "#LAB-473")
                    assert (
                        engine.ingest(replay_message(second, 8, now))
                        == "entry prepared"
                    )
                    await pump(4)
                    assert (
                        remote.net == 390
                        and remote.orders["4"]["orderStatus"] == "PENDING"
                    )

                with ledger.db:
                    engine.request_close(first_id, "telegram")
                await engine.dispatch_once()
                if broker_case == "phase1-late-stop-fill":
                    await pump(2)
                    assert remote.net == 0
                    assert [m[0] for m in remote.mutations] == [
                        "POST",
                        "POST",
                        "DELETE",
                    ]
                    return

                assert remote.orders["2"]["orderStatus"] == "CANCELLED"
                if broker_case == "phase1-crash-after-cancel":
                    assert engine.pending_cancelled_full_exit() is not None
                    assert engine.talos is not None
                    aged = ExitScope(first_id, 195, {}, perf_counter_ns() - 300_000_000)
                    position_check_start = len(remote.transcript)
                    engine.ready_ns = perf_counter_ns()
                    assert await engine.talos.position_matches(
                        ledger.trade(first_id), aged
                    )
                    assert remote.transcript[position_check_start][1] == "positions"
                    ledger.db.close()
                    ledger = Ledger(tmp_path / "talos.sqlite3")
                    engine = Engine(
                        settings,
                        ledger,
                        base.instruments,
                        Quotes(3, 8),
                        adapter,
                        "secret",
                        native=SuperOrderAdapter(
                            adapter, approved_account="9901", intraday_only=True
                        ),
                        normal_native=True,
                    )
                    engine.recover()
                    engine.mode = Mode.LIVE
                    engine.startup_live_pending = False
                    engine.telegram_ready = engine.native_order_access = True
                    engine.market_state(True)
                else:
                    assert engine.pending_cancelled_full_exit() is None
                request_start = len(remote.transcript)
                await pump(1)
                paths = [item[1] for item in remote.transcript[request_start:]]
                if broker_case == "phase1-crash-after-cancel":
                    assert paths[:4] == [
                        "orders",
                        "super/orders",
                        "positions",
                        "orders",
                    ]
                    assert paths.count("positions") == 1
                else:
                    assert paths.count("positions") == 2
                await pump(2)
                assert ledger.trade(first_id)["remaining"] == 0
                assert remote.net == (
                    195 if broker_case == "phase1-same-contract" else 0
                )
                return
            if broker_case == "phase2-stop-fill-during-verification":
                engine.observe_order_stream_status("receiving broker order updates")
                await pump(2)
                assert engine.talos is not None
                stop = remote.orders["2"]
                assert stop["quantity"] == remote.net and remote.net > 0
                assert stop["correlationId"] in engine.talos.deferred_stop_details
                trade = row["id"]
                with ledger.db:
                    engine.request_close(trade, "telegram")
                delay_stop_detail = True
                exit_dispatch = asyncio.create_task(engine.dispatch_once())
                try:
                    await asyncio.wait_for(waiting.wait(), 2)
                    remote.fill("2", stop["quantity"], stop["price"])
                    engine.observe_order_alert("2", perf_counter_ns())
                    release.set()
                    await asyncio.wait_for(exit_dispatch, 2)
                finally:
                    release.set()
                    exit_dispatch.cancel()
                    await asyncio.gather(exit_dispatch, return_exceptions=True)
                assert [(verb, path) for verb, path, _ in remote.mutations] == [
                    ("POST", "orders"),
                    ("POST", "orders"),
                ]
                delay_stop_detail = False
                await pump(2)
                assert ledger.trade(trade)["remaining"] == remote.net == 0
                assert len(remote.mutations) == 2
                return
            if broker_case == "phase2-adaptive-stop":
                assert engine.talos is not None
                stop = remote.orders["2"]
                trade = row["id"]
                stop_clock = perf_counter_ns()
                monkeypatch.setattr("ares.talos.perf_counter_ns", lambda: stop_clock)

                def count(method: str, path: str, start: int) -> int:
                    return sum(
                        verb == method and endpoint == path
                        for verb, endpoint, _ in remote.transcript[start:]
                    )

                # Compare identical stable-stop windows under Phase 1 fallback
                # and the healthy stream. Scope REST stays at its original rate.
                baseline = len(remote.transcript)
                await pump(12)
                assert count("GET", "orders/2", baseline) == 12
                engine.observe_order_stream_status("receiving broker order updates")
                await pump(1)
                adaptive = len(remote.transcript)
                for _ in range(12):
                    stop_clock += 2_630_000_000
                    await pump(1)
                assert count("GET", "orders/2", adaptive) == 4
                for path in ("orders", "positions", "super/orders"):
                    assert count("GET", path, adaptive) == 12

                # An alert invalidates cached detail even if it arrives between
                # selection of a deferred stop and the response to scope REST.
                delay_positions = True
                alert_cycle = asyncio.create_task(engine.reconcile_once())
                try:
                    await asyncio.wait_for(waiting.wait(), 2)
                    alert = len(remote.transcript)
                    engine.observe_order_alert("2", perf_counter_ns())
                finally:
                    release.set()
                    await alert_cycle
                delay_positions = False
                assert count("GET", "orders/2", alert) == 1

                engine.observe_order_stream_status(
                    "disconnected; REST reconciliation continues"
                )
                disconnected = len(remote.transcript)
                await pump(2)
                assert count("GET", "orders/2", disconnected) == 2
                engine.observe_order_stream_status("receiving broker order updates")
                await pump(1)

                # A book row with changed stop terms cannot satisfy an
                # unchanged-stop check, even with a healthy stream.
                original = stop["triggerPrice"]
                stop["triggerPrice"] += 1
                changed = len(remote.transcript)
                await pump(1)
                assert count("GET", "orders/2", changed) == 1
                assert (
                    ledger.setting("reconciliation") == "tracked TALOS order unresolved"
                )
                assert not engine.live_ready()
                assert len(remote.mutations) == 2
                stop["triggerPrice"] = original
                await pump(2)

                # A new unowned working ID makes the whole scope ambiguous.
                remote.orders["9"] = {
                    **stop,
                    "orderId": "9",
                    "correlationId": "external",
                }
                mismatch = len(remote.transcript)
                await pump(1)
                assert count("GET", "orders/2", mismatch) == 1
                assert "differ" in ledger.setting("reconciliation")
                assert len(remote.mutations) == 2
                del remote.orders["9"]
                await pump(2)

                class IntervalObserved(Exception):
                    pass

                async def interval() -> float:
                    intervals: list[float] = []

                    async def inspect(waiting, timeout: float) -> None:
                        waiting.close()
                        intervals.append(timeout)
                        raise IntervalObserved

                    with monkeypatch.context() as patch:
                        patch.setattr("ares.main.asyncio.wait_for", inspect)
                        with pytest.raises(IntervalObserved):
                            await reconcile(engine)
                    return intervals[0]

                # TRANSIT is immediately read despite an earlier stable proof.
                # It uses the urgent timer until the detail confirms protection.
                assert await interval() == settings.reconcile_interval
                stop["orderStatus"] = "TRANSIT"
                assert await interval() == 0.25
                assert ledger.setting("unprotected_positions") == "1"
                stop["orderStatus"] = "PENDING"
                assert await interval() == settings.reconcile_interval
                assert ledger.setting("unprotected_positions") == "0"
                with ledger.db:
                    ledger.write("UPDATE orders SET cancel_sent=1 WHERE broker_id='2'")
                assert await interval() == 0.25
                with ledger.db:
                    ledger.write("UPDATE orders SET cancel_sent=0 WHERE broker_id='2'")
                await interval()

                # A dispatcher wake after a deferred cycle must obtain direct
                # detail before touching the stop on a newly requested exit.
                deferred = len(remote.transcript)
                await pump(1)
                assert count("GET", "orders/2", deferred) == 0
                with ledger.db:
                    engine.request_close(trade, "telegram")
                exit_start = len(remote.transcript)
                await engine.dispatch_once()
                exit_calls = [
                    (method, path) for method, path, _ in remote.transcript[exit_start:]
                ]
                assert exit_calls.index(("GET", "orders/2")) < exit_calls.index(
                    ("DELETE", "orders/2")
                )
                await pump(3)
                assert ledger.trade(trade)["remaining"] == remote.net == 0
                return
            if broker_case == "after-close":
                before = remote.mutations.copy()
                with ledger.db:
                    engine.request_close(row["id"], "square-off")
                now = now.replace(hour=15, minute=31)
                await pump(2)
                assert "Operator recovery required" in ledger.setting(
                    "talos_session_recovery"
                )
                assert engine.talos is not None and not engine.talos.allowed(
                    ledger.trade(row["id"])
                )
                assert remote.mutations == before
                now += timedelta(days=1)
                await pump(2)
                assert ledger.trade(row["id"])["remaining"] == 195
                assert "Operator recovery required" in ledger.setting(
                    "talos_session_recovery"
                )
                assert remote.mutations == before
                return
            if broker_case == "open-stop":
                remote.orders["2"]["orderStatus"] = "OPEN"
                await pump(2)
                assert ledger.setting("unprotected_positions") == "0"
                assert ledger.trade(row["id"])["unprotected_since"] is None
                return
            if broker_case == "closed-retry":
                closed_text = (
                    "#LAB-472 TRADE UPDATE\nAction: Trade Closed.\nStatus: CLOSED"
                )
                remote.scenario = "zero-exit"
                now += timedelta(seconds=1)
                first = replay_message(closed_text, 2, now)
                assert engine.ingest(first) == "full exit requested"
                await pump(14, 3.25)
                exhausted = ledger.trade(row["id"])
                assert exhausted["exit_block"] and exhausted["close_all"]
                assert exhausted["exit_attempt"] == 1 + settings.exit_max_retries
                assert engine.ingest(first) == "duplicate revision"
                now += timedelta(seconds=1)
                followup = replay_message(closed_text, 3, now)
                assert (
                    engine.ingest(replace(followup, sender=123))
                    == "unverified LIVE signal sender"
                )
                assert ledger.trade(row["id"])["exit_block"]
                remote.scenario = ""
                now += timedelta(seconds=1)
                assert (
                    engine.ingest(replay_message(closed_text, 4, now))
                    == "full exit requested"
                )
                await pump(5)
                assert remote.net == 0 and ledger.trade(row["id"])["state"] == "CLOSED"
                assert not any(
                    event == "SL_CANCELLED_EXTERNALLY" for event, _ in events
                )
                return
            if broker_case == "atr-retry-budget":
                initial = remote.orders["2"].copy()
                atr = (
                    "#LAB-472 TRADE UPDATE\nAction: ATR trailing stop tightened.\n"
                    "Status: T1_HIT\nActive Option SL: \u20b9 103.00"
                )
                now += timedelta(seconds=1)
                assert (
                    engine.ingest(replay_message(atr, 2, now))
                    == "provider update recorded"
                )
                await pump(30, 0.1, bid="105.00")
                rejected = [
                    body for method, _, body in remote.mutations if method == "PUT"
                ]
                assert len(rejected) == 1
                assert remote.orders["2"] == initial

                ledger.db.close()
                ledger = Ledger(tmp_path / "talos.sqlite3")
                engine = Engine(
                    settings,
                    ledger,
                    base.instruments,
                    Quotes(3, 8),
                    adapter,
                    "secret",
                    native=SuperOrderAdapter(
                        adapter, approved_account="9901", intraday_only=True
                    ),
                    normal_native=True,
                )
                engine.recover()
                engine.mode = Mode.LIVE
                engine.startup_live_pending = False
                engine.telegram_ready = engine.native_order_access = True
                engine.market_state(True)
                await pump(6, 5.0, bid="105.00")
                rejected = [
                    body for method, _, body in remote.mutations if method == "PUT"
                ]
                assert len(rejected) == 2
                assert remote.orders["2"] == initial
                stored = ledger.one("SELECT * FROM orders WHERE broker_id='2'")
                assert stored is not None and stored["modify_count"] == 2
                assert stored["pending_quantity"] is None

                now += timedelta(seconds=1)
                assert (
                    engine.ingest(
                        replay_message(atr.replace("103.00", "104.00"), 3, now)
                    )
                    == "provider update recorded"
                )
                await pump(3, bid="105.00")
                assert remote.orders["2"]["triggerPrice"] == 104
                assert (
                    remote.orders["2"]["quantity"] == initial["quantity"] == remote.net
                )
                assert len([m for m in remote.mutations if m[0] == "PUT"]) == 3
                assert {order_id for _, order_id, _ in remote.mutations} <= {
                    "orders",
                    "orders/2",
                }
                return
            if broker_case == "filled-stop-reported-as-limit":
                stop = remote.orders["2"]
                original_trigger = stop["triggerPrice"]
                stop.update(orderType="LIMIT", triggerPrice=0)
                await pump(1)
                assert not engine.live_ready()
                assert ledger.trade(row["id"])["remaining"] == 65
                remote.fill("2", 65, original_trigger)
                await pump(2)
                owned = ledger.trade(row["id"])
                assert owned["state"] == "CLOSED" and owned["remaining"] == 0
                assert owned["avg_sell"] == original_trigger
                assert owned["exit_trigger"] == "option SL"
                assert ledger.setting("reconciliation") == "verified"
                assert [m[0] for m in remote.mutations] == ["POST", "POST"]
                before = remote.mutations.copy()
                closed = replay_message(
                    FIXTURES[-1].replace("LAB-472", "3315"),
                    2,
                    now + timedelta(milliseconds=1525),
                    observed=now,
                )
                assert engine.ingest(closed) == "update has no unique active trade"
                assert engine.ingest(closed) == "duplicate revision"
                await pump(2)
                assert remote.mutations == before
                assert not ledger.one(
                    "SELECT 1 FROM orders WHERE side='SELL' AND trigger_price IS NULL"
                )
                return
            if broker_case == "external-stop":
                remote.orders["2"]["orderStatus"] = "CANCELLED"
                await pump(3)
                assert remote.orders["3"]["quantity"] == 195
                assert ledger.trade(row["id"])["note"] == "SL_CANCELLED_EXTERNALLY"
                return
            if broker_case == "partial-stop":
                remote.fill("2", 65, remote.orders["2"]["price"])
                await pump(1)
            sent = now + timedelta(seconds=1)
            now = sent + timedelta(seconds=12)
            t1 = "#LAB-472 TRADE UPDATE\nAction: Target 1 Reached!\nTrigger Source: Spot Index Touch\nStatus: T1_HIT"
            message = replace(replay_message(t1, 2, sent), observed_at=now)
            assert engine.ingest(message) == "provider update recorded"
            if broker_case in RUNNER_LOCK_CASES:
                assert ledger.trade(row["id"])["avg_buy"] == pytest.approx(95.35)
                before = D(str(remote.orders["2"]["triggerPrice"]))
                if broker_case == "runner-lock-crossed-before-send":
                    modify = adapter.modify_stop_loss

                    async def cross_before_send(
                        order_id, quantity, price, trigger, fence
                    ):
                        if trigger == D("103.65"):
                            quote("103.65")
                        return await modify(order_id, quantity, price, trigger, fence)

                    monkeypatch.setattr(adapter, "modify_stop_loss", cross_before_send)
                bid = "103.65" if broker_case == "runner-lock-crossed" else "110.00"
                await pump(2, bid=bid)
                assert remote.orders["3"]["filledQty"] == 130
                assert remote.orders["2"]["quantity"] == 65
                assert D(str(remote.orders["2"]["triggerPrice"])) == before
                if broker_case == "runner-step-rejected":
                    await pump(4, bid="110")
                    await pump(4, bid="113.90")
                    assert remote.orders["2"]["triggerPrice"] == 103.65
                    pending = ledger.trade(row["id"])
                    assert D(pending["trail_floor"]) == D("104.65")
                    assert pending["note"] == "SL_RATCHET_REJECTED"
                    remote.reject_profit_lock = False
                    await pump(2, 5, bid="112")
                    assert remote.orders["2"]["triggerPrice"] == 104.65
                    return
                if broker_case == "runner-step":
                    await pump(4, bid="110")
                    assert remote.orders["2"]["triggerPrice"] == 103.65
                    count = len(remote.mutations)
                    await pump(2, bid="113.80")
                    assert len(remote.mutations) == count
                    await pump(3, bid="113.90")
                    assert remote.orders["2"]["triggerPrice"] == 104.65
                    quote("160")
                    quote("166")
                    quote("163")
                    assert D(ledger.trade(row["id"])["runner_peak"]) == 166
                    await pump(4, bid="163")
                    assert remote.orders["2"]["triggerPrice"] == 130.70
                    assert len(remote.mutations) == count + 2
                    quote("180")
                    await pump(8, bid="134")
                    assert remote.net == 0
                    assert (
                        ledger.trade(row["id"])["exit_trigger"] == "runner profit lock"
                    )
                    return
                if broker_case == "runner-lock-restart":
                    await pump(4, bid="118.00")
                    assert remote.orders["2"]["triggerPrice"] == 106.70
                    ledger.db.close()
                    ledger = Ledger(tmp_path / "talos.sqlite3")
                    engine = Engine(
                        settings,
                        ledger,
                        base.instruments,
                        Quotes(3, 8),
                        adapter,
                        "secret",
                        native=SuperOrderAdapter(
                            adapter, approved_account="9901", intraday_only=True
                        ),
                        normal_native=True,
                    )
                    engine.recover()
                    engine.native_order_access = engine.telegram_ready = True
                    engine.market_state(True)
                    await pump(5, bid=bid)
                    assert remote.net == 65 and len(remote.orders) == 3
                    assert remote.orders["2"]["triggerPrice"] == 106.70
                    assert remote.orders["2"]["price"] == 104.70
                    assert D(ledger.trade(row["id"])["runner_peak"]) == 118
                    assert engine.ingest(message) == "duplicate revision"
                else:
                    await pump(6, bid=bid)
                    assert remote.net == 0
                    assert (
                        ledger.trade(row["id"])["exit_trigger"] == "runner profit lock"
                    )
                    assert [
                        (method, path) for method, path, _ in remote.mutations[4:]
                    ] == [
                        ("DELETE", "orders/2"),
                        ("POST", "orders"),
                    ]
                    assert remote.orders["4"]["filledQty"] == 65
                return
            await pump(4, bid="115.00")
            if broker_case in {"lock-retry", "lock-to-floor", "lock-to-atr"}:
                state = ledger.trade(row["id"])
                assert state["t1_handled"] and state["note"] == "SL_RATCHET_REJECTED"
                assert remote.orders["2"]["triggerPrice"] < remote.orders["1"]["price"]
                if broker_case == "lock-retry":
                    remote.reject_profit_lock = False
                    await pump(3, bid="115.00")
                    assert (
                        remote.orders["2"]["triggerPrice"] < remote.orders["1"]["price"]
                    )
                    await pump(1, 5, bid="115.00")
                    assert D(str(remote.orders["2"]["triggerPrice"])) == round_tick(
                        (D(str(remote.orders["1"]["price"])) + D(row["option_t1"])) / 2,
                        D(".05"),
                    )
                    return
                now += timedelta(seconds=1)
                t2_text = "#LAB-472 TRADE UPDATE\nAction: Target 2 Reached!\nStatus: T2_REACHED"
                if broker_case == "lock-to-atr":
                    t2_text += "\nOption SL: ₹ 130.00 (ATR Trailing retained)"
                assert (
                    engine.ingest(replay_message(t2_text, 3, now))
                    == "provider update recorded"
                )
                await pump(3, bid="140.00")
                expected = (
                    130 if broker_case == "lock-to-atr" else float(row["option_t1"])
                )
                assert remote.orders["2"]["triggerPrice"] == expected
                assert remote.net == 65
                return
            if broker_case == "reject-preshrink":
                state = ledger.trade(row["id"])
                assert state["note"] == "T1_PRE_SHRINK_REJECTED" and state["exit_block"]
                assert len(remote.orders) == 2 and remote.orders["2"]["quantity"] == 195
                assert len([m for m in remote.mutations if m[0] == "PUT"]) == 1
                return
            if broker_case == "wick":
                assert len(remote.orders) == 2 and remote.net == 0
                assert ledger.trade(row["id"])["state"] == "CLOSED"
                return
            if broker_case == "partial-exit":
                await pump(15, 3.25, bid="100.00")
                assert remote.net == 130 and remote.orders["2"]["quantity"] == 130
                assert ledger.trade(row["id"])["t1_handled"] == 1
                return
            if broker_case == "hold-one":
                assert remote.net == 65 and len(remote.orders) == 2
                assert ledger.trade(row["id"])["t1_handled"] == 1
            elif broker_case in {"zero-exit", "uncertain-exit"}:
                await pump(15, 3.25, bid="100.00")
                if broker_case == "uncertain-exit":
                    assert len(remote.orders) == 3
                    assert remote.orders["2"]["quantity"] == 65
                    assert ledger.trade(row["id"])["note"] == "EXIT_CANCEL_UNCONFIRMED"
                    before = remote.mutations.copy()
                    ledger.db.close()
                    ledger = Ledger(tmp_path / "talos.sqlite3")
                    engine = Engine(
                        settings,
                        ledger,
                        base.instruments,
                        Quotes(3, 8),
                        adapter,
                        "secret",
                        native=SuperOrderAdapter(
                            adapter, approved_account="9901", intraday_only=True
                        ),
                        normal_native=True,
                    )
                    engine.recover()
                    engine.native_order_access = engine.telegram_ready = True
                    engine.market_state(True)
                    await pump(3, 3.25, bid="100.00")
                    assert remote.mutations == before
                    assert remote.orders["2"]["quantity"] == 65
                else:
                    assert len(remote.orders) == 5
                    assert remote.orders["2"]["quantity"] == 195
                    assert ledger.trade(row["id"])["t1_handled"] == 0
                return
            else:
                assert remote.net == 65
                assert remote.orders["2"]["quantity"] == (
                    130 if broker_case == "partial-stop" else 65
                )
                assert remote.orders["3"]["quantity"] == (
                    65 if broker_case == "partial-stop" else 130
                )
                assert [(m, path) for m, path, _ in remote.mutations[:5]] == [
                    ("POST", "orders"),
                    ("POST", "orders"),
                    ("PUT", "orders/2"),
                    ("POST", "orders"),
                    ("PUT", "orders/2"),
                ]
            if scheduled:
                assert remote.orders["1"]["quantity"] == 195
                assert D(str(remote.orders["2"]["triggerPrice"])) == round_tick(
                    (D(str(remote.orders["1"]["price"])) + D(row["option_t1"])) / 2,
                    D(".05"),
                )
            now += timedelta(seconds=1)
            t2 = "#LAB-472 TRADE UPDATE\nAction: Target 2 Reached!\nStatus: T2_REACHED"
            if broker_case == "atr-rejected":
                t2 += "\nOption SL: ₹ 148.00 (ATR Trailing retained)"
            assert (
                engine.ingest(replay_message(t2, 3, now)) == "provider update recorded"
            )
            await pump(3, bid="140.00")
            assert remote.net == 65 and remote.orders["2"]["triggerPrice"] == float(
                row["option_t1"]
            )
            now += timedelta(seconds=1)
            atr = "#LAB-472 TRADE UPDATE\nAction: ATR trailing stop tightened.\nStatus: T2_REACHED\nActive Option SL: ₹ 130.00"
            assert (
                engine.ingest(replay_message(atr, 4, now)) == "provider update recorded"
            )
            await pump(3, bid="140.00")
            assert remote.orders["2"]["triggerPrice"] == 130
            assert engine.talos is not None
            assert (
                engine.talos.manual_tighten(row["id"], "140")
                == "manual SL must tighten and stay below live LTP"
            )
            assert (
                engine.talos.manual_tighten(row["id"], "135.025") == "manual SL queued"
            )
            await pump(2, bid="140.00")
            assert remote.orders["2"]["triggerPrice"] == 135.05
        finally:
            ledger.db.close()
            await adapter.http.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("legacy_floor", [False, True])
def test_migrate_dual_pending_orders(tmp_path: Path, legacy_floor: bool) -> None:
    path = tmp_path / "old.sqlite3"
    from ares.ledger import SCHEMA

    legacy = (
        SCHEMA
        if legacy_floor
        else SCHEMA.replace(", exit_floor TEXT", "").replace(
            ",\n    sent_at TEXT, day_exit INTEGER NOT NULL DEFAULT 0", ""
        )
    )
    with sqlite3.connect(path) as db:
        db.executescript(legacy)
        db.execute(
            "CREATE UNIQUE INDEX one_pending_order ON orders(trade) WHERE status IN ('PREPARED','SENDING','OPEN','UNCERTAIN')"
        )
    for _ in range(2):
        migrated = Ledger(path)
        indexes = {row["name"] for row in migrated.all("PRAGMA index_list(orders)")}
        assert {"one_pending_regular_order", "one_pending_stop_order"} <= indexes
        assert "one_pending_order" not in indexes
        assert migrated.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert not migrated.all("PRAGMA foreign_key_check")
        migrated.db.close()
