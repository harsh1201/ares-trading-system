import asyncio
import json
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns
from typing import cast

import pytest
from test_representative_replay import FIXTURES, replay_message

from ares.broker import Dhan
from ares.config import Policy, Settings
from ares.execution import Engine
from ares.instruments import Instruments
from ares.ledger import Ledger, enqueue_command
from ares.main import controls, reconcile
from ares.market_data import Quotes
from ares.market_stream import (
    DEPTH,
    FULL_DEPTH_OFFSET,
    FULL_SIZE,
    HEADER,
    TRADE_TIME,
    full_book,
    stream_session,
)
from ares.models import IST, Contract, Quote, Snapshot
from ares.replay import SOURCE

D = Decimal
NOW = datetime(2026, 12, 14, 10, tzinfo=IST)
CONTRACT = Contract("990472", date(2026, 12, 15), D(25000), "PE", 65, D("0.05"))
TRADE = f"{SOURCE}/1"


class Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz)


class ExternalAccount:
    def __getattr__(self, name: str) -> None:
        raise AssertionError(f"shared-account call attempted: {name}")


def make_engine(path: Path, lots: int = 1) -> Engine:
    policy = Policy(
        lots,
        CONTRACT.expiry,
        0,
        "INTRADAY",
        D(0),
        entry_buffer_inr=D("0.50"),
        independent_exit=True,
        entry_cutoff=time(15),
        square_off=time(15, 10),
    )
    target = Engine(
        Settings({SOURCE: "ares_provisional"}, policy),
        Ledger(path),
        Instruments([CONTRACT]),
        Quotes(3, 8),
        cast(Dhan, ExternalAccount()),
    )
    target.recover()
    return target


@pytest.fixture
def engine(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    target = make_engine(tmp_path / "independent.sqlite3")
    try:
        yield target
    finally:
        target.ledger.db.close()


def book(engine: Engine, bid: str, ask: str, units: int = 650, *, age: int = 0) -> None:
    engine.observe_market_quote(
        CONTRACT.security_id,
        Quote(D(bid), D(ask), units, units, perf_counter_ns() - age),
    )


def ingest(engine: Engine, text: str, mid: int) -> str:
    return engine.ingest(replay_message(text, mid, NOW))


def entry(engine: Engine, units: int = 650) -> None:
    engine.market_state(True)
    book(engine, "95.95", "96.10", units)
    assert ingest(engine, FIXTURES[0], 1) == "entry prepared"
    asyncio.run(engine.dispatch_once())


def research_message(mid: int, *, delay: int = 120, telegram_age: int = 0):
    published = NOW - timedelta(seconds=telegram_age)
    msg = replay_message(FIXTURES[0], mid, published, observed=NOW)
    provider = published - timedelta(seconds=delay)
    return replace(
        msg,
        text=msg.text.replace(
            published.strftime("%H:%M:%S"), provider.strftime("%H:%M:%S"), 1
        ),
    )


def test_delayed_shadow_entry_keeps_publication_and_duplicate_guards(
    engine: Engine,
) -> None:
    engine.market_state(True)
    assert (
        engine.ingest(research_message(1))
        == "provider and Telegram timestamps disagree"
    )
    engine.settings = replace(engine.settings, shadow_provider_max_age=180)
    assert engine.ingest(research_message(2, telegram_age=9)) == "edited or stale entry"
    assert (
        engine.ingest(research_message(3, delay=181))
        == "provider and Telegram timestamps disagree"
    )
    assert (
        engine.ingest(research_message(4, delay=-9))
        == "provider and Telegram timestamps disagree"
    )
    assert (
        engine.ingest(replace(research_message(5), historical=True))
        == "historical; audit only"
    )
    msg = research_message(6, delay=180)
    assert engine.ingest(msg) == "entry prepared"
    assert engine.ingest(msg) == "duplicate revision"
    assert engine.ingest(research_message(7)) == "duplicate signal lifecycle"
    key = f"{SOURCE}/6"
    for depth, age in [(64, 0), (65, 4_000_000_000)]:
        book(engine, "95.95", "96.10", depth, age=age)
        asyncio.run(engine.dispatch_once())
        assert engine.ledger.trade(key)["remaining"] == 0
    book(engine, "95.95", "96.10", 65)
    order = engine.ledger.active()[0]
    ticket, _ = engine.gate(order)
    assert ticket and ticket.price == D("96.60")
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(key)["remaining"] == 65


@pytest.mark.parametrize(
    ("bid", "ask"), [("75.25", "75.30"), ("119.55", "119.60"), ("119.00", "119.10")]
)
def test_delayed_shadow_rejects_book_or_limit_at_bracket(
    engine: Engine, bid: str, ask: str
) -> None:
    engine.settings = replace(engine.settings, shadow_provider_max_age=180)
    engine.market_state(True)
    assert engine.ingest(research_message(1)) == "entry prepared"
    book(engine, bid, ask)
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["remaining"] == 0
    order = engine.ledger.one("SELECT status FROM orders")
    assert order is not None and order["status"] == "SKIPPED"


def test_delayed_shadow_rejects_entry_after_same_day_closure(engine: Engine) -> None:
    engine.settings = replace(engine.settings, shadow_provider_max_age=180)
    engine.market_state(True)
    assert ingest(engine, FIXTURES[-1], 1) == "update has no unique active trade"
    assert (
        engine.ingest(research_message(2))
        == "closure already observed before entry delivery"
    )
    assert not engine.ledger.active()


@pytest.mark.parametrize(
    ("bid", "ask", "trigger"),
    [("119.60", "119.70", "option T1"), ("75.25", "75.30", "option SL")],
)
def test_managed_exit_with_telegram_offline_and_late_updates(
    engine: Engine, bid: str, ask: str, trigger: str
) -> None:
    entry(engine)
    assert engine.broker is None
    assert engine.ledger.trade(TRADE)["remaining"] == 65
    assert ingest(engine, FIXTURES[0], 1) == "duplicate revision"
    assert ingest(engine, FIXTURES[0], 10) == "duplicate signal lifecycle"
    book(engine, bid, ask)
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["exit_trigger"] == trigger
    assert engine.ledger.trade(TRADE)["remaining"] == 0
    for mid, text in enumerate(FIXTURES[1:], start=2):
        ingest(engine, text, mid)
        asyncio.run(engine.dispatch_once())
    assert [
        tuple(row)
        for row in engine.ledger.all(
            "SELECT side,quantity,product FROM orders JOIN trades ON trades.id=orders.trade ORDER BY orders.rowid"
        )
    ] == [("BUY", 65, "INTRADAY"), ("SELL", 65, "INTRADAY")]
    assert engine.ledger.one(
        "SELECT 1 FROM latency WHERE stage='exit_trigger_to_dispatch'"
    )
    assert engine.ledger.one(
        "SELECT 1 FROM latency WHERE stage='exit_to_flat_observed'"
    )


def test_disconnect_clears_mark_and_first_trigger_survives_closure(
    engine: Engine,
) -> None:
    entry(engine)
    engine.market_state(False)
    assert engine.quotes.get(CONTRACT.security_id) is None
    assert "stream unavailable" in ingest(
        engine, FIXTURES[0].replace("LAB-472", "LAB-474"), 6
    )
    book(engine, "119.60", "119.70")
    engine.market_state(True)
    book(engine, "119.60", "119.70", age=4_000_000_000)
    assert engine.ledger.trade(TRADE)["exit_trigger"] is None
    assert "existing managed exposure" in ingest(
        engine, FIXTURES[0].replace("LAB-472", "LAB-475"), 7
    )
    book(engine, "119.60", "119.70")
    book(engine, "75.25", "75.30")
    ingest(engine, FIXTURES[-1], 11)
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["exit_trigger"] == "option T1"
    assert engine.ledger.trade(TRADE)["sold"] == 65


def test_exit_recovery_retains_identity_and_owned_quantity(
    engine: Engine, tmp_path: Path
) -> None:
    entry(engine)
    book(engine, "119.60", "119.70")
    engine.prepare_exits()
    order = engine.ledger.active()[0]
    ticket, reason = engine.gate(order)
    assert ticket is not None, reason
    assert engine.mark_dispatch(order, ticket)
    recovered = make_engine(tmp_path / "independent.sqlite3")
    try:
        assert recovered.ledger.trade(TRADE)["remaining"] == 65
        assert recovered.ledger.active()[0]["id"] == order["id"]
        asyncio.run(recovered.dispatch_once())
        assert recovered.ledger.trade(TRADE)["remaining"] == 65
        recovered.market_state(True)
        book(recovered, "119.60", "119.70")
        asyncio.run(recovered.dispatch_once())
        asyncio.run(recovered.dispatch_once())
        assert recovered.ledger.trade(TRADE)["sold"] == 65
        assert len(recovered.ledger.all("SELECT id FROM orders WHERE side='SELL'")) == 1
    finally:
        recovered.ledger.db.close()


def test_partial_entry_sizes_exit_and_keeps_same_option_trades_separate(
    engine: Engine, tmp_path: Path
) -> None:
    larger = make_engine(tmp_path / "partial.sqlite3", lots=2)
    try:
        entry(larger, 65)
        assert larger.ledger.trade(TRADE)["remaining"] == 65
        assert (
            ingest(larger, FIXTURES[0].replace("LAB-472", "LAB-474"), 2)
            == "entry prepared"
        )
        book(larger, "95.95", "96.10", 130)
        asyncio.run(larger.dispatch_once())
        assert ingest(larger, FIXTURES[2], 3) == "provider update recorded"
        asyncio.run(larger.dispatch_once())
        assert larger.ledger.trade(TRADE)["sold"] == 65
        assert larger.ledger.trade(f"{SOURCE}/2")["remaining"] == 130
        assert larger.ledger.trade(f"{SOURCE}/2")["option_sl"] == "75.25"
    finally:
        larger.ledger.db.close()


def test_cutoff_and_ares_square_off(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry(engine)
    late = NOW.replace(hour=15)
    monkeypatch.setattr("test_independent_shadow.NOW", late)
    assert (
        ingest(engine, FIXTURES[0].replace("LAB-472", "LAB-474"), 2)
        == "intraday entry cutoff"
    )
    engine.intraday_tick(late.replace(minute=10))
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["sold"] == 65
    assert engine.ledger.trade(TRADE)["exit_trigger"] == "intraday square-off"


def test_local_lot_change_applies_only_to_new_entries(
    engine: Engine, tmp_path: Path
) -> None:
    path = tmp_path / "independent.sqlite3"
    engine.secret = "fixture-controls"
    entry(engine)
    enqueue_command(path, "lots:SHADOW:0")
    enqueue_command(path, "lots:LIVE:3")
    engine.control()
    assert not engine.ledger.setting("lots_override_SHADOW")
    assert not engine.ledger.setting("lots_override_LIVE")

    enqueue_command(path, "lots:SHADOW:2")
    engine.control()
    assert engine.ledger.setting("lots_override_SHADOW") == "2"
    subsequent = f"{SOURCE}/2"
    assert (
        ingest(engine, FIXTURES[0].replace("LAB-472", "LAB-474"), 2) == "entry prepared"
    )
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["requested"] == 65
    assert engine.ledger.trade(subsequent)["requested"] == 130
    book(engine, "119.60", "119.70")
    asyncio.run(engine.dispatch_once())
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["sold"] == 65
    assert engine.ledger.trade(subsequent)["sold"] == 130


def test_dhan_full_book() -> None:
    packet = bytearray(FULL_SIZE)
    HEADER.pack_into(packet, 0, 8, FULL_SIZE, 2, int(CONTRACT.security_id))
    TRADE_TIME.pack_into(packet, 14, int(NOW.timestamp()))
    DEPTH.pack_into(packet, FULL_DEPTH_OFFSET, 65, 130, 1, 2, 119.60, 119.80)
    decoded = full_book(bytes(packet), 30, NOW.astimezone(UTC))
    assert decoded is not None
    security, quote = decoded
    assert (security, quote.bid, quote.ask, quote.bid_qty) == (
        CONTRACT.security_id,
        D("119.60"),
        D("119.80"),
        65,
    )
    assert full_book(bytes(packet), 30, NOW.replace(minute=1)) is None
    assert full_book(bytes(packet[:-1]), 30, NOW) is None


@pytest.mark.parametrize(
    ("age", "accepted"),
    [(-5.001, False), (-5, True), (-3.822, True), (30, True), (30.001, False)],
)
def test_dhan_full_book_bounded_clock_skew(age: float, accepted: bool) -> None:
    packet = bytearray(FULL_SIZE)
    HEADER.pack_into(packet, 0, 8, FULL_SIZE, 2, int(CONTRACT.security_id))
    TRADE_TIME.pack_into(packet, 14, int(NOW.timestamp()))
    DEPTH.pack_into(packet, FULL_DEPTH_OFFSET, 195, 195, 1, 2, 119.60, 119.80)
    received = NOW + timedelta(seconds=age)
    assert (full_book(bytes(packet), 30, received) is not None) is accepted


def test_reconnect_subscribes_to_recovered_contract(engine: Engine) -> None:
    entry(engine)
    engine.market_state(False)

    class DroppedSocket:
        def __init__(self) -> None:
            self.subscribed = asyncio.Event()
            self.requests: list[dict] = []

        async def send(self, raw: str) -> None:
            self.requests.append(json.loads(raw))
            self.subscribed.set()

        async def recv(self) -> bytes:
            await self.subscribed.wait()
            raise ConnectionError("fixture socket closed")

    async def verify() -> None:
        for _ in range(2):
            socket = DroppedSocket()
            with pytest.raises(ConnectionError):
                await asyncio.wait_for(stream_session(socket, engine), 1)
            assert socket.requests == [
                {
                    "RequestCode": 21,
                    "InstrumentCount": 1,
                    "InstrumentList": [
                        {
                            "ExchangeSegment": "NSE_FNO",
                            "SecurityId": CONTRACT.security_id,
                        }
                    ],
                }
            ]
            engine.market_state(False)

    asyncio.run(verify())


def test_native_telemetry_records_reconciliation_and_readiness(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[tuple[str, dict]] = []
    monkeypatch.setattr(
        "ares.main.lifecycle", lambda event, **fields: events.append((event, fields))
    )
    monkeypatch.setattr(engine, "native", object())
    engine.settings = replace(engine.settings, control_interval=0.01)
    cycles = 0

    async def cycle() -> None:
        nonlocal cycles
        cycles += 1
        if cycles == 2:
            raise asyncio.CancelledError
        engine.ledger.status("reconciliation", "verified")
        engine.reconcile_wakeup.set()

    monkeypatch.setattr(engine, "reconcile_once", cycle)

    async def check() -> None:
        with pytest.raises(asyncio.CancelledError):
            await reconcile(engine)
        completed = [
            fields for event, fields in events if event == "reconciliation_cycle"
        ]
        assert [item["completed"] for item in completed] == [True, False]
        assert [item["status"] for item in completed] == ["verified", None]
        assert all(
            item["reconciliation_started_at"] and item["duration_ms"] >= 0
            for item in completed
        )

        reasons = iter(
            ("account reconciliation required", "account reconciliation required", "")
        )

        def gate() -> str:
            return next(reasons, "checkpoint end")

        def record(event: str, **fields) -> None:
            events.append((event, fields))
            if fields["blocker"] == "checkpoint end":
                raise asyncio.CancelledError

        monkeypatch.setattr(engine, "control", lambda: None)
        monkeypatch.setattr(engine, "live_entry_block", gate)
        monkeypatch.setattr("ares.main.lifecycle", record)
        with pytest.raises(asyncio.CancelledError):
            await controls(engine, demo=False)
        transitions = [
            fields for event, fields in events if event == "live_readiness_transition"
        ]
        assert [item["blocker"] for item in transitions] == [
            "account reconciliation required",
            "",
            "checkpoint end",
        ]
        assert transitions[0]["previous_duration_ms"] is None
        assert transitions[1]["previous_blocker"] == "account reconciliation required"
        assert transitions[1]["previous_duration_ms"] > 0
        assert engine.ledger.setting("live_ready") == "yes"

    asyncio.run(check())


def test_native_subscription_logs_only_first_accepted_book(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry(engine)
    engine.market_state(False)
    monkeypatch.setattr(engine, "native", object())
    monkeypatch.setattr("ares.market_stream.datetime", Clock)
    events: list[tuple[str, dict]] = []
    monkeypatch.setattr(
        "ares.market_stream.lifecycle",
        lambda event, **fields: events.append((event, fields)),
    )
    invalid = bytearray(FULL_SIZE)
    HEADER.pack_into(invalid, 0, 8, FULL_SIZE, 2, int(CONTRACT.security_id))
    TRADE_TIME.pack_into(invalid, 14, int(NOW.timestamp()))
    DEPTH.pack_into(invalid, FULL_DEPTH_OFFSET, 0, 130, 1, 2, 95.95, 96.10)
    valid = bytearray(invalid)
    DEPTH.pack_into(valid, FULL_DEPTH_OFFSET, 65, 130, 1, 2, 95.95, 96.10)

    class Socket:
        def __init__(self) -> None:
            self.sent = asyncio.Event()
            self.packets = iter((bytes(invalid), bytes(valid), bytes(valid)))
            self.previous: bytes | None = None

        async def send(self, message: str) -> None:
            assert json.loads(message)["RequestCode"] == 21
            self.sent.set()

        async def recv(self) -> bytes:
            await self.sent.wait()
            result = next(self.packets, None)
            if result is None:
                raise ConnectionError("fixture end")
            if self.previous == bytes(invalid):
                assert [event for event, _ in events] == ["market_subscription_started"]
            self.previous = result
            return result

    async def check() -> None:
        with pytest.raises(ConnectionError, match="fixture end"):
            await asyncio.wait_for(stream_session(Socket(), engine), 1)

    asyncio.run(check())
    assert [event for event, _ in events] == [
        "market_subscription_started",
        "market_first_executable_quote",
    ]
    start, quote = (fields for _, fields in events)
    assert start["securities"] == [CONTRACT.security_id]
    assert quote["security"] == CONTRACT.security_id
    assert (
        quote["observed_ns"] >= start["observed_ns"]
        and quote["subscription_to_quote_ms"] >= 0
    )


def test_rejected_simulated_exit_preserves_ownership(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry(engine)
    monkeypatch.setattr(
        "ares.execution.Shadow.fill", lambda *args: Snapshot("rejected", "REJECTED")
    )
    book(engine, "75.25", "75.30")
    asyncio.run(engine.dispatch_once())
    asyncio.run(engine.dispatch_once())
    row = engine.ledger.trade(TRADE)
    assert row["exit_block"] and row["remaining"] == 65
    assert len(engine.ledger.all("SELECT id FROM orders WHERE side='SELL'")) == 1
    assert not engine.live_ready()


def test_idless_updates_cannot_tighten_or_close_same_strategy_positions(
    engine: Engine,
) -> None:
    signal = FIXTURES[0].replace(
        "SIGNAL DETECTED\n", "SIGNAL DETECTED:\nMOMENTUM_TEST (BEARISH)\n"
    )
    engine.market_state(True)
    book(engine, "95.95", "96.10")
    assert ingest(engine, signal, 1) == "entry prepared"
    asyncio.run(engine.dispatch_once())
    ambiguous = "update missing explicit signal ID; informational only"
    assert ingest(engine, FIXTURES[2].replace("#LAB-472 ", ""), 2) == ambiguous
    assert engine.ledger.trade(TRADE)["option_sl"] == "75.25"

    assert ingest(engine, signal.replace("LAB-472", "LAB-473"), 3) == "entry prepared"
    asyncio.run(engine.dispatch_once())
    second = f"{SOURCE}/3"
    assert ingest(engine, FIXTURES[2].replace("#LAB-472 ", ""), 4) == ambiguous
    assert ingest(engine, FIXTURES[-1].replace("#LAB-472 ", ""), 5) == ambiguous
    for key in (TRADE, second):
        row = engine.ledger.trade(key)
        assert (row["option_sl"], row["remaining"], row["exit_trigger"]) == (
            "75.25",
            65,
            None,
        )
    assert not engine.ledger.one("SELECT id FROM orders WHERE side='SELL'")

    assert ingest(engine, FIXTURES[2], 6) == "provider update recorded"
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["exit_trigger"] == "option SL"
    assert engine.ledger.trade(second)["remaining"] == 65
    book(engine, "119.60", "119.70")
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(second)["exit_trigger"] == "option T1"


def test_span_dedicated_funds_use_fresh_ask_and_existing_exposure(
    engine: Engine,
) -> None:
    from ares.providers import configure

    db = engine.ledger
    configure(db, "provider:span:on:capital:80000")
    engine.market_state(True)
    book(engine, "95.95", "96.10")
    assert ingest(engine, FIXTURES[0], 1) == "entry prepared"
    assert (
        ingest(engine, FIXTURES[0].replace("LAB-472", "LAB-473"), 2) == "entry prepared"
    )
    asyncio.run(engine.dispatch_once())
    asyncio.run(engine.dispatch_once())
    positions = db.all("SELECT * FROM ownership WHERE remaining>0")
    assert [r["remaining"] for r in positions] == [130, 65]
    assert sum(r["remaining"] * D(str(r["avg_buy"])) for r in positions) <= 80000
    assert all(r["remaining"] % 65 == 0 for r in positions)
