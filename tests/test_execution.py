"""Replay and mocked-broker tests for execution and durable ownership."""

import asyncio
import json
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import datetime, time
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns

import pytest

from ares.broker import TERMINAL, BrokerError
from ares.execution import Engine
from ares.ledger import Ledger, enqueue_command
from ares.models import IST, Fill, Mode, Quote, Side, Snapshot, Ticket
from ares.providers import configure, offline_shutdown_flat
from ares.replay import (
    ENTRY,
    EXIT,
    SECURITY,
    SOURCE,
    benchmark,
    demo_engine,
    fixture,
    message,
    seed_quote,
)


class FakeBroker:
    def __init__(self):
        self.calls: list[Ticket] = []
        self.orders: dict[str, Snapshot] = {}
        self.cancelled: list[str] = []
        self.net: dict[tuple[str, str], int] = {}
        self.timeout = False
        self.before: Callable[[], object] | None = None

    async def submit(self, ticket: Ticket, before: Callable[[], bool]) -> str | None:
        if self.before:
            self.before()
        if not before():
            return None
        self.calls.append(ticket)
        order_id = str(len(self.calls))
        self.orders[ticket.correlation] = Snapshot(order_id, "PENDING")
        if self.timeout:
            raise BrokerError("timeout")
        return order_id

    async def snapshot(self, ticket: Ticket, broker_id: str | None) -> Snapshot:
        if ticket.correlation not in self.orders:
            raise BrokerError("order unavailable")
        return self.orders[ticket.correlation]

    async def cancel(self, broker_id: str) -> None:
        self.cancelled.append(broker_id)
        for key, snapshot in self.orders.items():
            if snapshot.order_id == broker_id:
                self.orders[key] = replace(snapshot, status="CANCELLED")
                break

    async def account(self) -> tuple[dict[tuple[str, str], int], set[str]]:
        return self.net, {
            order.order_id
            for order in self.orders.values()
            if order.status not in TERMINAL
        }

    def fill(self, index: int, quantity: int, status: str = "TRADED") -> None:
        order = self.calls[index]
        previous = self.orders[order.correlation]
        # This helper replaces the cumulative mock report.
        if previous.fills:
            assert previous.fills[0].quantity == quantity
        elif quantity:
            key = order.security_id, order.product
            self.net[key] = self.net.get(key, 0) + (
                quantity if order.side == Side.BUY else -quantity
            )
            if not self.net[key]:
                del self.net[key]
        self.orders[order.correlation] = Snapshot(
            previous.order_id,
            status,
            (Fill("f" + previous.order_id, quantity, order.price),) if quantity else (),
        )


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    value = demo_engine(tmp_path / "ledger.sqlite3")
    value.recover()
    seed_quote(value)
    try:
        yield value
    finally:
        value.ledger.db.close()


def live(engine: Engine) -> FakeBroker:
    broker = FakeBroker()
    engine.settings = replace(
        engine.settings,
        live=replace(
            engine.settings.shadow,
            lots=2,
            confirmed=True,
            dedicated_account=True,
            session_day=datetime.now(IST).date(),
            session_start=time.min,
            session_end=time.max,
        ),
        trusted_senders={SOURCE: frozenset({SOURCE})},
    )
    engine.broker = broker
    engine.telegram_ready = True
    engine.secret = "fixture-test-control-secret"
    asyncio.run(engine.reconcile_once())
    return broker


def trade(engine: Engine, index: int):
    return engine.ledger.trade(f"{SOURCE}/{index}")


def open_trade(engine: Engine, index: int, signal: str = "0803") -> None:
    assert (
        engine.ingest(message(index, fixture(ENTRY).replace("0803", signal)))
        == "entry prepared"
    )
    asyncio.run(engine.dispatch_once())


def close_trade(engine: Engine, index: int, signal: str = "0803") -> str:
    return engine.ingest(message(index, fixture(EXIT).replace("0803", signal)))


def test_duplicate_edit_delete_and_historical(engine: Engine) -> None:
    msg = message(1, fixture(ENTRY))
    assert engine.ingest(replace(msg, historical=True)) == "historical; audit only"
    assert engine.ingest(msg) == "duplicate revision"
    edited = replace(msg, revision="edit", operation="edit")
    assert engine.ingest(edited) == "edited or stale entry"
    assert (
        engine.ingest(replace(msg, revision="delete", operation="delete"))
        == "deletion recorded"
    )
    assert not engine.ledger.active()
    open_trade(engine, 2)
    assert engine.ingest(message(3, fixture(ENTRY))) == "duplicate signal lifecycle"
    updated = replace(message(2, fixture(ENTRY)), operation="edit", revision="edit2")
    assert engine.ingest(updated) == "mutation already applied for message"
    assert trade(engine, 2)["bought"] == 25


def test_invalid_persisted_span_allocation_blocks_entry(engine: Engine) -> None:
    engine.ledger.status("span_style", "capital")
    engine.ledger.status("span_capital", "200001")
    assert (
        engine.ingest(message(1, fixture(ENTRY)))
        == "Spanquant dedicated funds must be between ₹25,000 and ₹2,00,000"
    )
    assert not engine.ledger.active()


@pytest.mark.parametrize("capital", ["25000", "200000"])
def test_span_allocation_accepts_inclusive_bounds(engine: Engine, capital: str) -> None:
    assert configure(engine.ledger, f"provider:span:on:capital:{capital}") == "applied"
    assert engine.ledger.setting("span_capital") == capital


@pytest.mark.parametrize("capital", ["24999", "200001"])
def test_span_allocation_rejects_out_of_bounds_without_changing_mode(
    engine: Engine, capital: str
) -> None:
    configure(engine.ledger, "provider:span:on:fixed:2")
    result = configure(engine.ledger, f"provider:span:on:capital:{capital}")
    assert result.startswith("Spanquant dedicated funds")
    assert engine.ledger.setting("span_style") == "fixed"
    assert engine.ledger.setting("span_fixed") == "2"


def test_span_allocation_rejects_nonnumeric_value(engine: Engine) -> None:
    assert (
        configure(engine.ledger, "provider:span:on:capital:NaN")
        == "invalid provider settings"
    )


def test_offline_sizing_requires_verified_flat_shutdown(tmp_path: Path) -> None:
    state = tmp_path / "connected-session.json"
    proof = {
        "Profile": "native",
        "Phase": "shutdown",
        "NativeFlat": True,
        "ShadowFlat": True,
        "FlatStamp": "verified-flat-stamp",
    }
    state.write_text(json.dumps(proof), encoding="utf-8")
    assert offline_shutdown_flat(state, "native")
    assert not offline_shutdown_flat(state, "shadow")
    for key, invalid in (
        ("Phase", "recovery"),
        ("NativeFlat", False),
        ("ShadowFlat", False),
        ("FlatStamp", ""),
    ):
        state.write_text(json.dumps({**proof, key: invalid}), encoding="utf-8")
        assert not offline_shutdown_flat(state, "native")
    state.write_text("{}", encoding="utf-8")
    assert not offline_shutdown_flat(state, "native")


def test_two_signals_same_contract_remain_independent(engine: Engine) -> None:
    open_trade(engine, 1)
    open_trade(engine, 2, "8180")
    assert close_trade(engine, 3) == "full exit requested"
    asyncio.run(engine.dispatch_once())
    assert trade(engine, 1)["remaining"] == 0
    assert trade(engine, 2)["remaining"] == 25


def test_source_scoping_and_idless_ambiguity(engine: Engine) -> None:
    second = -100200
    engine.settings = replace(
        engine.settings, sources={**engine.settings.sources, second: "ares_provisional"}
    )
    open_trade(engine, 1)
    assert engine.ingest(message(1, fixture(ENTRY), second)) == "entry prepared"
    asyncio.run(engine.dispatch_once())
    assert (
        engine.ingest(message(2, fixture(EXIT).replace("#0803 ", "")))
        == "update missing explicit signal ID; informational only"
    )
    asyncio.run(engine.dispatch_once())
    assert trade(engine, 1)["remaining"] == 25
    assert engine.ledger.trade(f"{second}/1")["remaining"] == 25
    open_trade(engine, 3, "8180")
    assert (
        engine.ingest(message(5, fixture(EXIT).replace("#0803 ", "")))
        == "update missing explicit signal ID; informational only"
    )
    assert close_trade(engine, 6, "unknown") == "update has no unique active trade"
    opposite_bias = fixture(EXIT).replace("BULLISH", "BEARISH")
    assert opposite_bias != fixture(EXIT)
    assert (
        engine.ingest(message(7, opposite_bias)) == "update has no unique active trade"
    )
    changed_id = replace(message(6, fixture(EXIT)), revision="edit", operation="edit")
    assert engine.ingest(changed_id) == "update changed signal ID; informational only"
    asyncio.run(engine.dispatch_once())
    assert not engine.ledger.one("SELECT id FROM orders WHERE side='SELL'")
    assert close_trade(engine, 8) == "full exit requested"
    asyncio.run(engine.dispatch_once())
    assert trade(engine, 1)["remaining"] == 0
    assert trade(engine, 3)["remaining"] == 25
    assert engine.ledger.trade(f"{second}/1")["remaining"] == 25


def test_entry_expiry_required_and_stale_quote_never_fills(engine: Engine) -> None:
    engine.settings = replace(
        engine.settings, shadow=replace(engine.settings.shadow, expiry=None)
    )
    assert (
        engine.ingest(message(1, fixture(ENTRY)))
        == "exact expiry or contract unavailable"
    )
    expiry = next(iter(engine.instruments.by_id.values())).expiry
    engine.quotes.put(
        SECURITY,
        Quote(Decimal(99), Decimal(100), 50, 50, perf_counter_ns() - 5_000_000_000),
    )
    open_trade_text = fixture(ENTRY) + f"Expiry : {expiry.isoformat()}\n"
    assert engine.ingest(message(2, open_trade_text)) == "entry prepared"
    asyncio.run(engine.dispatch_once())
    order = engine.ledger.active()[0]
    assert order["note"] == "awaiting fresh executable quote"
    assert trade(engine, 2)["bought"] == 0
    seed_quote(engine)
    asyncio.run(engine.dispatch_once())
    assert trade(engine, 2)["bought"] == 25


def test_pending_shadow_entry_retired_on_close(engine: Engine) -> None:
    assert engine.ingest(message(1, fixture(ENTRY))) == "entry prepared"
    assert close_trade(engine, 2) == "full exit requested"
    asyncio.run(engine.dispatch_once())
    assert trade(engine, 1)["state"] == "CLOSED"
    assert trade(engine, 1)["bought"] == 0


def test_partial_instruction_only_sells_explicit_lots(engine: Engine) -> None:
    engine.settings = replace(
        engine.settings, shadow=replace(engine.settings.shadow, lots=2)
    )
    open_trade(engine, 1)
    partial = fixture(EXIT).replace(
        "Stop Loss Hit. Trade Closed.", "Partial Exit: 25 units."
    )
    partial = partial.replace("CLOSED", "PARTIAL_EXIT")
    assert engine.ingest(message(2, partial)) == "partial exit requested"
    asyncio.run(engine.dispatch_once())
    assert trade(engine, 1)["remaining"] == 25
    assert (
        engine.ingest(message(3, partial))
        == "repeated partial size requires operator review"
    )
    assert engine.ingest(message(4, fixture(EXIT))) == "full exit requested"
    asyncio.run(engine.dispatch_once())
    assert trade(engine, 1)["state"] == "CLOSED"


def test_live_activation_and_remaining_live_exit_after_mode_switch(
    engine: Engine, tmp_path: Path
) -> None:
    broker = live(engine)
    path = tmp_path / "ledger.sqlite3"
    enqueue_command(path, "live", "wrong")
    engine.control()
    assert engine.mode == Mode.SHADOW
    open_trade(engine, 1)
    assert not broker.calls
    enqueue_command(path, "live", engine.secret)
    engine.control()
    assert engine.mode == Mode.LIVE
    wrong_sender = replace(message(2, fixture(ENTRY)), sender=123)
    assert engine.ingest(wrong_sender) == "unverified LIVE signal sender"
    open_trade(engine, 3, "8180")
    broker.fill(0, 50)
    asyncio.run(engine.reconcile_once())
    enqueue_command(path, "shadow", engine.secret)
    engine.control()
    assert engine.mode == Mode.SHADOW
    assert engine.settings.live
    engine.settings = replace(
        engine.settings,
        live=replace(engine.settings.live, session_end=datetime.now(IST).time()),
    )
    assert not engine.settings.live.in_session(datetime.now(IST))
    assert close_trade(engine, 4, "8180") == "full exit requested"
    asyncio.run(engine.dispatch_once())
    assert broker.calls[1].side == Side.SELL and broker.calls[1].quantity == 50
    broker.fill(1, 50)
    asyncio.run(engine.reconcile_once())
    assert trade(engine, 1)["remaining"] == 25
    assert trade(engine, 3)["remaining"] == 0


def test_partial_live_fill_pending_exit_cancels_remainder(engine: Engine) -> None:
    broker = live(engine)
    engine.mode = Mode.LIVE
    open_trade(engine, 1)
    broker.fill(0, 25, "PART_TRADED")
    asyncio.run(engine.reconcile_once())
    assert trade(engine, 1)["remaining"] == 25
    assert close_trade(engine, 2) == "full exit requested"
    asyncio.run(engine.reconcile_once())
    assert broker.cancelled == ["1"]
    asyncio.run(engine.dispatch_once())
    assert len(broker.calls) == 1
    asyncio.run(engine.reconcile_once())
    asyncio.run(engine.dispatch_once())
    assert broker.calls[1].side == Side.SELL and broker.calls[1].quantity == 25


def test_exit_at_rate_gate_suppresses_http_submission(engine: Engine) -> None:
    broker = live(engine)
    engine.mode = Mode.LIVE
    broker.before = lambda: close_trade(engine, 2)
    open_trade(engine, 1)
    assert not broker.calls
    assert trade(engine, 1)["state"] == "CLOSED"


def test_uncertain_restart_and_rejected_entry(engine: Engine, tmp_path: Path) -> None:
    broker = live(engine)
    engine.mode = Mode.LIVE
    broker.timeout = True
    open_trade(engine, 1)
    order = engine.ledger.active()[0]
    assert order["status"] == "UNCERTAIN"
    key = order["id"]
    restarted = Engine(
        engine.settings,
        Ledger(tmp_path / "ledger.sqlite3"),
        engine.instruments,
        engine.quotes,
        broker,
        engine.secret,
    )
    try:
        restarted.recover()
        assert restarted.mode == Mode.SHADOW and not restarted.live_ready()
        asyncio.run(restarted.reconcile_once())
        assert restarted.ledger.active()[0]["id"] == key
        assert restarted.ledger.active()[0]["status"] == "OPEN"
        asyncio.run(restarted.dispatch_once())
        assert len(broker.calls) == 1
        broker.fill(0, 0, "REJECTED")
        asyncio.run(restarted.reconcile_once())
        assert trade(restarted, 1)["state"] == "NO_FILL"
    finally:
        restarted.ledger.db.close()


def test_emergency_blocks_unrelated_broker_exposure(
    engine: Engine, tmp_path: Path
) -> None:
    broker = live(engine)
    engine.mode = Mode.LIVE
    open_trade(engine, 1)
    broker.fill(0, 50)
    asyncio.run(engine.reconcile_once())
    broker.net[("12345", "MARGIN")] = 25
    asyncio.run(engine.reconcile_once())
    enqueue_command(tmp_path / "ledger.sqlite3", "emergency", engine.secret)
    engine.control()
    asyncio.run(engine.dispatch_once())
    assert engine.paused and len(broker.calls) == 1
    assert engine.ledger.active()[0]["note"] == "account reconciliation required"
    del broker.net[("12345", "MARGIN")]
    asyncio.run(engine.reconcile_once())
    asyncio.run(engine.dispatch_once())
    assert broker.calls[1].quantity == 50
    assert broker.calls[1].security_id == SECURITY


def test_same_contract_external_activity_blocks_exit_after_missed_fill(
    engine: Engine, tmp_path: Path
) -> None:
    broker = live(engine)
    engine.mode = Mode.LIVE
    broker.timeout = True
    open_trade(engine, 1)
    original = engine.ledger.active()[0]["id"]
    broker.fill(0, 50)
    broker.net[(SECURITY, "MARGIN")] += 25
    broker.orders["external"] = Snapshot("external-order", "PENDING")
    recovered = Engine(
        engine.settings,
        Ledger(tmp_path / "ledger.sqlite3"),
        engine.instruments,
        engine.quotes,
        broker,
        engine.secret,
    )
    try:
        recovered.recover()
        asyncio.run(recovered.reconcile_once())
        assert trade(recovered, 1)["remaining"] == 50
        assert recovered.ledger.one("SELECT id FROM orders WHERE id=?", (original,))
        close_trade(recovered, 2)
        asyncio.run(recovered.dispatch_once())
        assert len(broker.calls) == 1 and not broker.cancelled
        assert recovered.ledger.active()[0]["note"] == "account reconciliation required"
        assert broker.orders["external"].status == "PENDING"
    finally:
        recovered.ledger.db.close()


def test_benchmark_collects_high_resolution_stage_counts(tmp_path: Path) -> None:
    stages = asyncio.run(benchmark(tmp_path / "bench.sqlite3", 8))
    assert stages["local_receipt_to_dispatch"]["samples"] == 8
    assert stages["local_receipt_to_dispatch"]["p95"] > 0
    assert stages["exit_to_flat_observed"]["samples"] == 8
    assert stages["instrument_lookup"]["samples"] == 8
