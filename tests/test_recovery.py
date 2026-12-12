"""Regressions for restart, quote capacity, and last-moment dispatch ordering."""

import asyncio
from dataclasses import replace
from pathlib import Path

from test_execution import live

from ares.execution import Engine
from ares.ledger import Ledger
from ares.models import Mode, Side
from ares.replay import (
    ENTRY,
    EXIT,
    SECURITY,
    SOURCE,
    demo_engine,
    fixture,
    message,
    seed_quote,
)


def start(path: Path) -> Engine:
    engine = demo_engine(path)
    engine.recover()
    seed_quote(engine)
    return engine


def test_shadow_exit_intent_survives_interrupted_simulation(tmp_path: Path) -> None:
    path = tmp_path / "state.sqlite3"
    engine = start(path)
    engine.ingest(message(1, fixture(ENTRY)))
    asyncio.run(engine.dispatch_once())
    engine.ingest(message(2, fixture(EXIT)))
    engine.prepare_exits()
    order = engine.ledger.active()[0]
    ticket, _ = engine.gate(order)
    assert ticket is not None and engine.mark_dispatch(order, ticket)
    engine.ledger.db.close()
    resumed = Engine(engine.settings, Ledger(path), engine.instruments, engine.quotes)
    try:
        resumed.recover()
        assert resumed.ledger.active()[0]["status"] == "PREPARED"
        asyncio.run(resumed.dispatch_once())
        assert resumed.ledger.trade(f"{SOURCE}/1")["state"] == "CLOSED"
        assert not resumed.ledger.active()
    finally:
        resumed.ledger.db.close()


def test_shadow_book_is_consumed_once_per_level(tmp_path: Path) -> None:
    engine = start(tmp_path / "state.sqlite3")
    try:
        quote = engine.quotes.get(SECURITY)
        assert quote is not None
        engine.quotes.put(SECURITY, replace(quote, ask_qty=25))
        engine.ingest(message(1, fixture(ENTRY)))
        engine.ingest(message(2, fixture(ENTRY).replace("0803", "8180")))
        asyncio.run(engine.dispatch_once())
        asyncio.run(engine.dispatch_once())
        assert engine.ledger.trade(f"{SOURCE}/1")["bought"] == 25
        assert engine.ledger.trade(f"{SOURCE}/2")["bought"] == 0
        seed_quote(engine)
        asyncio.run(engine.dispatch_once())
        assert engine.ledger.trade(f"{SOURCE}/2")["bought"] == 25
    finally:
        engine.ledger.db.close()


def test_exit_overtakes_waiting_live_entry(tmp_path: Path) -> None:
    engine = start(tmp_path / "state.sqlite3")
    try:
        broker = live(engine)
        engine.mode = Mode.LIVE
        engine.ingest(message(1, fixture(ENTRY)))
        asyncio.run(engine.dispatch_once())
        assert (
            engine.ingest(message(2, fixture(ENTRY).replace("0803", "8180")))
            == "entry prepared"
        )
        asyncio.run(engine.dispatch_once())
        assert len(broker.calls) == 1
        broker.fill(0, 50)
        asyncio.run(engine.reconcile_once())
        broker.before = lambda: engine.ingest(message(3, fixture(EXIT)))
        asyncio.run(engine.dispatch_once())
        assert len(broker.calls) == 1
        broker.before = None
        asyncio.run(engine.dispatch_once())
        assert broker.calls[1].side == Side.SELL
        assert engine.ledger.trade(f"{SOURCE}/2")["bought"] == 0
    finally:
        engine.ledger.db.close()
