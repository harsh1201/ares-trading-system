import asyncio
import json
from collections.abc import Iterator
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from test_independent_shadow import (
    CONTRACT,
    NOW,
    TRADE,
    Clock,
    book,
    ingest,
    make_engine,
)
from test_representative_replay import FIXTURES

from ares.broker import BrokerError, Dhan
from ares.execution import Engine
from ares.super_orders import Leg, SuperOrderJournal, payload


@pytest.fixture(name="engine")
def super_engine(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    target = make_engine(tmp_path / "independent.sqlite3")
    try:
        yield target
    finally:
        target.ledger.db.close()


def prepare(
    engine: Engine,
) -> tuple[SuperOrderJournal, str, dict[str, str | int | float]]:
    engine.market_state(True)
    book(engine, "95.95", "96.10", 65)
    assert ingest(engine, FIXTURES[0], 1) == "entry prepared"
    order = engine.ledger.active()[0]
    ticket, why = engine.gate(order)
    assert ticket, why
    quote = engine.quotes.get(CONTRACT.security_id)
    assert quote
    policy = engine.settings.shadow
    assert policy.entry_buffer_inr is not None
    trade = engine.ledger.trade(TRADE)
    data = payload(
        ticket,
        CONTRACT,
        quote,
        Decimal(trade["option_sl"]),
        Decimal(trade["option_t1"]),
        policy.entry_buffer_inr,
        3,
    )
    assert data == {
        "correlationId": order["id"],
        "transactionType": "BUY",
        "exchangeSegment": "NSE_FNO",
        "productType": "INTRADAY",
        "orderType": "LIMIT",
        "securityId": CONTRACT.security_id,
        "quantity": 65,
        "price": 96.60,
        "targetPrice": 119.60,
        "stopLossPrice": 75.25,
        "trailingJump": 0,
    }
    assert engine.broker is None
    journal = SuperOrderJournal(engine.ledger)
    assert journal.begin(ticket.correlation)
    return journal, ticket.correlation, data


def legs(filled: int = 65) -> tuple[Leg, Leg, Leg]:
    return (
        Leg(
            "ENTRY_LEG",
            "parent",
            "TRADED" if filled == 65 else "PART_TRADED",
            65,
            filled,
        ),
        Leg("TARGET_LEG", "target", "OPEN", filled, 0),
        Leg("STOP_LOSS_LEG", "stop", "OPEN", filled, 0),
    )


def test_super_order_quantity_uses_configured_lot_multiple(engine: Engine) -> None:
    prepare(engine)
    book(engine, "95.95", "96.10", 130)
    ticket, _ = engine.gate(engine.ledger.active()[0])
    quote = engine.quotes.get(CONTRACT.security_id)
    assert ticket and quote
    doubled = replace(ticket, quantity=130)
    assert (
        payload(
            doubled,
            CONTRACT,
            quote,
            Decimal("75.25"),
            Decimal("119.60"),
            Decimal("0.50"),
            3,
            lots=2,
        )["quantity"]
        == 130
    )
    with pytest.raises(ValueError):
        payload(
            doubled,
            CONTRACT,
            quote,
            Decimal("75.25"),
            Decimal("119.60"),
            Decimal("0.50"),
            3,
        )


@pytest.mark.parametrize(
    ("trigger", "bid", "ask"),
    [("option T1", "119.60", "119.70"), ("option SL", "75.25", "75.30")],
)
def test_managed_simulation_and_linked_oco(
    engine: Engine, trigger: str, bid: str, ask: str
) -> None:
    journal, key, _ = prepare(engine)
    snapshot = legs()
    journal.reconcile(key, snapshot)
    assert journal.protection(key) == ("protected", 65)
    asyncio.run(engine.dispatch_once())
    book(engine, bid, ask)
    # Competing closure is informational after the price trigger is queued.
    ingest(engine, FIXTURES[-1], 2)
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["exit_trigger"] == trigger
    assert engine.ledger.trade(TRADE)["sold"] == 65
    winner = 1 if trigger == "option T1" else 2
    confirmed = tuple(
        snapshot[i]
        if i == 0
        else replace(snapshot[i], status="TRADED", filled=65)
        if i == winner
        else replace(snapshot[i], status="CANCELLED")
        for i in range(3)
    )
    journal.reconcile(key, confirmed)
    journal.reconcile(key, confirmed)
    assert journal.protection(key) == ("flat", 0)
    with pytest.raises(ValueError, match="owned quantities"):
        journal.reconcile(
            key,
            (
                snapshot[0],
                replace(snapshot[1], status="TRADED", filled=65),
                replace(snapshot[2], status="TRADED", filled=65),
            ),
        )
    assert journal.protection(key) == ("flat", 0)
    assert journal.reserve_early_exit(key, isolated_ownership=True) == 0
    assert len(engine.ledger.all("SELECT id FROM orders WHERE side='SELL'")) == 1


def test_partial_fill_recovery_and_early_exit_gate(
    engine: Engine, tmp_path: Path
) -> None:
    journal, key, _ = prepare(engine)
    assert journal.protection(key) == ("uncertain", 0)
    recovered = make_engine(tmp_path / "independent.sqlite3")
    try:
        restored = SuperOrderJournal(recovered.ledger)
        assert not restored.begin(key)
        parent, target, stop = legs(25)
        restored.reconcile(key, (parent, target, stop))
        assert restored.protection(key) == ("protected", 25)
        assert restored.reserve_early_exit(key, isolated_ownership=True) == 0
        rejected = replace(stop, status="REJECTED")
        restored.reconcile(key, (parent, target, rejected))
        assert restored.protection(key) == ("unprotected", 25)
        assert restored.reserve_early_exit(key, isolated_ownership=True) == 0
        with pytest.raises(ValueError, match="regressed"):
            restored.reconcile(
                key, (parent, replace(target, broker_id="external"), rejected)
            )
        restored.reconcile(
            key,
            (
                replace(parent, status="CANCELLED"),
                replace(target, status="CANCELLED"),
                rejected,
            ),
        )
        assert restored.reserve_early_exit(key, isolated_ownership=False) == 0
        assert restored.reserve_early_exit(key, isolated_ownership=True) == 25
        assert (
            SuperOrderJournal(recovered.ledger).reserve_early_exit(
                key, isolated_ownership=True
            )
            == 0
        )
    finally:
        recovered.ledger.db.close()


@pytest.mark.parametrize("trigger", ["telegram", "intraday square-off"])
def test_managed_early_close_simulates_only_after_native_cancellation_evidence(
    engine: Engine, trigger: str
) -> None:
    journal, key, _ = prepare(engine)
    snapshot = legs()
    journal.reconcile(key, snapshot)
    asyncio.run(engine.dispatch_once())
    assert journal.reserve_early_exit(key, isolated_ownership=True) == 0
    journal.reconcile(
        key,
        (
            snapshot[0],
            replace(snapshot[1], status="CANCELLED"),
            replace(snapshot[2], status="CANCELLED"),
        ),
    )
    assert journal.reserve_early_exit(key, isolated_ownership=True) == 65
    if trigger == "telegram":
        assert ingest(engine, FIXTURES[-1], 2) == "full exit requested"
    else:
        engine.intraday_tick(NOW.replace(hour=15, minute=10))
    asyncio.run(engine.dispatch_once())
    asyncio.run(engine.dispatch_once())
    assert engine.ledger.trade(TRADE)["exit_trigger"] == trigger
    assert engine.ledger.trade(TRADE)["sold"] == 65
    assert len(engine.ledger.all("SELECT id FROM orders WHERE side='SELL'")) == 1


def test_mock_super_order_submission_timeout_keeps_original_attempt(
    engine: Engine,
) -> None:
    journal, key, data = prepare(engine)
    attempts = []

    def timeout(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST" and request.url.path == "/v2/super/orders"
        assert json.loads(request.content) == data
        attempts.append(request)
        raise httpx.ReadTimeout("mock acknowledgement lost", request=request)

    async def check() -> None:
        broker = Dhan("mock-account", "mock-token", 1000, httpx.MockTransport(timeout))
        try:
            with pytest.raises(BrokerError):
                await broker.request("POST", "super/orders", data)
        finally:
            await broker.http.aclose()

    asyncio.run(check())
    assert len(attempts) == 1 and not journal.begin(key)
    assert journal.protection(key) == ("uncertain", 0)
