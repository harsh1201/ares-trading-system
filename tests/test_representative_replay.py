"""Isolated representative-syntax replay using invented fixtures and a mock book."""

import asyncio
import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns
from unittest.mock import patch

import pytest
from streamlit.testing.v1 import AppTest

from ares import config
from ares.config import Policy, Settings
from ares.execution import Engine
from ares.instruments import Instruments
from ares.ledger import Ledger, utc
from ares.market_data import Quotes
from ares.models import IST, Contract, Event, Kind, Message, Quote
from ares.parsers import PARSERS, provisional
from ares.replay import SOURCE

D = Decimal
FIXTURES = (
    """⚡ #LAB-472 SIGNAL DETECTED
Time: 02-Jan-2031 09:41:09 IST
Spot: 25022.45
Trade: 25000 PE
Entry: 25022.45
SL: 25080.00
Target: T1=24930.00 | T2=24880.00
Option Entry: ₹96.40 (LTP: ₹95.65)
Option SL: ₹75.25
Option Target: T1=₹119.60 | T2=₹141.20""",
    """#LAB-472 TRADE UPDATE:
Time: 02-Jan-2031 09:47:38 IST
Spot: 24929.50
Action: Target 1 Reached! 50% model-booked (Score: 3).
Stop loss moved to entry.
Entry: 25022.45
New SL: 25022.45
Status: T1_HIT
Trigger Source: Option Premium Quote (₹120.05)""",
    """#LAB-472 TRADE UPDATE:
MOMENTUM_TEST (BEARISH)
Time: 02-Jan-2031 09:53:32 IST
Spot: 24906.90
Action: Option ATR protection activated.
Entry: 25022.45
New SL: 25022.45
Status: T1_HIT
Active Option SL: ₹101.30""",
    """#LAB-472 TRADE UPDATE:
Time: 02-Jan-2031 09:59:44 IST
Spot: 24876.25
Action: Target 2 Reached! Cumulative 80% model-booked (Score: 4). 20% Runner active.
Entry: 25022.45
New SL: 25022.45
Status: T1_HIT
Trigger Source: Option Premium Quote (₹142.05)""",
    """#LAB-472 TRADE UPDATE:
MOMENTUM_TEST (BEARISH)
Time: 02-Jan-2031 10:03:21 IST
Spot: 24911.80
Action: Option Stop Loss Hit. Final 20% Runner Closed (Score: 4 retained).
Entry: 25022.45
New SL: 25022.45
Status: CLOSED
Estimated Option Exit: ₹124.20 (₹+720.00 / lot)
Option figures are model estimates for this fixture.
Estimated Trade PnL: ₹+2472.00 (reference accounting: 6 lots).""",
)
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()


def replay_message(
    raw: str,
    event_id: int,
    at: datetime,
    *,
    source: int = SOURCE,
    observed: datetime | None = None,
    rebase: bool = True,
    historical: bool = False,
) -> Message:
    if rebase:
        local = at.astimezone(IST)
        stamp = local.strftime(f"%d-{MONTHS[local.month - 1]}-%Y %H:%M:%S IST")
        raw = re.sub(r"(?m)^Time: .+$", f"Time: {stamp}", raw)
    return Message(
        source,
        event_id,
        "fixture",
        "new",
        raw,
        at,
        observed or at,
        perf_counter_ns(),
        historical=historical,
        sender=source,
    )


def synthetic_allocation(raw: str, lot: int) -> Event:
    """Translate only the explicitly selected fixture allocations."""
    event = provisional(raw)
    if (
        event.kind != Kind.INFO
        or event.status is None
        or event.model_booked_pct is None
    ):
        return event
    lots = {("T1_HIT", 50): 5, ("T2_HIT", 80): 3}.get(
        (event.status, event.model_booked_pct)
    )
    return replace(event, kind=Kind.PARTIAL, units=lots * lot) if lots else event


def replay(
    path: Path,
    raw: tuple[str, ...],
    contract: Contract,
    lots: int,
    books: tuple[tuple[Decimal, Decimal], ...],
) -> tuple[list[tuple[str, int]], list[tuple[str, int, str]], list[float]]:
    assert lots in {1, 10}
    parser = "fixture_only_allocation" if lots == 10 else "ares_provisional"
    assert parser not in PARSERS or lots == 1
    raw = tuple(
        re.sub(r"(?i)#(?:SAMPLE|REPLAY)-[A-Z0-9-]+", "#LAB-472", item) for item in raw
    )
    results = []
    with patch.dict(
        PARSERS,
        {
            "fixture_only_allocation": lambda text: synthetic_allocation(
                text, contract.lot
            )
        },
    ):
        engine = Engine(
            Settings(
                {SOURCE: parser},
                Policy(
                    lots, contract.expiry, 0, "MARGIN", D(0), entry_buffer_inr=D("0.50")
                ),
            ),
            Ledger(path),
            Instruments([contract]),
            Quotes(3.0, 8),
            lock_shadow_expiry=True,
        )
        engine.recover()
        engine.ledger.status("runtime", "fixture replay")
        engine.ledger.status("heartbeat", utc())
        anchor = datetime.now(UTC).replace(microsecond=0)
        trade_id = f"{SOURCE}/1"
        try:
            for number, (text, (bid, ask)) in enumerate(
                zip(raw, books, strict=True), start=1
            ):
                engine.quotes.put(
                    contract.security_id,
                    Quote(
                        bid,
                        ask,
                        20 * contract.lot,
                        20 * contract.lot,
                        perf_counter_ns(),
                    ),
                )
                incoming = replay_message(text, number, anchor)
                outcome = engine.ingest(incoming)
                asyncio.run(engine.dispatch_once())
                remaining = engine.ledger.trade(trade_id)["remaining"]
                results.append((outcome, remaining))
                if lots == 10 and number in {2, 4}:
                    assert engine.ingest(incoming) == "duplicate revision"
                    assert (
                        engine.ingest(replace(incoming, message_id=number + 100))
                        == "repeated partial size requires operator review"
                    )
                    asyncio.run(engine.dispatch_once())
                    assert engine.ledger.trade(trade_id)["remaining"] == remaining
            assert engine.broker is None
            assert engine.ledger.trade(trade_id)["state"] == "CLOSED"
            assert (
                engine.ledger.db.execute(
                    "SELECT COUNT(*) FROM trades WHERE mode='LIVE'"
                ).fetchone()[0]
                == 0
            )
            fills = [
                (row["side"], row["quantity"], row["price"])
                for row in engine.ledger.all(
                    "SELECT o.side,f.quantity,f.price FROM fills f JOIN orders o ON o.id=f.order_id ORDER BY f.rowid"
                )
            ]
            timing = [
                row["ms"]
                for row in engine.ledger.all(
                    "SELECT ms FROM latency WHERE stage='local_receipt_to_dispatch' AND mode='SHADOW'"
                )
            ]
            return results, fills, timing
        finally:
            engine.ledger.db.close()


@pytest.fixture
def contract() -> Contract:
    return Contract(
        "990472",
        datetime.now(IST).date() + timedelta(days=2),
        D(25000),
        "PE",
        25,
        D("0.05"),
    )


BOOKS = tuple(
    (D(bid), D(ask))
    for bid, ask in (
        ("95.95", "96.10"),
        ("120.00", "120.10"),
        ("108.00", "108.10"),
        ("140.00", "140.15"),
        ("123.00", "123.10"),
    )
)


def test_representative_fields_do_not_turn_model_booking_into_orders() -> None:
    entry, t1, atr, t2, close = map(provisional, FIXTURES)
    assert [e.kind for e in (entry, t1, atr, t2, close)] == [
        Kind.ENTRY,
        Kind.INFO,
        Kind.STOP,
        Kind.INFO,
        Kind.EXIT,
    ]
    assert entry.signal == "LAB-472" and entry.strategy is None
    assert entry.entry == (D("25022.45"), D("25022.45"))
    assert (entry.stop, entry.option_stop) == (D("25080"), D("75.25"))
    assert (entry.option_entry, entry.option_ltp, entry.option_targets) == (
        D("96.40"),
        D("95.65"),
        (D("119.60"), D("141.20")),
    )
    assert (t1.status, t1.model_booked_pct) == ("T1_HIT", 50)
    assert (
        t2.status,
        t2.provider_status,
        t2.model_booked_pct,
        t2.model_runner_pct,
    ) == ("T2_HIT", "T1_HIT", 80, 20)
    assert (atr.stop, atr.active_option_stop) == (D("25022.45"), D("101.30"))
    assert (
        close.estimated_option_exit,
        close.estimated_trade_pnl,
        close.estimated_reference_lots,
    ) == (D("124.20"), D("2472.00"), 6)
    assert all(event.units is None for event in (entry, t1, atr, t2, close))
    malformed_estimate = provisional(FIXTURES[-1].replace("₹+2472.00", "unavailable"))
    assert (
        malformed_estimate.kind == Kind.EXIT
        and malformed_estimate.estimated_trade_pnl is None
    )


def test_entry_parses_packed_time_spot_and_trade() -> None:
    ordinary = FIXTURES[0]
    packed = ordinary.replace("\nSpot: ", " 📍 Spot: ").replace(
        "\nTrade: ", " ⚡ Trade: "
    )
    assert provisional(packed) == provisional(ordinary)
    assert provisional(packed + "\nTrade: 25050 CE").kind == Kind.UNSUPPORTED


@pytest.mark.parametrize(
    ("action", "kind"),
    [
        ("Initial option-premium SL hit. Trade Closed (Score: 6).", Kind.EXIT),
        ("Index Stop Loss Hit before T1. 100% Closed (Score: 4).", Kind.EXIT),
        ("Index Stop Loss Hit before T1. 75% Closed (Score: 4).", Kind.UNSUPPORTED),
        (
            "T1 Trailing Stop Loss Hit. Final 15% Runner Closed (Score: 4 retained).",
            Kind.EXIT,
        ),
        (
            "Trailing Stop Loss Hit at Entry. Remaining 35% Closed (Score: 6 retained).",
            Kind.EXIT,
        ),
        (
            "Trailing Stop Loss Hit at Entry. Remaining 120% Closed (Score: 6 retained).",
            Kind.UNSUPPORTED,
        ),
    ],
)
def test_observed_closure_formats_keep_estimates_as_metadata(
    action: str, kind: Kind
) -> None:
    raw = re.sub(r"(?m)^Action: .+$", f"Action: {action}", FIXTURES[-1])
    raw = re.sub(
        r"(?m)^Estimated Trade PnL: .+$",
        "Estimated Trade PnL: ₹-765.25 (reference accounting; 9 lots). "
        "Spot break-even does not guarantee option break-even.",
        raw,
    )
    event = provisional(raw)
    assert (event.kind, event.signal, event.units) == (kind, "LAB-472", None)
    assert (event.estimated_trade_pnl, event.estimated_reference_lots) == (
        D("-765.25"),
        9,
    )


def test_t2_reached_status_remains_informational() -> None:
    raw = FIXTURES[3].replace("Status: T1_HIT", "Status: T2_REACHED")
    event = provisional(raw)
    assert (event.kind, event.status, event.provider_status) == (
        Kind.INFO,
        "T2_HIT",
        "T2_REACHED",
    )
    assert event.units is None
    assert (
        provisional(raw.replace("Target 2 Reached!", "Target 1 Reached!")).kind
        == Kind.UNSUPPORTED
    )


def test_t2_option_stop_is_provider_metadata() -> None:
    raw = FIXTURES[3].replace("Status: T1_HIT", "Status: T2_REACHED")
    raw += "\nOption SL: ₹103.45 (Moved to T1; ATR above)"
    event = provisional(raw)
    assert (event.kind, event.status, event.option_stop) == (
        Kind.INFO,
        "T2_HIT",
        D("103.45"),
    )
    assert event.active_option_stop is None and event.units is None
    assert provisional(raw.replace("103.45", "unknown")).kind == Kind.UNSUPPORTED
    assert provisional(raw.replace("T2_REACHED", "T1_HIT")).kind == Kind.UNSUPPORTED


@pytest.mark.parametrize("lots", (1, 10))
def test_shadow_lifecycle(tmp_path: Path, contract: Contract, lots: int) -> None:
    results, fills, timing = replay(
        tmp_path / "replay.sqlite3", FIXTURES, contract, lots, BOOKS
    )
    expected = [25, 25, 25, 25, 0] if lots == 1 else [250, 125, 125, 50, 0]
    assert [qty for _, qty in results] == expected
    assert [side for side, _, _ in fills] == [
        "BUY",
        *(["SELL"] if lots == 1 else ["SELL"] * 3),
    ]
    assert [qty for _, qty, _ in fills] == (
        [25, 25] if lots == 1 else [250, 125, 75, 50]
    )
    assert [D(price) for _, _, price in fills] == (
        [D("96.10"), D("123.00")]
        if lots == 1
        else [D("96.10"), D("120"), D("140"), D("123")]
    )
    assert len(timing) == 1 and timing[0] > 0


def test_replay_safety_and_out_of_order_ownership(
    tmp_path: Path, contract: Contract
) -> None:
    ledger = Ledger(tmp_path / "decisions.sqlite3")
    try:
        settings = Settings(
            {SOURCE: "ares_provisional", SOURCE - 1: "ares_provisional"},
            Policy(1, contract.expiry, 0, "MARGIN", D(0)),
        )
        engine = Engine(settings, ledger, Instruments([contract]), Quotes(3.0, 4))
        now = datetime.now(UTC).replace(microsecond=0)
        entry, t1, _, _, final = FIXTURES
        for number, marker in enumerate(("sample-472", "REPLAY-472"), start=1):
            marked = replay_message(entry.replace("LAB-472", marker), number, now)
            assert engine.ingest(marked) == "sample or replay signal; audit only"
        assert (
            engine.ingest(replay_message(entry, 3, now, historical=True))
            == "historical; audit only"
        )
        delayed = replay_message(entry, 4, now - timedelta(seconds=90), observed=now)
        assert engine.ingest(delayed) == "edited or stale entry"
        mismatched = replace(
            replay_message(entry, 5, now - timedelta(seconds=90)),
            sent_at=now,
            observed_at=now,
        )
        assert engine.ingest(mismatched) == "provider and Telegram timestamps disagree"
        assert (
            engine.ingest(replay_message(final, 8, now))
            == "update has no unique active trade"
        )
        assert (
            engine.ingest(replay_message(entry, 7, now))
            == "closure already observed before entry delivery"
        )
        assert ledger.db.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0
        next_trade = entry.replace("LAB-472", "LAB-473")
        assert engine.ingest(replay_message(next_trade, 9, now)) == "entry prepared"
        assert (
            engine.ingest(
                replay_message(
                    final.replace("LAB-472", "LAB-473"), 10, now, source=SOURCE - 1
                )
            )
            == "update has no unique active trade"
        )
        assert (
            engine.ingest(replay_message(t1.replace("LAB-472", "LAB-473"), 6, now))
            == "update precedes entry"
        )
        assert engine.ingest(replay_message(next_trade, 9, now)) == "duplicate revision"
        assert len(ledger.active()) == 1 and ledger.active()[0]["side"] == "BUY"
        assert (
            ledger.db.execute("SELECT COUNT(*) FROM fills").fetchone()[0] == 0
            and engine.broker is None
        )
    finally:
        ledger.db.close()


def test_dashboard_renders_replay_ledger(
    tmp_path: Path, contract: Contract, monkeypatch
) -> None:
    script = config.ROOT / "src/ares/dashboard.py"
    replay(tmp_path / "data/demo.sqlite3", FIXTURES, contract, 1, BOOKS)
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(config, "PRIVATE", tmp_path / "data/private")
    monkeypatch.setenv("ARES_DASHBOARD_DEMO", "1")
    monkeypatch.delenv("ARES_CONNECTED_SHADOW", raising=False)
    app = AppTest.from_file(str(script)).run()
    assert not app.exception
    html = " ".join(item.proto.body for item in app.get("html"))
    assert "FIXTURE REPLAY" in html and "Closed trades" in html
    assert "+₹672.50" in html and "#LAB-472" in html
    assert "Receipt → simulated full fill" in html
