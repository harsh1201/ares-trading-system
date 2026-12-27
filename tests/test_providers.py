import sqlite3
from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal as D
from time import perf_counter_ns

import pytest
from test_independent_shadow import make_engine

from ares.dashboard import paper_table, realized_fills, simulation_rows
from ares.instruments import Instruments
from ares.ledger import Ledger
from ares.models import IST, Contract, Message, Mode, Quote
from ares.providers import JITU, Research, classify, configure, normalize

NOW = datetime(2026, 12, 22, 10, tzinfo=IST)
PLAN = "BUY NIFTY PE 25550 EXPIRY 2026-12-29 Entry: 120 Target: 135 Stop Loss: 112"
WINDOW = ("2026-12-21", "2026-12-23")


def msg(mid, text=PLAN, parent=None, **changes):
    return replace(
        Message(
            JITU,
            mid,
            "new",
            "new",
            text,
            NOW,
            NOW,
            perf_counter_ns(),
            sender=JITU,
            reply_to=parent,
        ),
        **changes,
    )


def book(bid=119, ask=120, qty=500):
    return Quote(D(bid), D(ask), qty, qty, perf_counter_ns())


@pytest.fixture
def engine(tmp_path, monkeypatch):
    e = make_engine(tmp_path / "fixture.db")
    monkeypatch.setattr(e, "current_time", lambda: NOW)
    e.mode = Mode.LIVE
    e.research.nifty = Instruments(
        [Contract("777", date(2026, 12, 29), D(25550), "PE", 65, D(".05"))]
    )
    yield e
    e.ledger.db.close()


@pytest.mark.parametrize(
    "text,kind",
    [
        (
            "25500 call me 9:54 ki candle close hone ke baad green candle banne par call side entry with 8 points sl",
            "conditional",
        ),
        ("Active it 130", "activate"),
        ("Inactive this", "cancel"),
        ("325→350 book partially", "partial"),
        ("Risky free kar lena", "stop"),
        ("519🔥, 100+points", "information"),
        ("VIP join BUY NIFTY CE", "information"),
        ("Done for Day", "information"),
        ("Trade ❌", "information"),
        ("SL TO 118", "stop"),
    ],
)
def test_historical(text, kind):
    assert classify(normalize(text)) == kind


def test_missing_expiry_needs_eligible_chain(engine):
    assert (
        engine.ingest(
            msg(
                3369,
                "📊 F&O | ⚡ INTRADAY 🟢 BUY NIFTY PE 25550 💰 Entry: ₹120 🎯 Target: 135 🛑 Stop Loss: 112 Rejection",
            )
        )
        == "no eligible expiry in verified master"
    )
    assert "candle timeframe" in engine.ingest(
        msg(3342, "25500 call me candle close with 8 points sl")
    )
    assert not engine.research.wanted


def test_lifecycle(engine):
    db = engine.ledger
    assert engine.ingest(msg(1, PLAN + " rejection")) == "awaiting confirmation"
    engine.ingest(msg(2, "ready", 1))
    assert engine.ingest(msg(3, "ACTIVATE", 2)) == "awaiting book"
    assert engine.ingest(msg(3, "ACTIVATE", 2)) == "duplicate revision"

    def tick(q):
        engine.research.tick("NSE_FNO", "777", q, NOW, False)

    tick(book(qty=10))
    assert not simulation_rows(db.db, WINDOW, active=True)
    tick(book())
    assert simulation_rows(db.db, WINDOW, active=True)[0]["units"] == 65
    assert engine.ingest(msg(4, "SL TO 118", 3)) == "stop tightened"
    engine.ingest(msg(1, "", operation="delete", revision="delete"))
    assert engine.ingest(msg(5, "book partially", 4)).startswith("unspecified")
    assert not db.all("SELECT * FROM orders")
    assert not db.active()
    configure(db, "provider:jitu:on:fixed:3")
    tick(book(135, 136))
    rows = simulation_rows(db.db, WINDOW)
    assert rows[0]["gross"] == 975 and paper_table(rows)[0][1][0] == "Trade With Jitu"
    assert not realized_fills(db.db, "LIVE", WINDOW)
    assert not realized_fills(db.db, "SHADOW", WINDOW)
    assert not engine.research.wanted


def test_recovery_and_history(engine):
    for kw in [
        dict(historical=True),
        dict(recovered=True),
        dict(operation="edit"),
        dict(sender=777),
        dict(sent_at=NOW - timedelta(seconds=60)),
        dict(content_protected=True),
    ]:
        engine.ingest(msg(len(engine.ledger.all("SELECT * FROM messages")) + 1, **kw))
    assert not engine.research.wanted
    for mid, parent in [(33, 32), (32, 31), (31, None)]:
        engine.ingest(msg(mid, "price", parent, historical=True))
    assert (
        engine.ledger.one("SELECT root FROM provider_threads WHERE message=33")[0] == 31
    )
    engine.ingest(msg(44, PLAN + " WAIT"))
    engine.ingest(msg(45, "Inactive this", 44))
    assert engine.ingest(msg(46, "ACTIVATE", 44)) == "no pending confirmation"


def test_sensex_restart(engine, tmp_path):
    path = tmp_path / "s.csv"
    path.write_text(
        "EXCH_ID,SEGMENT,INSTRUMENT,UNDERLYING_SYMBOL,SM_EXPIRY_DATE,SECURITY_ID,STRIKE_PRICE,OPTION_TYPE,LOT_SIZE,TICK_SIZE\nBSE,D,OPTIDX,SENSEX,2026-12-24,777,82600,CE,20,5\n"
    )
    db = engine.ledger
    cfg = engine.settings
    assert configure(db, "provider:jitu:on:capital:10000") == "applied"
    assert configure(db, "provider:jitu:live:fixed:2") != "applied"
    db.db.close()
    db = Ledger(tmp_path / "fixture.db")
    try:
        r = Research(db, cfg, engine.instruments, path)
        assert db.setting("jitu_style") == "capital"
        assert (
            r.ingest(
                msg(
                    2,
                    PLAN.replace("NIFTY PE 25550", "SENSEX CE 82600").replace(
                        "12-29", "12-24"
                    ),
                ),
                False,
                NOW,
            )
            == "awaiting book"
        )
        r.tick("NSE_FNO", "777", book(), NOW, False)
        assert not simulation_rows(db.db, WINDOW, active=True)
        r.tick("BSE_FNO", "777", book(), NOW, False)
        r = Research(db, cfg, engine.instruments, path)
        assert r.wanted == {("BSE_FNO", "777")}
        assert simulation_rows(db.db, WINDOW, active=True)[0]["units"] == 40
        r.tick("BSE_FNO", "777", book(110, 111), NOW, False)
        assert simulation_rows(db.db, WINDOW)[0]["gross"] == -400
    finally:
        db.db.close()


def test_atomic_exclusion(engine):
    db = engine.ledger

    def insert(key, source, account="A"):
        db.write(
            """INSERT INTO trades(id,source,message,strategy,bias,day,security,expiry,lot,tick,mode,product,requested,buffer_ticks,fee,opened_at,account_scope)
        VALUES(?,?,?,'test','test','2026-12-22','777','2026-12-29',65,'0.05','LIVE','INTRADAY',65,0,'0','now',?)""",
            (str(key), source, key, account),
        )

    with db.db:
        insert(1, 11)
        with pytest.raises(sqlite3.IntegrityError):
            insert(2, 12)
        insert(3, 12, "B")
        db.write("UPDATE trades SET state='CLOSED'")
        db.write(
            "INSERT INTO orders(id,trade,side,quantity,status,created_at) VALUES('a','1','BUY',65,'UNCERTAIN','now')"
        )
        with pytest.raises(sqlite3.IntegrityError):
            insert(4, 12)
        with pytest.raises(sqlite3.IntegrityError):
            insert(5, JITU, "C")


def test_provider_pause_failure(engine, monkeypatch):
    configure(engine.ledger, "provider:jitu:off:fixed:1")
    assert engine.ingest(msg(1)) == "admissions paused"
    assert not engine.paused
    monkeypatch.setattr(engine.research, "ingest", lambda *args: 1 / 0)
    assert engine.ingest(msg(2)) == "research ingestion failed"
    assert not engine.ledger.active()


def test_limit_timeout_and_pause(engine):
    assert engine.ingest(msg(7)) == "awaiting book"
    engine.research.expire(NOW + timedelta(seconds=30), False)
    assert not engine.research.wanted
    assert engine.ledger.one("SELECT state FROM simulations")[0] == "BLOCKED"
    assert engine.ingest(msg(8, PLAN + " WAIT")) == "awaiting confirmation"
    engine.research.expire(NOW, True)
    assert not engine.research.pending


def test_capital_command_fail_closed(engine):
    from ares.ledger import enqueue_command

    db = engine.ledger
    path = db.one("PRAGMA database_list")["file"]
    from pathlib import Path

    engine.secret = "fixture"
    for secret in ("", "fixture"):
        enqueue_command(Path(path), "provider:span:on:capital:10000", secret)
        engine.control()
        assert bool(db.setting("span_capital")) == bool(secret)
    assert engine.ingest(msg(2)) == "awaiting book"
    engine.research.tick("NSE_FNO", "777", book(), NOW, False)
    assert simulation_rows(db.db, WINDOW, active=True)[0]["units"] == 65
    engine.emergency()
    assert engine.paused
    engine.research.tick("NSE_FNO", "777", book(), NOW, True)
    assert simulation_rows(db.db, WINDOW)[0]["reason"] == "emergency"


def test_edited_before_original(engine):
    assert "audit" in engine.ingest(msg(99, operation="edit", revision="edit"))
    assert "audit" in engine.ingest(msg(99))
    assert not engine.research.wanted


def test_segment_feed_isolation(engine, monkeypatch):
    import asyncio
    import json

    from ares.market_stream import (
        DEPTH,
        FULL_DEPTH_OFFSET,
        FULL_SIZE,
        HEADER,
        TRADE_TIME,
        stream_session,
    )

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.astimezone(tz)

    monkeypatch.setattr("ares.market_stream.datetime", Clock)
    engine.research.sensex = engine.research.nifty
    assert engine.ingest(msg(1, PLAN.replace("NIFTY", "SENSEX"))) == "awaiting book"

    class Socket:
        def __init__(self):
            self.sent = asyncio.Event()
            self.segments = iter([2, 8])

        async def send(self, message):
            packet = json.loads(message)
            assert packet["InstrumentList"] == [
                {"ExchangeSegment": "BSE_FNO", "SecurityId": "777"}
            ]
            self.sent.set()

        async def recv(self):
            await self.sent.wait()
            seg = next(self.segments, None)
            if seg is None:
                raise ConnectionError("fixture end")
            assert not simulation_rows(engine.ledger.db, WINDOW, active=True)
            raw = bytearray(FULL_SIZE)
            HEADER.pack_into(raw, 0, 8, FULL_SIZE, seg, 777)
            TRADE_TIME.pack_into(raw, 14, int(NOW.timestamp()))
            DEPTH.pack_into(raw, FULL_DEPTH_OFFSET, 100, 100, 1, 1, 119, 120)
            return bytes(raw)

    async def run():
        with pytest.raises(ConnectionError, match="fixture end"):
            await asyncio.wait_for(stream_session(Socket(), engine), 2)

    asyncio.run(run())
    assert len(simulation_rows(engine.ledger.db, WINDOW, active=True)) == 1
    assert engine.quotes.get("777") is None


def test_persisted_messages(engine):
    db = engine.ledger
    db.retain_revisions = True
    engine.ingest(msg(1))
    engine.ingest(msg(1, "changed", operation="edit", revision="edit"))
    db.redact_message(JITU, 1)
    engine.ingest(msg(1, "", operation="delete", revision="delete"))
    rows = db.all("SELECT raw FROM messages ORDER BY id")
    assert [r["raw"] for r in rows] == [PLAN, "changed", ""]
    assert not engine.research.wanted
    assert not db.all("SELECT * FROM orders")


def test_freshness_and_duplicate_exit(engine):
    assert engine.ingest(msg(1)) == "awaiting book"
    engine.research.tick("NSE_FNO", "777", book(), NOW, False)
    engine.ingest(msg(2, "EXIT", 1))
    engine.research.tick("NSE_FNO", "777", book(128, 129, 1), NOW, False)
    assert not simulation_rows(engine.ledger.db, WINDOW)
    engine.research.tick("NSE_FNO", "777", book(127, 128), NOW, False)
    engine.ingest(msg(3, "EXIT", 1))
    assert len(simulation_rows(engine.ledger.db, WINDOW)) == 1
    assert not engine.ledger.all("SELECT * FROM orders")


def test_revised_price_and_snapshot(engine):
    engine.ingest(msg(1, PLAN + " WAIT"))
    assert engine.ingest(msg(2, "Active it 130", 1)) == "ambiguous or revised entry"
    assert engine.ingest(msg(3, "Activate", 1)) == "no pending confirmation"
    assert engine.ingest(msg(4)) == "awaiting book"
    configure(engine.ledger, "provider:jitu:on:fixed:2")
    engine.research.tick("NSE_FNO", "777", book(), NOW, False)
    assert simulation_rows(engine.ledger.db, WINDOW, active=True)[0]["units"] == 65


@pytest.mark.parametrize(
    "mid,symbol,side,strike,entry,target,stop,expiry,lot,security,final",
    [
        (3369, "NIFTY", "PE", 25550, 120, 135, 112, "2026-12-22", 65, "58601", "WAIT"),
        (
            3375,
            "NIFTY",
            "PE",
            25400,
            140,
            155,
            132,
            "2026-12-22",
            65,
            "58563",
            "BLOCKED",
        ),
        (
            3379,
            "NIFTY",
            "PE",
            25500,
            130,
            145,
            122,
            "2026-12-22",
            65,
            "58589",
            "CANCELLED",
        ),
        (
            3386,
            "SENSEX",
            "CE",
            82600,
            408,
            450,
            390,
            "2026-12-24",
            20,
            "824991",
            "CANCELLED",
        ),
    ],
)
def test_structured_jitu_thread(
    engine, mid, symbol, side, strike, entry, target, stop, expiry, lot, security, final
):
    contract = Contract(
        security, date.fromisoformat(expiry), D(strike), side, lot, D(".05")
    )
    chain = Instruments(
        [
            contract,
            replace(contract, security_id="999", option="PE" if side == "CE" else "CE"),
        ]
    )
    if symbol == "NIFTY":
        engine.research.nifty = chain
    else:
        engine.research.sensex = chain
    suffix = "Rejection" if symbol == "NIFTY" else "📝 Rationale: rejection"
    text = f"📊 F&O | ⚡ INTRADAY\n🟢 BUY {symbol} {side} {strike}\n💰 Entry: ₹{entry}\n🎯 Target: ₹{target}\n🛑 Stop Loss: ₹{stop}\n{suffix}"
    assert engine.ingest(msg(mid, text)).startswith("awaiting confirmation")
    if mid == 3369:
        for i, price in enumerate(("122", "125", "130", "135"), 1):
            engine.ingest(msg(mid + i, price, mid))
    elif mid == 3375:
        engine.ingest(msg(3377, "Active it 130", mid))
        engine.ingest(msg(3378, "Trade ❌", 3377))
    else:
        engine.ingest(msg(mid + 1, "Wait for Rejection green candle close", mid))
        engine.ingest(msg(mid + 2, "Inactive this", mid))
    row = engine.ledger.one("SELECT * FROM simulations")
    assert row is not None
    assert (row["state"], row["security"], row["expiry"], row["lot"]) == (
        final,
        security,
        expiry,
        lot,
    )
    original = engine.ledger.one("SELECT outcome FROM messages WHERE message=?", (mid,))
    assert (
        original and f"assumed nearest {symbol} expiry {expiry}" in original["outcome"]
    )
    assert not engine.research.wanted and not engine.ledger.all("SELECT * FROM orders")


def test_inferred_activation_and_explicit_precedence(engine):
    front = Contract("1", NOW.date(), D(25550), "PE", 65, D(".05"))
    engine.research.nifty = Instruments(
        [
            front,
            replace(front, security_id="2", option="CE"),
            *engine.research.nifty.by_id.values(),
        ]
    )
    text = PLAN.replace(" EXPIRY 2026-12-29", "")
    assert "assumed nearest" in engine.ingest(msg(1, text + " REJECTION"))
    assert engine.ingest(msg(2, "Activate", 1)) == "awaiting book"
    engine.research.tick("NSE_FNO", "1", book(), NOW, False)
    assert simulation_rows(engine.ledger.db, WINDOW, active=True)[0]["units"] == 65
    assert engine.ingest(msg(3, PLAN)) == "awaiting book"
    assert ("NSE_FNO", "777") in engine.research.wanted
    assert engine.ingest(msg(4, PLAN.replace("12-29", "12-99"))) == "invalid expiry"
    assert not engine.ledger.all("SELECT * FROM orders")


def test_missing_front_strike_does_not_select_later_contract(engine):
    front = Contract("1", NOW.date(), D(25500), "PE", 65, D(".05"))
    engine.research.nifty = Instruments(
        [
            front,
            replace(front, security_id="2", option="CE"),
            *engine.research.nifty.by_id.values(),
        ]
    )
    assert (
        engine.ingest(msg(1, PLAN.replace(" EXPIRY 2026-12-29", "")))
        == "contract absent from verified master"
    )
    assert not engine.research.wanted
