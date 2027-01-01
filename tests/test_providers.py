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
        ("Risky free kar lena", "breakeven"),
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
    assert "unsupported" in engine.ingest(
        msg(3342, "25500 call me candle close with 8 points sl")
    )
    assert not engine.research.wanted


def test_lifecycle(engine):
    db = engine.ledger
    assert engine.ingest(msg(1, PLAN + " WAIT")) == "awaiting confirmation"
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
    assert engine.ingest(msg(5, "book partially", 4)) == "one lot; no partial booking"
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
    assert bool(engine.research.wanted) == (final == "WAIT")
    assert not engine.ledger.all("SELECT * FROM orders")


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
    assert "assumed nearest" in engine.ingest(msg(1, text + " WAIT"))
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


TIMED_PUT = "82900 put me ready rahna 10:04 ki candle close ke baad green candle banne par with 15 points sl"


def premium(engine, minute, sec, ltp, ask, *, sensex=False, quantity=500):
    now = NOW.replace(minute=minute, second=sec)
    engine.research.tick(
        "BSE_FNO" if sensex else "NSE_FNO",
        "777",
        replace(book(ask - 1, ask, quantity), ltp=D(ltp)),
        now,
        False,
        int(now.timestamp()),
    )


def bar(engine, minute, opening, low, close, *, sensex=False):
    for sec, price in [(0, opening), (20, low), (40, close), (59, close)]:
        premium(engine, minute, sec, price, price + 1, sensex=sensex)


def test_candle_above_and_fresh_ask(engine):
    assert "green" in engine.ingest(msg(1, PLAN + " REJECTION"))
    assert "green" in engine.ingest(msg(2, "ACTIVATE", 1))
    bar(engine, 0, 118, 118, 120)
    bar(engine, 1, 122, 119, 118)
    bar(engine, 2, 121, 121, 122)
    assert not simulation_rows(engine.ledger.db, WINDOW, active=True)
    premium(engine, 3, 0, 122, 123)
    row = simulation_rows(engine.ledger.db, WINDOW, active=True)[0]
    assert (row["buy"], row["stop"], row["target"]) == ("123", "112", "135")
    engine.ingest(msg(3, "₹150", 1))
    engine.ingest(msg(4, "Book partially", 1))
    engine.research.tick(
        "NSE_FNO", "777", book(125, 126), NOW.replace(hour=15, minute=10), False
    )
    closed = simulation_rows(engine.ledger.db, WINDOW)[0]
    assert closed["reason"] == "intraday square-off" and closed["gross"] == 130
    assert not engine.ledger.all("SELECT * FROM orders")


def sensex_chain(engine):
    front = Contract("777", date(2026, 12, 24), D(82900), "PE", 20, D(".05"))
    engine.research.sensex = Instruments(
        [front, replace(front, security_id="888", option="CE")]
    )


def test_timed_premium_context_relative_stop_and_trail(engine):
    sensex_chain(engine)

    engine.ingest(msg(11, "Aaj Sensex ki Expiry h Hero Zero ke liye Ready ho?"))
    outcome = engine.ingest(msg(12, TIMED_PUT))
    assert "assumed SENSEX from #11" in outcome and "trail" in outcome
    assert "2026-12-24" in outcome
    bar(engine, 4, 400, 399, 404, sensex=True)
    bar(engine, 5, 406, 405, 411, sensex=True)
    assert not simulation_rows(engine.ledger.db, WINDOW, active=True)
    premium(engine, 6, 0, 411, 412, sensex=True)
    r = simulation_rows(engine.ledger.db, WINDOW, active=True)[0]
    assert (r["buy"], r["stop"], r["target"], r["units"]) == ("412", "397", None, 20)
    for i in range(3):
        engine.ingest(msg(13 + i, str(430 + 20 * i), 12))
    assert not simulation_rows(engine.ledger.db, WINDOW)
    premium(engine, 7, 0, 444, 444, sensex=True)
    assert simulation_rows(engine.ledger.db, WINDOW, active=True)[0]["stop"] == "397"
    bar(engine, 7, 444, 442, 443, sensex=True)
    premium(engine, 8, 0, 440, 441, sensex=True)
    assert simulation_rows(engine.ledger.db, WINDOW, active=True)[0]["stop"] == "413"
    premium(engine, 8, 1, 412, 413, sensex=True)
    assert simulation_rows(engine.ledger.db, WINDOW)[0]["sell"] == "412"


def test_context_conflict_and_age(engine):
    sensex_chain(engine)
    engine.ingest(msg(1, "Aaj Sensex ki Expiry h"))
    engine.ingest(msg(2, PLAN + " REJECTION"))
    assert "strike and master" in engine.ingest(msg(3, TIMED_PUT))
    later = NOW + timedelta(minutes=91)
    assert "strike and master" in engine.research.ingest(
        msg(4, TIMED_PUT, sent_at=later), False, later
    )


@pytest.mark.parametrize("case", ["gap", "cancel", "stale", "shallow", "queued"])
def test_no_confirmation_from_incomplete_evidence(engine, case):
    engine.ingest(msg(1, PLAN + " REJECTION"))
    if case == "gap":
        premium(engine, 0, 0, 119, 120)
        premium(engine, 0, 59, 121, 122)
    else:
        bar(engine, 0, 119, 119, 121)
    if case == "cancel":
        engine.ingest(msg(2, "Wait for green candle close", 1))
        assert engine.ingest(msg(3, "Inactive this", 2)) == "cancelled"
    if case == "queued":
        engine.research.delivery_pending = True
    premium(
        engine,
        1,
        10 if case == "stale" else 0,
        121,
        122,
        quantity=1 if case == "shallow" else 130,
    )
    assert not simulation_rows(engine.ledger.db, WINDOW, active=True)
    assert not engine.ledger.all("SELECT * FROM orders")


def december_chain(engine):
    front = Contract("777", date(2026, 12, 29), D(25450), "PE", 65, D(".05"))
    engine.research.nifty = Instruments(
        [front, replace(front, option="CE", security_id="778")]
    )


def test_dec28_first(engine):
    december_chain(engine)
    text = "F&O | INTRADAY BUY Nifty PE 25450 Entry: 110 Target: 125 Stop Loss: 102 Rationale: rejection"
    assert "above 110" in engine.ingest(msg(3422, text))
    assert "identical" in engine.ingest(
        msg(3422, text, operation="edit", revision="edit")
    )
    engine.ingest(msg(3423, "Wait for green candle close above 110", 3422))
    bar(engine, 0, 111, 111, 113)
    premium(engine, 1, 0, 113, 114)
    engine.ingest(msg(3426, "116, book partial quantity", 3423))
    r = engine.ledger.one("select * from simulations")
    assert (r["entry"], r["buy"], r["stop"], r["target"], r["units"]) == (
        "113",
        "114",
        "102",
        "125",
        65,
    )
    premium(engine, 2, 0, 125, 126)
    assert simulation_rows(engine.ledger.db, WINDOW)[0]["gross"] == 715
    assert not engine.ledger.all("select * from orders")


@pytest.mark.parametrize("low,expected", [(116, 112), (108, 112), (119, 112)])
def test_dec28_second(engine, low, expected):
    december_chain(engine)
    text = "25450 PUT me 11:44 ki candle close ke baad green candle banne par call side entry with 8 points sl or same green candle low"
    now = NOW.replace(hour=11, minute=44, second=4)
    outcome = engine.research.ingest(msg(3427, text, sent_at=now), False, now)
    assert "PUT overrides CALL" in outcome and "trail" in outcome

    def tick(minute, sec, price, ask):
        stamp = now.replace(minute=minute, second=sec)
        engine.research.tick(
            "NSE_FNO",
            "777",
            replace(book(ask - 1, ask), ltp=D(price)),
            stamp,
            False,
            int(stamp.timestamp()),
        )

    for sec, price in [(0, 119), (20, low), (40, 121), (59, 121)]:
        tick(45, sec, price, price + 1)
    tick(46, 0, 120, 120)
    row = simulation_rows(engine.ledger.db, WINDOW, active=True)[0]
    assert (row["label"], row["buy"], row["stop"], row["target"]) == (
        "NIFTY 25450 PE",
        "120",
        str(expected),
        None,
    )
    assert paper_table([row])
    tick(46, 1, 130, 131)
    tick(46, 2, 129, 130)
    assert engine.ledger.one("select stop from simulations")["stop"] == str(expected)
    tick(46, 3, expected, expected + 1)
    assert simulation_rows(engine.ledger.db, WINDOW)[0]["sell"] == str(expected)
    assert not engine.ledger.all("select * from orders")


def test_missing_levels_and_changed_edit(engine):
    december_chain(engine)
    text = "BUY PE 25450"
    assert "confirmation low" in engine.ingest(msg(1, text))
    engine.ingest(msg(2, text))
    engine.ingest(msg(2, text + " SL 100", revision="edit", operation="edit"))
    bar(engine, 0, 110, 109, 114)
    premium(engine, 1, 0, 114, 115)
    assert (
        engine.ledger.one("select stop from simulations where root=1")["stop"] == "109"
    )
    assert (
        engine.ledger.one("select state from simulations where root=2")["state"]
        == "BLOCKED"
    )


@pytest.mark.parametrize(
    "strike,side,text",
    [
        (
            25500,
            "CE",
            "25500 call me 9:54 ki candle close hone ke baad green candle banne par call side entry with 8 points sl",
        ),
        (
            25700,
            "PE",
            "25700 put me 11:24 ki candle close ke baad green candle banne par PUT side entry with 8 points sl Thodi risky hai entry",
        ),
        (
            82800,
            "PE",
            "82800 put me 10:04 ki candle close ke baad green candle banne par PUT side entry with 15 points sl",
        ),
    ],
)
def test_historical_timed_strikes(engine, strike, side, text):
    front = Contract("777", date(2026, 12, 29), D(strike), "PE", 65, D(".05"))
    chain = Instruments([front, replace(front, option="CE", security_id="778")])
    if strike == 82800:
        engine.research.sensex = chain
    else:
        engine.research.nifty = chain
    assert "first full green" in engine.ingest(msg(1, text))
    assert engine.ledger.one("select label from simulations")["label"].endswith(
        f"{strike} {side}"
    )
    assert engine.ingest(msg(2, "Inactive this", 1)) == "cancelled"


def test_model_c_completed_closes(engine):
    engine.ingest(
        msg(
            1,
            PLAN.replace("120", "116.85")
            .replace(" Target: 135", "")
            .replace("112", "108.85"),
        )
    )

    def tick(m, sec, value):
        price = D(value)
        premium(engine, m, sec, price, price + D(".05"))

    def stop():
        return D(engine.ledger.one("select stop from simulations")["stop"])

    tick(0, 0, "116.80")
    for sec, v in [(20, "153"), (40, "131"), (59, "132.80")]:
        tick(0, sec, v)
    tick(1, 0, "134")
    assert stop() == D("108.85")
    for sec in (20, 40, 59):
        tick(1, sec, "132.85")
    assert stop() == D("108.85")
    tick(2, 0, "133")
    assert stop() == D("116.85")
    for sec in (20, 40, 59):
        tick(2, sec, "160")
    tick(3, 0, "155")
    assert stop() == 144
    for sec in (20, 40, 59):
        tick(3, sec, "150")
    tick(4, 0, "149")
    assert stop() == 144
    tick(4, 1, "143")
    assert simulation_rows(engine.ledger.db, WINDOW)[0]["sell"] == "142.05"
    assert not engine.ledger.all("select * from orders")


@pytest.mark.parametrize("skew,accepted", [(0, True), (3, True), (5, True), (6, False)])
@pytest.mark.parametrize("entry", [True, False], ids=["entry", "model_c"])
def test_jitu_exchange_skew(engine, skew, accepted, entry):
    plan = PLAN.replace(" Target: 135", "")
    engine.ingest(msg(1, plan + " REJECTION" if entry else plan))
    if not entry:
        engine.research.tick("NSE_FNO", "777", book(), NOW, False)

    def tick(second, price):
        exchange = NOW + timedelta(minutes=1, seconds=second)
        engine.research.tick(
            "NSE_FNO",
            "777",
            replace(book(price, price + 1), ltp=D(price)),
            exchange - timedelta(seconds=skew),
            False,
            int(exchange.timestamp()),
        )

    for sec, price in (
        [(0, 119), (20, 120), (40, 121), (59, 121)]
        if entry
        else [(0, 130), (20, 133), (40, 135), (59, 136)]
    ):
        tick(sec, price)
    before = engine.ledger.one("select state,stop from simulations")
    assert before["state"] == ("WAIT" if entry else "OPEN")
    assert before["stop"] == "112"
    tick(60, 121 if entry else 136)
    if skew:
        pending = engine.ledger.one("SELECT state,stop FROM simulations")
        assert pending["state"] == before["state"] and pending["stop"] == before["stop"]
        tick(60 + skew, 121 if entry else 136)
    row = engine.ledger.one("select state,stop,buy from simulations")
    if entry:
        assert row["state"] == ("OPEN" if accepted else "WAIT")
        assert row["buy"] == ("122" if accepted else None)
    else:
        assert row["state"] == "OPEN"
        assert row["stop"] == ("120" if accepted else "112")
    assert not engine.ledger.all("select * from orders")


def test_jitu_rejects_stale_and_out_of_order_ticks(engine):
    research = engine.research

    def sample(stamp, age):
        traded = NOW + timedelta(seconds=stamp)
        research.completed(
            1,
            NOW,
            traded + timedelta(seconds=age),
            int(traded.timestamp()),
            D(120 + stamp),
            None,
        )

    sample(0, research.cfg.market_trade_age + 1)
    assert not research.minutes
    sample(4, -3)
    sample(3, -2)
    assert research.minutes[1].close == 124
    sample(59, 0)
    assert not research.minutes[1].continuous


@pytest.mark.parametrize(
    "path", ["crossed", "breakeven", "stale", "thin", "tighter", "wrong_thread"]
)
def test_dec29_explicit_risk_free(engine, path):
    plan = PLAN.replace(" Target: 135", "")
    engine.ingest(msg(3448, plan))
    engine.research.tick("NSE_FNO", "777", book(), NOW, False)
    engine.ingest(msg(3449, "144 -> 150", 3448))
    if path == "tighter":
        engine.ingest(msg(34491, "SL TO 121", 3448))
    price = 118 if path in {"crossed", "thin", "stale"} else 127
    q = book(price, price + 1, 10 if path == "thin" else 65)
    if path == "stale":
        q = replace(q, received_ns=perf_counter_ns() - 60_000_000_000)
    engine.research.tick("NSE_FNO", "777", q, NOW, False)
    update = msg(
        3450,
        "152\U0001f525, make it risk free",
        3555 if path == "wrong_thread" else 3449,
    )
    engine.ingest(update)
    assert engine.ingest(update) == "duplicate revision"
    row = engine.ledger.one("select * from simulations")
    if path == "wrong_thread":
        assert row["stop"] == "112"
    elif path == "crossed":
        assert row["state"] == "CLOSED" and row["sell"] == "118"
    elif path == "thin":
        assert row["state"] == "EXIT" and row["sell"] is None
        engine.research.tick("NSE_FNO", "777", book(116, 117), NOW, False)
        assert engine.ledger.one("select sell from simulations")["sell"] == "116"
    else:
        assert row["state"] == "OPEN" and row["stop"] == (
            "121" if path == "tighter" else "120"
        )
        assert row["reason"] == "Trail by 8"
    assert not engine.ledger.all("select * from orders")


@pytest.mark.parametrize(
    "opening,first,accepted",
    [("148.80", 0, False), ("140.05", 2, False), ("140.05", 0, True)],
)
def test_dec29_candle_evidence(engine, tmp_path, opening, first, accepted):
    from test_market_recorder import finish, saved

    from ares.market_recorder import MarketRecorder

    december_chain(engine)
    ce = Contract("63787", date(2026, 12, 29), D(25100), "CE", 65, D(".05"))
    engine.research.nifty = Instruments(
        [ce, replace(ce, security_id="63788", option="PE")]
    )
    rec = MarketRecorder(tmp_path / "capture")
    engine.research.recorder = rec
    start = NOW.replace(hour=14, minute=6)
    sent = start.replace(minute=3, second=22)
    plan = "25100 call me 14:04 ki candle close hone ke baad green candle banne par call side entry with 8 points sl"
    assert "awaiting confirmation" in engine.research.ingest(
        msg(3448, plan, sent_at=sent), False, sent
    )

    def feed(sec, price):
        trade = start + timedelta(seconds=sec)
        engine.research.tick(
            "NSE_FNO",
            "63787",
            replace(book(144, "144.15"), ltp=D(price)),
            trade - timedelta(seconds=2),
            False,
            int(trade.timestamp()),
        )

    try:
        for sec, price in [
            (first, opening),
            (20, "142.95"),
            (40, "143.40"),
            (59, "143.95"),
            (60, "144"),
        ]:
            feed(sec, price)
        assert engine.ledger.one("select state from simulations")["state"] == "WAIT"
        feed(62, "144")
    finally:
        finish(rec)
    data = saved(tmp_path / "capture")
    bars = [x for x in data if x["kind"] == "jitu_bar"]
    quotes = [x for x in data if x["kind"] == "jitu_quote"]
    assert (
        len(bars) == 1 and bars[0]["root"] == 3448 and bars[0]["accepted"] == accepted
    )
    assert (
        len(quotes) == 6
        and quotes[0]["exchange_epoch"] == int(start.timestamp()) + first
    )
    assert quotes[-1]["ask"] == "144.15" and quotes[-1]["bid_qty"] == 500
    row = engine.ledger.one("select * from simulations")
    assert row["state"] == ("OPEN" if accepted else "WAIT")


def test_dec29_stop_report_after_exit(engine):
    ce = Contract("63792", date(2026, 12, 29), D(25150), "CE", 65, D(".05"))
    engine.research.nifty = Instruments(
        [ce, replace(ce, security_id="63793", option="PE")]
    )
    sent = NOW.replace(hour=11, minute=53, second=9)
    text = "25150 call me 11:54 ki candle close ke baad green candle banne par call side entry with 8 points sl"
    engine.research.ingest(msg(3442, text, sent_at=sent), False, sent)
    for sec, px in [
        (0, "131.65"),
        (20, "130.40"),
        (40, "133"),
        (59, "134"),
        (60, "133.40"),
    ]:
        trade = sent.replace(minute=57, second=0) + timedelta(seconds=sec)
        engine.research.tick(
            "NSE_FNO",
            "63792",
            replace(book("133.40", "133.45"), ltp=D(px)),
            trade,
            False,
        )
    at = sent.replace(hour=12, minute=1, second=49)
    engine.research.tick("NSE_FNO", "63792", book("124.95", "125"), at, False)
    at += timedelta(seconds=20)
    engine.research.ingest(msg(3446, "Sl in this", 3442, sent_at=at), False, at)
    row = engine.ledger.one("select * from simulations")
    assert (row["state"], row["buy"], row["stop"], row["sell"]) == (
        "CLOSED",
        "133.45",
        "125.45",
        "124.95",
    )


def test_independent_allocations_same_tick(engine):
    db = engine.ledger
    configure(db, "provider:span:on:fixed:2")
    configure(db, "provider:jitu:on:capital:16000")
    for i in [1, 2]:
        engine.ingest(msg(i))
    engine.research.tick("NSE_FNO", "777", book(), NOW, False)
    assert sum(r["units"] for r in simulation_rows(db.db, WINDOW, active=True)) == 65
    assert db.available_allocation("jitu", "SHADOW") == 8200
    assert db.setting("span_fixed") == "2"
    configure(db, "provider:span:on:capital:40000")
    assert db.available_allocation("span", "LIVE") == 40000
    assert db.available_allocation("jitu", "SHADOW") == 8200
    engine.research.tick("NSE_FNO", "777", book(136, 137), NOW, False)
    assert db.available_allocation("jitu", "SHADOW") == 16000
    assert not db.all("select * from orders")


@pytest.mark.parametrize("state", ["PREPARED", "SENDING", "OPEN", "UNCERTAIN"])
def test_reservation_partial_fill_restart(engine, tmp_path, state):
    db = engine.ledger
    configure(db, "provider:span:on:capital:25000")
    configure(db, "provider:jitu:on:capital:30000")
    with db.db:
        db.write("""INSERT INTO trades(id,source,message,strategy,bias,day,security,expiry,lot,tick,mode,product,requested,buffer_ticks,fee,opened_at,entry_ceiling)
        VALUES('first',1,1,'test','CE','2026-12-29','22','2026-12-29',65,'0.05','LIVE','INTRADAY',130,0,'20','2026-12-29','102')""")
        db.write(
            "INSERT INTO orders(id,trade,side,quantity,status,created_at) VALUES('one','first','BUY',130,?,'2026-12-29')",
            (state,),
        )
    assert db.available_allocation("span", "LIVE") == 11720
    assert db.available_allocation("jitu", "LIVE") == 30000
    assert db.available_allocation("span", "LIVE", "first") == 25000
    with db.db:
        db.write("INSERT INTO fills VALUES('one','a',65,'100','2026-12-29')")
    assert db.available_allocation("span", "LIVE") == 11850
    recovered = Ledger(tmp_path / "fixture.db")
    try:
        assert recovered.available_allocation("span", "LIVE") == 11850
        with recovered.db:
            recovered.write("UPDATE orders SET status='CANCELLED' WHERE id='one'")
        assert db.available_allocation("span", "LIVE") == 18480
    finally:
        recovered.db.close()
