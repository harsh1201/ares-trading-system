import asyncio
import json
import sqlite3
from contextlib import contextmanager
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from test_representative_replay import FIXTURES, replay_message
from test_talos import DhanBook

from ares import main, session, trading_calendar
from ares import master as master_download
from ares.broker import Dhan
from ares.config import Policy, Settings
from ares.execution import (
    CALENDAR_BLOCK,
    MASTER_REFRESH_BLOCK,
    MASTER_RELOAD_BLOCK,
    Engine,
)
from ares.instruments import Instruments
from ares.ledger import SCHEMA, Ledger, enqueue_command
from ares.locks import file_stamp
from ares.market_data import Quotes
from ares.market_stream import TICKER, WARM_BOOK_LIMIT, stream_session
from ares.models import IST, Contract, Mode, Quote
from ares.replay import SOURCE
from ares.super_orders import SuperOrderAdapter
from ares.trading_calendar import resolve_session, trading_open

D = Decimal
EXPIRY = date(2026, 12, 22)
NEXT_EXPIRY = date(2026, 12, 29)
TRADE = f"{SOURCE}/1"


class Clock(datetime):
    moment = datetime.combine(EXPIRY, time(9, 15), IST)

    @classmethod
    def now(cls, tz=None):
        return cls.moment.astimezone(tz)


def authorization() -> Settings:
    shadow = Policy(
        3,
        EXPIRY,
        0,
        "INTRADAY",
        D(0),
        entry_buffer_inr=D(".50"),
        independent_exit=True,
        entry_cutoff=time(15),
        square_off=time(15, 10),
    )
    live = Policy(
        3,
        None,
        0,
        "INTRADAY",
        D(0),
        confirmed=True,
        session_start=time(9, 15),
        session_end=time(15),
        independent_exit=True,
        entry_cutoff=time(15),
        square_off=time(15, 10),
        exclusive_intraday=True,
    )
    return Settings(
        {SOURCE: "ares_provisional"},
        shadow,
        live,
        trusted_senders={SOURCE: frozenset({SOURCE})},
        provider_format_confirmed=True,
        native_live_account="9901",
        normal_live_verified=True,
        native_startup_live=True,
        native_unattended=True,
        fixed_lots=3,
        talos_broker_verified=True,
    )


def master() -> Instruments:
    return Instruments(
        [
            Contract(security, expiry, D(25000), option, 65, D(".05"))
            for expiry, securities in (
                (EXPIRY, ("990472", "990473")),
                (date(2026, 12, 25), ("990474", "990475")),
                (NEXT_EXPIRY, ("990476", "990477")),
            )
            for security, option in zip(securities, ("PE", "CE"), strict=True)
        ]
    )


def start(
    path: Path, broker: Dhan, day: date, *, depth: int = 195, preflight: bool = True
) -> Engine:
    Clock.moment = datetime.combine(day, time(9, 15), IST)
    instruments = master()
    cfg = resolve_session(authorization(), instruments, day)
    engine = Engine(
        cfg,
        Ledger(path),
        instruments,
        Quotes(3, 100),
        broker,
        "mock-control",
        native=SuperOrderAdapter(broker, approved_account="9901", intraday_only=True),
        normal_native=True,
    )
    engine.recover()
    engine.native_order_access = True
    engine.telegram_ready = True
    engine.market_state(True)
    engine.ready_ns = perf_counter_ns()
    engine.session_preflight_ready = preflight
    engine.ledger.status("reconciliation", "verified")
    assert cfg.live
    if cfg.live.expiry:
        contract = instruments.resolve(cfg.live.expiry, D(25000), "PE", day)
        assert contract
        engine.observe_market_quote(
            contract.security_id,
            Quote(D(96), D("96.10"), depth, depth, perf_counter_ns(), D(96)),
        )
    return engine


def test_calendar_and_expiry_rollover() -> None:
    for day, expiry in (
        (EXPIRY, EXPIRY),
        (date(2026, 12, 23), NEXT_EXPIRY),
        (date(2026, 12, 25), None),
        (date(2026, 12, 28), NEXT_EXPIRY),
    ):
        policy = resolve_session(authorization(), master(), day).live
        assert policy is not None
        assert policy.expiry == expiry
        assert policy.in_session(datetime.combine(day, time(9, 15), IST)) == (
            expiry is not None
        )
    assert trading_open(date(2026, 11, 8)) == time(14, 20)
    assert trading_open(date(2026, 12, 26)) is None


@pytest.mark.parametrize("action", ["pause", "emergency"])
def test_persisted_hold_and_lot_override_across_sessions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    action: str,
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    path = tmp_path / "native.sqlite3"

    async def run() -> None:
        remote = DhanBook()
        broker = Dhan("9901", "mock", 1000, httpx.MockTransport(remote))
        engine = start(path, broker, EXPIRY)
        try:
            assert not engine.live_ready(Clock.moment - timedelta(seconds=1))
            engine.control()
            assert engine.mode == Mode.LIVE
            enqueue_command(path, "lots:LIVE:2")
            engine.control()
            assert engine.ledger.setting("lots_override_LIVE") == "2"
            enqueue_command(path, action, engine.secret)
            engine.control()
            assert engine.paused
            engine.ledger.db.close()

            engine = start(path, broker, date(2026, 12, 23), depth=130)
            engine.control()
            assert engine.mode == Mode.SHADOW and engine.paused and engine.live_ready()
            enqueue_command(path, "resume", engine.secret)
            engine.control()
            assert engine.mode == Mode.LIVE and not engine.paused
        finally:
            engine.ledger.db.close()
            await broker.http.aclose()

    asyncio.run(run())


def test_crash_recovers_original_exposure_before_flat_preflight(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    path = tmp_path / "native.sqlite3"

    async def run() -> None:
        remote = DhanBook()
        broker = Dhan("9901", "mock", 1000, httpx.MockTransport(remote))
        engine = start(path, broker, EXPIRY)
        try:
            engine.control()
            enqueue_command(path, "lots:LIVE:2")
            engine.control()
            assert (
                engine.ingest(replay_message(FIXTURES[0], 1, Clock.moment))
                == "entry prepared"
            )
            await engine.reconcile_once()
            assert remote.orders["1"]["quantity"] == 130
            correlation = remote.orders["1"]["correlationId"]
            engine.ledger.db.close()

            engine = start(path, broker, EXPIRY, depth=130, preflight=False)
            for _ in range(4):
                await engine.reconcile_once()
            recovered = engine.ledger.trade(TRADE)
            assert (
                recovered["expiry"] == str(EXPIRY) and recovered["security"] == "990472"
            )
            assert recovered["remaining"] == 130
            assert (
                len(remote.orders) == 2
                and remote.orders["1"]["correlationId"] == correlation
            )
            assert remote.orders["2"]["orderType"] == "STOP_LOSS"
            assert not engine.live_ready()
        finally:
            engine.ledger.db.close()
            await broker.http.aclose()

    asyncio.run(run())


def test_master_retains_last_verified_copy_and_accepts_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "instruments.csv"
    header = (
        "EXCH_ID,SEGMENT,INSTRUMENT,UNDERLYING_SYMBOL,SM_EXPIRY_DATE,"
        "SECURITY_ID,STRIKE_PRICE,OPTION_TYPE,LOT_SIZE,TICK_SIZE\n"
    )
    old = (
        header
        + "NSE,D,OPTIDX,NIFTY,2026-12-22,121,25000,CE,65,5\nNSE,D,OPTIDX,NIFTY,2026-12-22,122,25000,PE,65,5\n"
    )
    new = old.replace("122,25000", "123,25000")
    target.write_text(old, encoding="utf-8", newline="")
    Clock.moment = datetime.combine(EXPIRY, time(8, 30), IST)
    monkeypatch.setattr(master_download, "datetime", Clock)
    holidays_only = old.replace(str(EXPIRY), "2026-12-25")
    replies = iter(
        ((503, ""), (200, "bad instrument master"), (200, holidays_only), (200, new))
    )

    @contextmanager
    def stream(method: str, url: str, **kwargs: Any):
        code, body = next(replies)
        yield httpx.Response(code, text=body, request=httpx.Request(method, url))

    monkeypatch.setattr(master_download.httpx, "stream", stream)
    with pytest.raises(httpx.HTTPStatusError):
        master_download.refresh(target)
    assert target.read_bytes() == old.encode()
    with pytest.raises(ValueError):
        master_download.refresh(target)
    assert target.read_bytes() == old.encode()
    with pytest.raises(ValueError, match="current NIFTY CE and PE"):
        master_download.refresh(target)
    assert target.read_bytes() == old.encode()
    assert set(master_download.refresh(target).by_id) == {"121", "123"}
    assert target.read_bytes() == new.encode()


@pytest.mark.parametrize("outstanding", [None, "PREPARED", "OPEN", "UNCERTAIN"])
def test_master_handoff_fences_live_admission_and_requires_flatness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outstanding: str | None
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    monkeypatch.setattr(master_download, "datetime", Clock)
    monkeypatch.setattr(master_download, "ROOT", tmp_path)
    monkeypatch.setattr(trading_calendar, "ROOT", tmp_path)
    path = tmp_path / "data/ares-native.sqlite3"
    remote = DhanBook()
    broker = Dhan("9901", "mock", 1000, httpx.MockTransport(remote))
    engine = start(path, broker, EXPIRY)
    target = path.with_name("instruments.csv")
    target.write_text("last verified master", encoding="utf-8")
    engine.master_path = target
    engine.master_stamp = file_stamp(target)
    engine.control()
    assert engine.mode == Mode.LIVE
    if outstanding:
        assert (
            engine.ingest(replay_message(FIXTURES[0], 1, Clock.moment))
            == "entry prepared"
        )
        with engine.ledger.db:
            engine.ledger.write("UPDATE orders SET status=?", (outstanding,))

    candidate = (
        "EXCH_ID,SEGMENT,INSTRUMENT,UNDERLYING_SYMBOL,SM_EXPIRY_DATE,"
        "SECURITY_ID,STRIKE_PRICE,OPTION_TYPE,LOT_SIZE,TICK_SIZE\n"
        "NSE,D,OPTIDX,NIFTY,2026-12-22,990473,25000,CE,65,5\n"
        "NSE,D,OPTIDX,NIFTY,2026-12-22,990472,25000,PE,65,5\n"
    )

    @contextmanager
    def stream(method: str, url: str, **kwargs: Any):
        assert (
            engine.ingest(replay_message(FIXTURES[0], 2, Clock.moment))
            == MASTER_REFRESH_BLOCK
        )
        yield httpx.Response(200, text=candidate, request=httpx.Request(method, url))

    async def reconcile(profile: str) -> dict[str, bool]:
        assert profile == "native"
        return {"shadow_flat": True, "native_flat": session.ledger_state(path).flat}

    monkeypatch.setattr(master_download.httpx, "stream", stream)
    monkeypatch.setattr(master_download, "session_state", reconcile)
    try:
        if outstanding:
            with pytest.raises(RuntimeError, match="reconcile flat"):
                master_download.refresh_while_flat(target)
            assert target.read_text(encoding="utf-8") == "last verified master"
        else:
            master_download.refresh_while_flat(target)
            assert target.read_text(encoding="utf-8") == candidate
            assert (
                engine.ingest(replay_message(FIXTURES[0], 3, Clock.moment))
                == MASTER_RELOAD_BLOCK
            )
        assert not remote.orders
        assert engine.ledger.one("SELECT count(*) FROM orders")[0] == int(
            outstanding is not None
        )
    finally:
        engine.ledger.db.close()
        asyncio.run(broker.http.aclose())


def test_flat_preflight_retries_and_stays_out_of_owned_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    monkeypatch.setattr(main, "datetime", Clock)
    path = tmp_path / "native.sqlite3"

    async def run() -> None:
        broker = Dhan("9901", "mock", 1000, httpx.MockTransport(DhanBook()))
        engine = start(path, broker, EXPIRY, preflight=False)
        calls = iter((False, True, True))
        monkeypatch.setattr(
            main, "ledger_state", lambda *a, **kw: session.LedgerState(next(calls))
        )
        preflight = AsyncMock(side_effect=[["temporary broker failure"], []])
        monkeypatch.setattr(main, "preflight", preflight)

        async def retry(seconds: float) -> None:
            assert seconds == 10 and not engine.live_ready()

        monkeypatch.setattr(main.asyncio, "sleep", retry)
        try:
            engine.native_order_access = False
            assert (
                engine.live_entry_block()
                == "Dhan order access or source IP is not verified"
            )
            engine.native_order_access = True
            await main.verify_new_live_session(engine)
            assert preflight.await_count == 2
            assert engine.ledger.setting("session_preflight") == "verified"
            engine.control()
            assert engine.mode == Mode.LIVE
        finally:
            engine.ledger.db.close()
            await broker.http.aclose()

    asyncio.run(run())


def test_scheduled_preflight_requires_the_loaded_verified_master(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ARES_SESSION_MANAGED", "1")
    monkeypatch.setattr(main, "ROOT", tmp_path)
    data = tmp_path / "data"
    data.mkdir()
    instruments = data / "instruments.csv"
    instruments.write_text("previous verified copy", encoding="utf-8")
    initial = instruments.stat()
    stale = (initial.st_size, initial.st_mtime_ns)
    assert not main.scheduled_master_ready(EXPIRY, stale)

    instruments.write_text("refreshed", encoding="utf-8")
    stamp = instruments.stat()
    (data / "connected-master.json").write_text(
        json.dumps(
            {
                "Date": EXPIRY.isoformat(),
                "Stamp": f"{stamp.st_size}/{stamp.st_mtime_ns // 100 + main.WINDOWS_EPOCH_TICKS}",
            }
        ),
        encoding="utf-8",
    )
    assert not main.scheduled_master_ready(EXPIRY, stale)
    loaded = (stamp.st_size, stamp.st_mtime_ns)
    assert main.scheduled_master_ready(EXPIRY, loaded)
    assert not main.scheduled_master_ready(NEXT_EXPIRY, loaded)


def test_verified_holiday_feed_retries_and_rejects_empty_year(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(trading_calendar, "ROOT", tmp_path)
    day = date(2027, 1, 4)
    moment = datetime.combine(day, time(8, 30), IST)
    rows = [
        {"tradingDate": d.replace(year=2027).strftime("%d-%b-%Y")}
        for d in trading_calendar.HOLIDAYS[2026]
    ]
    expiry = date(2027, 1, 5)
    contracts = Instruments(
        [
            *master().by_id.values(),
            Contract("8881", expiry, D(25000), "CE", 70, D(".05")),
            Contract("8882", expiry, D(25000), "PE", 70, D(".05")),
        ]
    )
    december = date(2026, 12, 30)
    assert trading_calendar.eligible_expiry(contracts, december) == expiry
    assert trading_calendar.eligible_expiry(contracts, day, now=moment) is None
    replies = iter(({"FO": []}, {"FO": rows}))
    get = pytest.MonkeyPatch()

    def respond(url: str, **kwargs: Any) -> httpx.Response:
        assert kwargs["params"]["year"] == 2027
        return httpx.Response(
            200, json=next(replies), request=httpx.Request("GET", url)
        )

    get.setattr(trading_calendar.httpx, "get", respond)
    try:
        trading_calendar.refresh_calendar(moment)
        assert trading_open(day) is None
        trading_calendar.refresh_calendar(moment + timedelta(minutes=1))
        assert trading_open(day) is None
        trading_calendar.refresh_calendar(moment + timedelta(minutes=5))
        assert trading_open(day) == time(9, 15)
        assert trading_open(date(2027, 1, 26)) is None
        session_cfg = resolve_session(
            authorization(), contracts, day, now=moment + timedelta(minutes=5)
        )
        assert session_cfg.live and session_cfg.live.session_day == day
        assert session_cfg.live.expiry == expiry
    finally:
        get.undo()


def test_calendar_revalidates_cached_year_and_bounds_failure_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(trading_calendar, "ROOT", tmp_path)
    moment = datetime.combine(EXPIRY, time(8, 30), IST)
    holidays = trading_calendar.HOLIDAYS[EXPIRY.year]
    replies = iter((holidays, holidays | {EXPIRY}, None))
    requests = []

    def respond(url: str, **kwargs: Any) -> httpx.Response:
        requests.append(kwargs["params"]["year"])
        days = next(replies)
        rows = [{"tradingDate": d.strftime("%d-%b-%Y")} for d in days or ()]
        return httpx.Response(
            200 if days else 503, json={"FO": rows}, request=httpx.Request("GET", url)
        )

    monkeypatch.setattr(trading_calendar.httpx, "get", respond)
    assert trading_open(EXPIRY, now=moment) == time(9, 15)
    trading_calendar.refresh_calendar(moment)
    trading_calendar.refresh_calendar(moment + timedelta(minutes=5))
    assert requests == [2026]
    amended_at = moment + trading_calendar.CALENDAR_REFRESH_INTERVAL
    trading_calendar.refresh_calendar(amended_at)
    assert trading_open(EXPIRY, now=amended_at) is None
    assert (
        resolve_session(authorization(), master(), EXPIRY, now=amended_at).live.expiry
        is None
    )

    failed_at = amended_at + trading_calendar.CALENDAR_REFRESH_INTERVAL
    trading_calendar.refresh_calendar(failed_at)
    assert requests == [2026, 2026, 2026]
    assert trading_calendar.holidays_for(2026, now=failed_at) == holidays | {EXPIRY}
    assert trading_calendar.load_calendar(2026).verified_at == amended_at
    assert (
        trading_calendar.holidays_for(
            2026, now=amended_at + trading_calendar.CALENDAR_MAX_AGE
        )
        is None
    )


def test_amended_calendar_blocks_entries_in_an_already_loaded_collector(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    monkeypatch.setattr(trading_calendar, "ROOT", tmp_path)
    remote = DhanBook()
    broker = Dhan("9901", "mock", 1000, httpx.MockTransport(remote))
    engine = start(tmp_path / "native.sqlite3", broker, EXPIRY)
    target = tmp_path / "instruments.csv"
    target.write_text("verified master", encoding="utf-8")
    engine.master_path = target
    engine.master_stamp = file_stamp(target)
    engine.control()
    assert engine.mode == Mode.LIVE
    cache = trading_calendar.calendar_path(EXPIRY.year)
    cache.parent.mkdir()
    days = trading_calendar.HOLIDAYS[EXPIRY.year] | {EXPIRY}
    cache.write_text(
        json.dumps(
            {
                "source": trading_calendar.NSE_HOLIDAY_URL,
                "holidays": sorted(day.isoformat() for day in days),
                "checked_at": Clock.moment.isoformat(),
                "verified_at": Clock.moment.isoformat(),
            }
        ),
        encoding="utf-8",
    )
    try:
        assert engine.live_entry_block() == CALENDAR_BLOCK
        assert (
            engine.ingest(replay_message(FIXTURES[0], 1, Clock.moment))
            == CALENDAR_BLOCK
        )
        assert engine.ledger.one("SELECT count(*) FROM orders")[0] == 0
    finally:
        engine.ledger.db.close()
        asyncio.run(broker.http.aclose())


def test_legacy_shadow_flatness_is_read_only_and_detects_uncertain_orders(
    tmp_path: Path,
) -> None:
    path = tmp_path / "old-shadow.sqlite3"
    old = sqlite3.connect(path)
    try:
        old.executescript(SCHEMA)
        old.commit()
        before = path.read_bytes()
        assert session.ledger_state(path).flat
        assert path.read_bytes() == before
        old.execute(
            """INSERT INTO trades(id,source,message,strategy,bias,day,security,expiry,lot,
               tick,mode,product,requested,buffer_ticks,fee,opened_at,state)
               VALUES('native',1,1,'','BULLISH','2026-12-22','1','2026-12-22',65,
               '.05','LIVE','INTRADAY',65,0,'0','2026-12-22T04:00:00+00:00','CLOSED')"""
        )
        old.execute(
            """INSERT INTO orders(id,trade,side,quantity,status,created_at)
               VALUES('uncertain','native','BUY',65,'UNCERTAIN','2026-12-22T04:00:00+00:00')"""
        )
        old.commit()
        before = path.read_bytes()
        state = session.ledger_state(path, live_only=True)
        assert not state.flat and state.has_live_orders
        assert path.read_bytes() == before
    finally:
        old.close()


def test_flat_native_shutdown_ignores_only_simulated_exposure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from test_independent_shadow import make_engine

    monkeypatch.setattr("ares.execution.datetime", Clock)
    monkeypatch.setattr(session, "ROOT", tmp_path)
    monkeypatch.setattr(session, "load_settings", lambda **kw: authorization())
    mock_flat = AsyncMock(return_value=True)
    monkeypatch.setattr(session, "broker_flat", mock_flat)
    shadow = make_engine(tmp_path / "data/ares.sqlite3")
    native_path = tmp_path / "data/ares-native.sqlite3"
    native = Ledger(native_path)
    try:
        shadow.ledger.write(
            """INSERT INTO trades(id,source,message,signal,strategy,bias,day,security,expiry,lot,
               tick,mode,product,requested,buffer_ticks,fee,opened_at,state)
               VALUES('sim',1,1,'1','','BULLISH','2026-12-22','1','2026-12-22',65,
               '.05','SHADOW','INTRADAY',65,0,'0','2026-12-22T04:00:00+00:00','OPEN')"""
        )
        shadow.ledger.db.commit()
        assert asyncio.run(session.session_state("native")) == {
            "shadow_flat": True,
            "native_flat": True,
        }
        shadow.ledger.write("UPDATE trades SET mode='LIVE' WHERE id='sim'")
        shadow.ledger.db.commit()
        assert not asyncio.run(session.session_state("native"))["shadow_flat"]
        mock_flat.return_value = False
        assert not asyncio.run(session.session_state("native"))["native_flat"]
    finally:
        shadow.ledger.db.close()
        native.db.close()


def test_index_ticker_selects_bounded_atm_full_books(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("ares.market_stream.datetime", Clock)

    async def run() -> None:
        broker = Dhan("9901", "mock", 1000, httpx.MockTransport(DhanBook()))
        engine = start(tmp_path / "warm.sqlite3", broker, EXPIRY)
        instruments = [
            Contract(
                str(1000 + i),
                EXPIRY,
                D(24700 + 25 * (i // 2)),
                "CE" if i % 2 else "PE",
                65,
                D(".05"),
            )
            for i in range(60)
        ]
        engine.instruments = Instruments(instruments)
        subscribed = asyncio.Event()
        calls: list[dict[str, Any]] = []

        class Socket:
            received = False

            async def send(self, message: str) -> None:
                calls.append(json.loads(message))
                if calls[-1]["RequestCode"] == 21:
                    subscribed.set()

            async def recv(self) -> bytes:
                if not self.received:
                    self.received = True
                    return TICKER.pack(
                        2,
                        TICKER.size,
                        0,
                        13,
                        25100,
                        int(Clock.now(UTC).timestamp()) + 4,
                    )
                await subscribed.wait()
                raise ConnectionError("fixture complete")

        try:
            with pytest.raises(ConnectionError, match="fixture complete"):
                await asyncio.wait_for(stream_session(Socket(), engine), 1)
            assert calls[0]["InstrumentList"] == [
                {"ExchangeSegment": "IDX_I", "SecurityId": "13"}
            ]
            books = calls[1]["InstrumentList"]
            assert len(books) == WARM_BOOK_LIMIT
            assert all(
                abs(engine.instruments.by_id[book["SecurityId"]].strike - 25100) <= 75
                for book in books
            )
        finally:
            engine.ledger.db.close()
            await broker.http.aclose()

    asyncio.run(run())


def test_running_live_reports_when_executable_books_expire(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)

    async def run() -> None:
        remote = DhanBook()
        broker = Dhan("9901", "mock", 1000, httpx.MockTransport(remote))
        engine = start(tmp_path / "native.sqlite3", broker, EXPIRY)
        try:
            engine.control()
            assert engine.mode == Mode.LIVE
            recorded: list[str] = []

            def record(event: str, **fields: Any) -> None:
                if event == "live_readiness_transition":
                    recorded.append(fields["blocker"])
                    if len(recorded) == 3:
                        raise asyncio.CancelledError

            async def next_cycle(_: float) -> None:
                if len(recorded) == 1:
                    assert engine.ledger.setting("live_ready") == "yes"
                    engine.quotes.clear()
                else:
                    assert engine.market_connected and engine.mode == Mode.LIVE
                    assert engine.ledger.setting("live_ready") == "blocked"
                    engine.observe_market_quote(
                        "990472",
                        Quote(D(96), D("96.10"), 195, 195, perf_counter_ns(), D(96)),
                    )

            monkeypatch.setattr(main, "lifecycle", record)
            monkeypatch.setattr(main.asyncio, "sleep", next_cycle)
            with pytest.raises(asyncio.CancelledError):
                await main.controls(engine, demo=False)
            assert recorded == ["", "awaiting a fresh executable LIVE option book", ""]
            assert not remote.mutations
        finally:
            engine.ledger.db.close()
            await broker.http.aclose()

    asyncio.run(run())
