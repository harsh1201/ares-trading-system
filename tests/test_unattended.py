import asyncio
import json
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
from ares.execution import Engine
from ares.instruments import Instruments
from ares.ledger import Ledger, enqueue_command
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
    replies = iter(((503, ""), (200, "bad instrument master"), (200, new)))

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
    assert set(master_download.refresh(target).by_id) == {"121", "123"}
    assert target.read_bytes() == new.encode()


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
    finally:
        get.undo()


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


def test_index_ticker_selects_bounded_atm_full_books(tmp_path: Path) -> None:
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
                        2, TICKER.size, 0, 13, 25100, int(datetime.now(UTC).timestamp())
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
