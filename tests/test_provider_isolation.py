"""Shared transport regression tests using local fixtures only."""

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from test_providers import NOW, PLAN, WINDOW, book, msg

from ares import ingestion
from ares.dashboard import research_metrics
from ares.instruments import Instruments
from ares.market_stream import (
    DEPTH,
    FULL_DEPTH_OFFSET,
    FULL_SIZE,
    HEADER,
    TRADE_TIME,
    stream_session,
)
from ares.providers import JITU
from ares.replay import (
    ENTRY,
    SECURITY,
    SOURCE,
    demo_engine,
    fixture,
    message,
    seed_quote,
)


@pytest.fixture
def target(tmp_path):
    e = demo_engine(tmp_path / "isolation.sqlite3")
    e.recover()
    yield e
    e.ledger.db.close()


def test_metrics_unique_posts_not_revisions(target):
    e = target
    contract = next(iter(e.instruments.by_id.values()))
    e.research.nifty = Instruments(
        [
            replace(
                contract,
                expiry=NOW.date().replace(day=29),
                strike=type(contract.strike)(25550),
                option="PE",
            )
        ]
    )
    for m in (
        msg(1, "BUY NIFTY PE 25550 ENTRY 120"),
        msg(1, "edited", operation="edit", revision="edit"),
        msg(2, "Wait for green candle", 1),
        msg(3, "VIP"),
        msg(4, PLAN),
    ):
        e.research.ingest(m, False, NOW)
    e.research.tick("NSE_FNO", SECURITY, book(), NOW, False)
    e.research.tick("NSE_FNO", SECURITY, book(135, 136), NOW, False)
    assert research_metrics(e.ledger.db, WINDOW) == {
        "Messages captured": 4,
        "Entry candidates": 2,
        "Rejected / ambiguous": 1,
        "SHADOW trades": 1,
        "SHADOW P&L": 375,
    }
    assert (
        sum(research_metrics(e.ledger.db, ("2025-01-01", "2025-01-02")).values()) == 0
    )


@pytest.mark.parametrize("segment", ["BSE_FNO", "NSE_FNO"])
def test_budget_release_before_primary_add(target, segment):
    e = target
    e.settings = replace(e.settings, quote_batch=1, max_active=1)
    e.research.wanted = {(segment, "777")}

    class Socket:
        def __init__(self):
            self.ready = asyncio.Event()
            self.active = set()
            self.changes = []
            self.sent = False

        async def send(self, raw):
            p = json.loads(raw)
            for item in p["InstrumentList"]:
                key = item["ExchangeSegment"], item["SecurityId"]
                self.changes.append((p["RequestCode"], key))
                if p["RequestCode"] == 22:
                    self.active.remove(key)
                else:
                    self.active.add(key)
                assert len(self.active) <= 1
                if key == (segment, "777") and p["RequestCode"] == 21:
                    assert e.ingest(message(1, fixture(ENTRY))) == "entry prepared"
                    e.subscriptions_changed.set()
                if key == ("NSE_FNO", SECURITY):
                    self.ready.set()

        async def recv(self):
            await self.ready.wait()
            if self.sent:
                raise ConnectionError("fixture end")
            self.sent = True
            raw = bytearray(FULL_SIZE)
            HEADER.pack_into(raw, 0, 8, FULL_SIZE, 2, int(SECURITY))
            TRADE_TIME.pack_into(raw, 14, int(datetime.now(UTC).timestamp()))
            DEPTH.pack_into(raw, FULL_DEPTH_OFFSET, 100, 100, 1, 1, 99.95, 100.05)
            return bytes(raw)

    async def run():
        socket = Socket()
        with pytest.raises(ConnectionError, match="fixture end"):
            await asyncio.wait_for(stream_session(socket, e), 2)
        assert socket.changes == [
            (21, (segment, "777")),
            (22, (segment, "777")),
            (21, ("NSE_FNO", SECURITY)),
        ]
        assert e.quotes.get(SECURITY) and not e.quotes.get("777")
        await e.dispatch_once()
        assert e.ledger.trade(f"{SOURCE}/1")["remaining"] == 25

    asyncio.run(run())


def test_history_backoff_and_push_independence(target, monkeypatch):
    class History:
        calls = 0

        async def iter_messages(self, *args, **kwargs):
            self.calls += 1
            if self.calls == 1:
                raise ingestion.errors.FloodWaitError(request=None, capture=345)
            yield SimpleNamespace(
                chat_id=JITU,
                sender_id=JITU,
                id=11,
                raw_text=PLAN,
                date=datetime.now(UTC),
                edit_date=None,
                fwd_from=None,
            )

    async def run():
        history = History()
        policies = {JITU: (86400, False)}
        times = iter([NOW, NOW.replace(hour=8), NOW.replace(hour=8)])
        monkeypatch.setattr(
            target, "current_time", lambda: next(times, NOW.replace(hour=8))
        )
        waits = []
        real_sleep = asyncio.sleep

        async def sleep(delay):
            if delay < 1:
                return await real_sleep(delay)
            waits.append(delay)
            assert JITU in policies
            if len(waits) == 1:
                assert history.calls == 0
            if len(waits) == 2:
                assert delay >= 345
                assert target.ledger.setting("jitu_health").startswith("push only")
                seed_quote(target)
                assert target.ingest(message(1, fixture(ENTRY))) == "entry prepared"
                await target.dispatch_once()
            if len(waits) == 3:
                raise asyncio.CancelledError

        monkeypatch.setattr(ingestion.asyncio, "sleep", sleep)
        with pytest.raises(asyncio.CancelledError):
            await ingestion.research_history(target, history, policies)
        assert target.ledger.setting(f"telegram_cursor_{JITU}") == "11"
        assert not target.ledger.setting("telegram_gap_check")
        assert target.ledger.trade(f"{SOURCE}/1")["remaining"] == 25
        assert not target.research.wanted

    asyncio.run(run())


def test_bounded_push_queue_and_bad_payload(target):
    async def run():
        q = asyncio.Queue(maxsize=2)
        raw = SimpleNamespace(
            chat_id=JITU,
            sender_id=JITU,
            id=7,
            raw_text="price",
            date=datetime.now(UTC),
            edit_date=None,
            fwd_from=None,
        )
        worker = asyncio.create_task(ingestion.research_delivery(target, q))
        try:
            for item in (SimpleNamespace(chat_id=JITU), raw, raw):
                ingestion.offer_research(q, item, False, (86400, False))
            assert q.qsize() == 2
            seed_quote(target)
            assert target.ingest(message(1, fixture(ENTRY))) == "entry prepared"
            assert not target.ledger.one(
                "SELECT 1 FROM messages WHERE source=?", (JITU,)
            )
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert not target.ledger.one(
                "SELECT 1 FROM messages WHERE source=?", (JITU,)
            )
            await asyncio.wait_for(q.join(), 2)
            assert target.ledger.one("SELECT 1 FROM messages WHERE source=?", (JITU,))
            assert not worker.done()
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    asyncio.run(run())


def test_warm_books_and_market_recovery(target, monkeypatch):
    e = target
    e.settings = replace(e.settings, quote_batch=1, max_active=1, warm_strikes=(24050,))
    e.research.wanted = {("NSE_FNO", SECURITY), ("BSE_FNO", "777"), ("NSE_FNO", "888")}

    def broken(*args):
        raise ValueError("research fixture")

    monkeypatch.setattr(e.research, "tick", broken)

    class Socket:
        def __init__(self):
            self.ready = asyncio.Event()
            self.count = 0

        async def send(self, raw):
            request = json.loads(raw)
            assert request["RequestCode"] == 21
            assert request["InstrumentList"] == [
                {"ExchangeSegment": "NSE_FNO", "SecurityId": SECURITY}
            ]
            self.ready.set()

        async def recv(self):
            await self.ready.wait()
            if self.count == 3:
                raise ConnectionError("fixture end")
            raw = bytearray(FULL_SIZE)
            HEADER.pack_into(raw, 0, 8, FULL_SIZE, 2, int(SECURITY))
            TRADE_TIME.pack_into(raw, 14, int(datetime.now(UTC).timestamp()))
            DEPTH.pack_into(
                raw,
                FULL_DEPTH_OFFSET,
                100,
                100,
                1,
                1,
                99 + self.count,
                100 + self.count,
            )
            self.count += 1
            return bytes(raw)

    async def run():
        for _ in range(2):
            with pytest.raises(ConnectionError, match="fixture end"):
                await asyncio.wait_for(stream_session(Socket(), e), 2)
            assert e.quotes.get(SECURITY).bid == 101
            e.market_state(False)
            assert e.quotes.get(SECURITY) is None

    asyncio.run(run())


def test_history_failure_is_not_primary_reconnect(target, monkeypatch):
    from ares.config import Secrets

    class Client:
        session = SimpleNamespace(save_entities=True)
        connects = 0
        disconnects = 0

        def __init__(self):
            self.disconnected = asyncio.Future()
            self.handlers = []
            self.attempted = asyncio.Event()

        def add_event_handler(self, callback, builder):
            self.handlers.append(callback)

        async def connect(self):
            self.connects += 1

        async def disconnect(self):
            self.disconnects += 1

        async def is_user_authorized(self):
            return True

        async def catch_up(self):
            pass

        async def iter_messages(self, *args, **kwargs):
            for m in ():
                yield m

        async def get_input_entity(self, source):
            assert source == JITU
            self.attempted.set()
            raise RuntimeError("optional unavailable")

    async def policy(*args):
        return (86400, False, "fixture")

    async def run():
        client = Client()
        monkeypatch.setattr(ingestion, "client_for", lambda *args, **kwargs: client)
        monkeypatch.setattr(ingestion, "connected_policy", policy)
        task = asyncio.create_task(
            ingestion.run_telegram(target, Secrets(1, "fixture"), connected=True)
        )
        try:
            await asyncio.wait_for(client.attempted.wait(), 2)
            assert target.telegram_ready and not task.done()
            assert target.ledger.setting("jitu_health").startswith("unavailable")
            seed_quote(target)
            entry = message(17, fixture(ENTRY))
            raw = SimpleNamespace(
                chat_id=SOURCE,
                id=17,
                sender_id=SOURCE,
                raw_text=entry.text,
                date=entry.sent_at,
                edit_date=None,
                fwd_from=None,
            )
            await client.handlers[0](SimpleNamespace(chat_id=SOURCE, message=raw))
            await target.dispatch_once()
            assert target.ledger.trade(f"{SOURCE}/17")["remaining"] == 25
            assert client.connects == 1 and client.disconnects == 0
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())
