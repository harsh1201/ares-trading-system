"""Focused checks for the connected SHADOW safety boundary."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from ares import ingestion
from ares.broker import BrokerError, Dhan
from ares.config import Secrets
from ares.ingestion import envelope
from ares.models import Side, Ticket
from ares.replay import ENTRY, SOURCE, demo_engine, fixture, message


def test_capture_only_records_signals_without_order_intent(tmp_path: Path) -> None:
    engine = demo_engine(tmp_path / "capture.sqlite3")
    engine.capture_only = True
    try:
        assert engine.ingest(message(1, fixture(ENTRY))).startswith("capture only")
        assert (
            engine.ingest(message(2, "future provider format")) == "unrecognized header"
        )
        assert len(engine.ledger.all("SELECT id FROM messages")) == 2
        assert not engine.ledger.active()
    finally:
        engine.ledger.db.close()


def test_protected_and_expired_telegram_content_is_unavailable(tmp_path: Path) -> None:
    engine = demo_engine(tmp_path / "capture.sqlite3")
    event = message(1, fixture(ENTRY))
    raw = SimpleNamespace(
        raw_text=event.text,
        chat_id=event.source,
        id=1,
        edit_date=None,
        date=datetime.now(UTC),
        sender_id=42,
        fwd_from=None,
    )
    try:
        protected = envelope(raw, False, 86_400, True)
        assert protected.content_protected and protected.text == ""
        assert "metadata only" in engine.ingest(protected)
        expired = replace(
            event,
            message_id=2,
            historical=True,
            erase_at=raw.date - timedelta(seconds=1),
        )
        engine.ingest(expired)
        engine.ledger.redact_expired()
        row = engine.ledger.one("SELECT raw,event FROM messages WHERE message=2")
        assert row is not None and tuple(row) == ("", "{}")
        assert not engine.ledger.active()
    finally:
        engine.ledger.db.close()


def test_listener_dhan_transport_accepts_only_profile_and_quote() -> None:
    paths = []

    def respond(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path.endswith("/profile"):
            return httpx.Response(200, json={"dhanClientId": "mock"})
        return httpx.Response(
            200, json={"status": "success", "data": {"NSE_FNO": {"1": {}}}}
        )

    async def run() -> None:
        broker = Dhan("mock", "mock", 2, httpx.MockTransport(respond), read_only=True)
        try:
            await broker.verify_profile()
            assert await broker.quote_book(["1"]) == {"1": {}}
            with pytest.raises(BrokerError):
                await broker.submit(
                    Ticket("test", "1", Side.BUY, 1, Decimal(1), "MARGIN"), lambda: True
                )
            with pytest.raises(BrokerError):
                await broker.cancel("1")
            with pytest.raises(BrokerError):
                await broker.request("PUT", "orders/1")
        finally:
            await broker.http.aclose()

    asyncio.run(run())
    assert paths == ["/v2/profile", "/v2/marketfeed/quote"]


def test_connected_realtime_delivers_only_target_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = demo_engine(tmp_path / "capture.sqlite3")
    engine.capture_only = True

    class ProtectedPost(SimpleNamespace):
        @property
        def raw_text(self) -> str:
            raise AssertionError("protected text must never reach the collector")

    class Telegram:
        session = SimpleNamespace(save_entities=True)
        handlers: list[tuple[Callable[[Any], Awaitable[None]], Any]]
        history: tuple[object, ...] = ()

        def __init__(self) -> None:
            self.handlers = []
            self.delivered = asyncio.Event()

        def add_event_handler(
            self, callback: Callable[[Any], Awaitable[None]], builder: Any
        ) -> None:
            self.handlers.append((callback, builder))

        async def connect(self) -> None:
            pass

        async def disconnect(self) -> None:
            pass

        async def is_user_authorized(self) -> bool:
            return True

        async def iter_messages(self, source: int, limit: int) -> AsyncIterator[object]:
            for item in self.history:
                yield item

        async def catch_up(self) -> None:
            pass

        @property
        def disconnected(self) -> Awaitable[None]:
            return self.push_updates()

        async def push_updates(self) -> None:
            new_message = self.handlers[0][0]
            now = datetime.now(UTC) + timedelta(seconds=1)
            fields = dict(date=now, edit_date=None, sender_id=42, fwd_from=None)
            for source in (SOURCE - 1, SOURCE):
                raw = ProtectedPost(chat_id=source, id=10, **fields)
                await new_message(SimpleNamespace(chat_id=source, message=raw))
            self.delivered.set()
            await asyncio.Future()

    async def policy(client: Telegram, source: int) -> tuple[int, bool, str]:
        assert source == SOURCE
        return 86_400, True, "fixture verified channel"

    async def run() -> None:
        client = Telegram()
        monkeypatch.setattr(ingestion, "client_for", lambda *args, **kwargs: client)
        monkeypatch.setattr(ingestion, "connected_policy", policy)
        task = asyncio.create_task(
            ingestion.run_telegram(engine, Secrets(1, "fixture"), connected=True)
        )
        try:
            await asyncio.wait_for(client.delivered.wait(), timeout=2)
            assert engine.telegram_ready
            assert len(client.handlers) == 3
            assert all(builder.chats == (SOURCE,) for _, builder in client.handlers)
            rows = engine.ledger.all("SELECT source,message,raw,outcome FROM messages")
            assert [tuple(row) for row in rows] == [
                (SOURCE, 10, "", "Telegram content protection; metadata only")
            ]
            assert not engine.ledger.active()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            engine.ledger.db.close()

    asyncio.run(run())
