"""Telethon message ingestion; startup backfill is audit-only."""

import asyncio
import hashlib
from datetime import UTC, datetime
from time import perf_counter_ns
from typing import Any

from telethon import TelegramClient, events

from ares.config import ROOT, Secrets
from ares.execution import Engine
from ares.models import Message


def client_for(secrets: Secrets) -> TelegramClient:
    if not secrets.telegram_id or not secrets.telegram_hash:
        raise ValueError("Telegram API ID and hash are required")
    directory = ROOT / "data"
    directory.mkdir(exist_ok=True)
    return TelegramClient(
        str(directory / "telegram"),
        secrets.telegram_id,
        secrets.telegram_hash,
        sequential_updates=True,
        auto_reconnect=True,
    )


def envelope(raw: Any, historical: bool) -> Message:
    received, wall = perf_counter_ns(), datetime.now(UTC)
    text = raw.raw_text or ""
    operation = "edit" if raw.edit_date else "new"
    revision_at = raw.edit_date or raw.date
    digest = hashlib.sha256(text.encode()).hexdigest()
    return Message(
        raw.chat_id,
        raw.id,
        f"{operation}:{revision_at.isoformat()}:{digest}",
        operation,
        text,
        raw.date,
        wall,
        received,
        historical or raw.fwd_from is not None,
        raw.sender_id,
    )


async def run_telegram(engine: Engine, secrets: Secrets) -> None:
    db = engine.ledger
    if not engine.settings.sources:
        db.status("telegram", "no sources configured")
        return
    if not secrets.telegram_id or not secrets.telegram_hash:
        db.status("telegram", "Telegram API credentials missing")
        return
    while True:
        client = client_for(secrets)
        live_since: datetime | None = None

        async def incoming(event: Any) -> None:
            if event.chat_id not in engine.settings.sources:
                return
            stamp = event.message.edit_date or event.message.date
            historical = live_since is None or stamp <= live_since
            engine.ingest(envelope(event.message, historical))

        async def deleted(event: Any) -> None:
            if (
                event.chat_id is not None
                and event.chat_id not in engine.settings.sources
            ):
                return
            for message_id in event.deleted_ids:
                now = datetime.now(UTC)
                engine.ingest(
                    Message(
                        event.chat_id or 0,
                        message_id,
                        "delete",
                        "delete",
                        "",
                        now,
                        now,
                        perf_counter_ns(),
                    )
                )

        client.add_event_handler(incoming, events.NewMessage())
        client.add_event_handler(incoming, events.MessageEdited())
        client.add_event_handler(deleted, events.MessageDeleted())
        try:
            await client.connect()
            if not await client.is_user_authorized():
                db.status("telegram", "session unauthorized; run Telegram login")
                return
            # Populate peer access hashes in this isolated session.
            peers = set(engine.settings.sources)
            async for dialog in client.iter_dialogs():
                peers.discard(dialog.id)
                if not peers:
                    break
            if peers:
                db.status("telegram", "configured sources missing from this account")
                return
            for source in engine.settings.sources:
                async for raw in client.iter_messages(
                    source, limit=engine.settings.startup_history
                ):
                    engine.ingest(envelope(raw, True))
            await client.catch_up()
            live_since = datetime.now(UTC).replace(microsecond=0)
            engine.telegram_ready = True
            db.status("telegram", "connected")
            await client.disconnected
        except Exception as exc:
            # Some upstream exceptions contain tokens or message contents.
            db.status("telegram", f"connection interrupted ({type(exc).__name__})")
        finally:
            engine.telegram_ready = False
            await client.disconnect()
        await asyncio.sleep(3)
