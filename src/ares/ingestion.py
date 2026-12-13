"""Telethon message ingestion; startup backfill is audit-only."""

import asyncio
import hashlib
import json
from datetime import UTC, datetime, timedelta
from time import perf_counter_ns
from typing import Any

from telethon import TelegramClient, events, utils
from telethon.tl import functions, types

from ares.config import PRIVATE, ROOT, Secrets
from ares.execution import Engine
from ares.models import Message

CAPTURE_RETENTION = 86_400


def connected_channel_title(source: int | None = None) -> str | None:
    """Read the verified channel title from the project-local setup record."""
    try:
        channel = json.loads((ROOT / "data/channel.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (UnicodeError, json.JSONDecodeError):
        raise ValueError("invalid local Telegram channel setup record") from None
    if (
        not isinstance(channel, dict)
        or channel.get("private_broadcast") is not True
        or type(channel.get("id")) is not int
        or not isinstance(title := channel.get("title"), str)
        or not title.strip()
    ):
        raise ValueError("invalid local Telegram channel setup record")
    if source is not None and channel["id"] != source:
        raise ValueError(
            "local Telegram channel setup does not match the configured source"
        )
    return title


def client_for(secrets: Secrets, *, private: bool = False) -> TelegramClient:
    if not secrets.telegram_id or not secrets.telegram_hash:
        raise ValueError("Telegram API ID and hash are required")
    directory = PRIVATE if private else ROOT / "data"
    directory.mkdir(parents=True, exist_ok=True)
    return TelegramClient(
        str(directory / "telegram"),
        secrets.telegram_id,
        secrets.telegram_hash,
        sequential_updates=True,
        auto_reconnect=not private,
    )


def envelope(
    raw: Any, historical: bool, retention: int | None = None, protected: bool = False
) -> Message:
    received, wall = perf_counter_ns(), datetime.now(UTC)
    protected = protected or (
        retention is not None and bool(getattr(raw, "noforwards", False))
    )
    if retention is not None:
        individual_ttl = getattr(raw, "ttl_period", None)
        if individual_ttl:
            retention = min(retention, individual_ttl)
    erase_at = (
        raw.date + timedelta(seconds=retention) if retention is not None else None
    )
    omitted = protected or (erase_at is not None and erase_at <= wall)
    text = "" if omitted else raw.raw_text or ""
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
        erase_at,
        protected,
    )


async def connected_policy(
    client: TelegramClient, source: int
) -> tuple[int, bool, str]:
    title = connected_channel_title(source)
    if title is None:
        raise ValueError("complete local Telegram channel setup first")
    peer = await client.get_input_entity(source)
    details = await client(functions.channels.GetFullChannelRequest(peer))
    channel = next(
        (
            row
            for row in details.chats
            if isinstance(row, types.Channel) and utils.get_peer_id(row) == source
        ),
        None,
    )
    if (
        channel is None
        or channel.title != title
        or not channel.broadcast
        or channel.left
        or channel.username
        or any(alias.active for alias in (channel.usernames or []))
    ):
        raise ValueError("configured channel failed the private ARES identity check")
    ttl = details.full_chat.ttl_period
    subscribers = details.full_chat.participants_count
    descriptor = f"{title} ({source}), private broadcast"
    if subscribers is not None:
        descriptor += f", {subscribers} subscribers"
    if ttl:
        descriptor += f", Telegram TTL {ttl} seconds"
    return (
        min(ttl or CAPTURE_RETENTION, CAPTURE_RETENTION),
        bool(channel.noforwards),
        descriptor,
    )


async def run_telegram(
    engine: Engine, secrets: Secrets, *, connected: bool = False
) -> None:
    db = engine.ledger
    if not engine.settings.sources:
        db.status("telegram", "no sources configured")
        return
    if not secrets.telegram_id or not secrets.telegram_hash:
        db.status("telegram", "Telegram API credentials missing")
        return
    if connected and len(engine.settings.sources) != 1:
        db.status(
            "telegram", "connected SHADOW requires exactly one verified ARES source"
        )
        return
    while True:
        client = client_for(secrets, private=connected)
        if connected:
            client.session.save_entities = False
        live_since: datetime | None = None
        policies: dict[int, tuple[int, bool]] = {}

        async def incoming(event: Any) -> None:
            if event.chat_id not in engine.settings.sources:
                return
            if connected and event.chat_id not in policies:
                return
            stamp = event.message.edit_date or event.message.date
            historical = live_since is None or stamp <= live_since
            engine.ingest(
                envelope(
                    event.message,
                    historical,
                    *policies.get(event.chat_id, (None, False)),
                )
            )

        async def deleted(event: Any) -> None:
            if connected and event.chat_id not in policies:
                return
            if (
                event.chat_id is not None
                and event.chat_id not in engine.settings.sources
            ):
                return
            for message_id in event.deleted_ids:
                if connected:
                    db.redact_message(event.chat_id, message_id)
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

        chats = tuple(engine.settings.sources) if connected else None
        client.add_event_handler(incoming, events.NewMessage(chats=chats))
        client.add_event_handler(incoming, events.MessageEdited(chats=chats))
        client.add_event_handler(deleted, events.MessageDeleted(chats=chats))
        try:
            await client.connect()
            if not await client.is_user_authorized():
                db.status("telegram", "session unauthorized; run Telegram login")
                return
            if connected:
                source = next(iter(engine.settings.sources))
                ttl, protected, descriptor = await connected_policy(client, source)
                policies[source] = ttl, protected
                db.status("channel", descriptor)
                db.status(
                    "capture_permissions",
                    "metadata only" if protected else f"text for up to {ttl} seconds",
                )
                if protected:
                    with db.db:
                        db.write(
                            "UPDATE messages SET raw='',event='{}',erase_at=NULL WHERE source=?",
                            (source,),
                        )
            else:
                # Populate peer access hashes in this isolated session.
                peers = set(engine.settings.sources)
                async for dialog in client.iter_dialogs():
                    peers.discard(dialog.id)
                    if not peers:
                        break
                if peers:
                    db.status(
                        "telegram", "configured sources missing from this account"
                    )
                    return
            for source in engine.settings.sources:
                count = 0
                async for raw in client.iter_messages(
                    source, limit=engine.settings.startup_history
                ):
                    engine.ingest(
                        envelope(raw, True, *policies.get(source, (None, False)))
                    )
                    count += 1
                if connected:
                    db.status(
                        "history",
                        f"{count} retained messages observed on latest backfill",
                    )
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
