"""Telethon push delivery with bounded, cursor-based recovery."""

import asyncio
import hashlib
import json
import logging
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from time import perf_counter_ns
from typing import Any, Protocol

from telethon import TelegramClient, errors, events, utils
from telethon.tl import functions, types

from ares.config import PRIVATE, ROOT, Secrets
from ares.execution import Engine
from ares.ledger import utc
from ares.models import Message
from ares.providers import JITU
from ares.runtime_log import lifecycle

CAPTURE_RETENTION = 86_400
HISTORY_INTERVAL = 5
HISTORY_BATCH = 100
REQUEST_TIMEOUT = 12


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
    raw: Any,
    historical: bool,
    retention: int | None = None,
    protected: bool = False,
    *,
    recovered: bool = False,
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
        recovered and not omitted and raw.fwd_from is None,
        getattr(raw, "reply_to_msg_id", None),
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


class HistoryReader(Protocol):
    def iter_messages(
        self, source: int, *, min_id: int, reverse: bool, limit: int
    ) -> AsyncIterator[Any]: ...


async def recover_messages(
    engine: Engine,
    client: HistoryReader,
    source: int,
    policy: tuple[int, bool],
    *,
    peer: Any = None,
) -> None:
    """Advance only over messages enumerated from Telegram and handled by the ledger."""
    db = engine.ledger
    key = f"telegram_cursor_{source}"
    cursor = int(db.setting(key, "0"))
    examined = recovered = 0
    async with asyncio.timeout(REQUEST_TIMEOUT):
        async for raw in client.iter_messages(
            peer if peer is not None else source,
            min_id=cursor,
            reverse=True,
            limit=HISTORY_BATCH,
        ):
            outcome = engine.ingest(envelope(raw, False, *policy, recovered=True))
            if outcome == "research ingestion failed":
                raise RuntimeError("research ledger unavailable")
            if outcome != "duplicate revision":
                recovered += 1
            cursor = raw.id
            db.status(key, str(cursor))
            examined += 1
    if recovered and source != JITU:
        count = int(db.setting("telegram_recovered_count", "0")) + recovered
        db.status("telegram_recovered_count", str(count))
        lifecycle(
            "telegram_delivery_gap", logging.WARNING, recovered=recovered, cursor=cursor
        )
    db.status(
        "telegram_gap_check",
        f"History checked {utc()} · {examined} examined · {recovered} recovered"
        + (" · batch limit reached" if examined == HISTORY_BATCH else ""),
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
    retry_delay = 3
    while True:
        client = client_for(secrets, private=connected)
        if connected:
            client.session.save_entities = False
        research_task: asyncio.Task[None] | None = None
        live_since: datetime | None = None
        policies: dict[int, tuple[int, bool]] = {}

        async def incoming(event: Any) -> None:
            if event.chat_id not in sources:
                return
            if connected and event.chat_id not in policies:
                return
            stamp = event.message.edit_date or event.message.date
            historical = live_since is None or stamp < live_since
            db.status(
                "jitu_last_delivery"
                if event.chat_id == JITU
                else "telegram_last_delivery",
                utc(),
            )
            engine.ingest(
                envelope(
                    event.message,
                    historical,
                    *policies.get(event.chat_id, (None, False)),
                    recovered=connected and historical,
                )
            )

        async def deleted(event: Any) -> None:
            if connected and event.chat_id not in policies:
                return
            if event.chat_id is not None and event.chat_id not in sources:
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

        sources = engine.providers if connected else engine.settings.sources
        chats = tuple(sources) if connected else None
        client.add_event_handler(incoming, events.NewMessage(chats=chats))
        client.add_event_handler(incoming, events.MessageEdited(chats=chats))
        client.add_event_handler(deleted, events.MessageDeleted(chats=chats))
        try:
            await asyncio.wait_for(client.connect(), REQUEST_TIMEOUT)
            if not await asyncio.wait_for(client.is_user_authorized(), REQUEST_TIMEOUT):
                db.status("telegram", "session unauthorized; run Telegram login")
                return
            if connected:
                for source in engine.settings.sources:
                    ttl, protected, descriptor = await asyncio.wait_for(
                        connected_policy(client, source), REQUEST_TIMEOUT
                    )
                    policies[source] = ttl, protected
                    db.status("channel", descriptor)
                    db.status(
                        "capture_permissions",
                        "metadata only"
                        if protected
                        else (
                            "native revision history"
                            if db.retain_revisions
                            else f"text for up to {ttl} seconds"
                        ),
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
                key = f"telegram_cursor_{source}"
                if connected and db.setting(key):
                    continue
                count = newest = 0
                async with asyncio.timeout(REQUEST_TIMEOUT):
                    async for raw in client.iter_messages(
                        source, limit=engine.settings.startup_history
                    ):
                        engine.ingest(
                            envelope(
                                raw,
                                True,
                                *policies.get(source, (None, False)),
                                recovered=connected,
                            )
                        )
                        newest = max(newest, raw.id)
                        count += 1
                if connected:
                    db.status(key, str(newest))
                    db.status(
                        "history",
                        f"{count} retained messages observed on initial backfill",
                    )
            await asyncio.wait_for(client.catch_up(), REQUEST_TIMEOUT)
            live_since = datetime.now(UTC).replace(microsecond=0)
            engine.telegram_ready = True
            db.status("telegram", "connected")
            if not connected:
                await client.disconnected
            else:

                async def secondary() -> None:
                    if JITU not in engine.providers:
                        return
                    while True:
                        try:
                            if JITU not in policies:
                                try:
                                    peer = await client.get_input_entity(JITU)
                                except ValueError:
                                    async for dialog in client.iter_dialogs():
                                        if dialog.id == JITU:
                                            peer = dialog.input_entity
                                            break
                                    else:
                                        raise ValueError(
                                            "Jitu subscription unavailable"
                                        )
                                info = await asyncio.wait_for(
                                    client(
                                        functions.channels.GetFullChannelRequest(peer)
                                    ),
                                    REQUEST_TIMEOUT,
                                )
                                channel = next(
                                    x
                                    for x in info.chats
                                    if isinstance(x, types.Channel)
                                    and utils.get_peer_id(x) == JITU
                                )
                                if (
                                    not channel.broadcast
                                    or channel.left
                                    or channel.title != engine.providers[JITU].name
                                ):
                                    raise ValueError("secondary identity mismatch")
                                policies[JITU] = (
                                    info.full_chat.ttl_period or CAPTURE_RETENTION,
                                    bool(channel.noforwards),
                                )
                                if channel.noforwards:
                                    with db.db:
                                        db.write(
                                            "UPDATE messages SET raw='',event='{}',erase_at=NULL WHERE source=?",
                                            (JITU,),
                                        )
                                last = 0
                                if not db.setting(f"telegram_cursor_{JITU}"):
                                    async for item in client.iter_messages(
                                        peer, limit=engine.settings.startup_history
                                    ):
                                        if (
                                            engine.ingest(
                                                envelope(item, True, *policies[JITU])
                                            )
                                            == "research ingestion failed"
                                        ):
                                            raise RuntimeError(
                                                "research ledger unavailable"
                                            )
                                        await asyncio.sleep(0)
                                        last = max(last, item.id)
                                    db.status(f"telegram_cursor_{JITU}", str(last))
                                db.status("jitu_health", "connected")
                            await recover_messages(
                                engine, client, JITU, policies[JITU], peer=peer
                            )
                        except Exception as exc:
                            policies.pop(JITU, None)
                            db.status("jitu_health", type(exc).__name__)
                        await asyncio.sleep(HISTORY_INTERVAL)

                research_task = asyncio.create_task(secondary())
                disconnected = client.disconnected
                while True:
                    done, _ = await asyncio.wait(
                        (disconnected,), timeout=HISTORY_INTERVAL
                    )
                    if done:
                        await disconnected
                        break
                    for primary in engine.settings.sources:
                        await recover_messages(
                            engine, client, primary, policies[primary]
                        )
                    retry_delay = 3
        except errors.FloodWaitError as exc:
            retry_delay = max(retry_delay, int(exc.seconds))
            db.status(
                "telegram",
                "history check rate limited; delivery not independently verified",
            )
        except Exception as exc:
            # Some upstream exceptions contain tokens or message contents.
            db.status("telegram", f"connection interrupted ({type(exc).__name__})")
            lifecycle("telegram_interrupted", logging.WARNING, error=type(exc).__name__)
        finally:
            if research_task:
                research_task.cancel()
                await asyncio.gather(research_task, return_exceptions=True)
            engine.telegram_ready = False
            try:
                await asyncio.wait_for(client.disconnect(), REQUEST_TIMEOUT)
            except (OSError, TimeoutError) as exc:
                lifecycle(
                    "telegram_disconnect_unconfirmed",
                    logging.WARNING,
                    error=type(exc).__name__,
                )
        await asyncio.sleep(retry_delay)
        retry_delay = min(retry_delay * 2, 30)
