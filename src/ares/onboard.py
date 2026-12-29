"""Telegram session setup only. Credential files are never written."""

import argparse
import asyncio
import csv
import json
import logging
import re
import subprocess
import warnings
from getpass import GetPassWarning, getpass
from io import StringIO
from pathlib import Path

from telethon.tl import functions, types

from ares.config import PRIVATE, ROOT, Secrets, load_secrets, load_settings
from ares.ingestion import client_for, connected_channel_title
from ares.main import exclusive


def protect_private() -> None:
    PRIVATE.mkdir(parents=True, exist_ok=True)
    identity = subprocess.check_output(
        ["whoami.exe", "/user", "/fo", "csv", "/nh"], text=True
    )
    sid = next(csv.reader(StringIO(identity.strip())))[1]
    if not re.fullmatch(r"S-[0-9-]+", sid):
        raise ValueError("Windows account SID unavailable")
    subprocess.run(
        ["icacls.exe", str(PRIVATE), "/inheritance:r", "/grant:r", f"*{sid}:(OI)(CI)F"],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def atomic_write(path: Path, contents: str) -> None:
    pending = path.with_suffix(path.suffix + ".new")
    pending.write_text(contents, encoding="utf-8")
    pending.replace(path)


async def authenticate(creds: Secrets) -> dict:
    title = connected_channel_title()
    if title is None:
        title = getpass("Exact private Telegram channel title: ")
        if not title.strip():
            raise ValueError("private Telegram channel title is required")
    client = client_for(creds, private=True)
    client.session.save_entities = False
    try:
        async with asyncio.timeout(150):
            await client.connect()
        if not await client.is_user_authorized():
            await client.start(
                phone=lambda: getpass("Telegram phone number with country code: "),
                code_callback=lambda: getpass("Telegram sign-in code: "),
                password=lambda: getpass("Telegram two-step password: "),
            )
        matches = []
        async for dialog in client.iter_dialogs():
            entity = dialog.entity
            if (
                dialog.name == title
                and isinstance(entity, types.Channel)
                and entity.broadcast
                and not entity.left
                and not entity.username
                and not any(alias.active for alias in (entity.usernames or []))
            ):
                matches.append(dialog)
        if len(matches) != 1:
            raise ValueError(
                "expected exactly one joined private channel with the exact ARES title"
            )
        target = matches[0]
        details = await client(
            functions.channels.GetFullChannelRequest(target.input_entity)
        )
        client.session.save_entities = True
        client.session.process_entities([target.entity])
        client.session.save()
        return {
            "id": target.id,
            "title": target.name,
            "private_broadcast": True,
            "subscribers": details.full_chat.participants_count,
            "retention_seconds": details.full_chat.ttl_period,
            "protected_content": bool(target.entity.noforwards),
        }
    finally:
        await client.disconnect()


def configure_channel(channel: dict) -> None:
    path = ROOT / "config/local.toml"
    existing = load_settings().sources
    expected = {channel["id"]: "ares_provisional"}
    if existing and existing != expected:
        raise ValueError("existing local sources differ from the verified ARES channel")
    if not existing:
        if not path.exists():
            path.write_bytes((ROOT / "config/example.toml").read_bytes())
        source = (
            f'\n[[sources]]\nchat_id = {channel["id"]}\nparser = "ares_provisional"\n'
        )
        atomic_write(path, path.read_text(encoding="utf-8") + source)
    atomic_write(ROOT / "data/channel.json", json.dumps(channel) + "\n")


def main() -> None:
    # Reject legacy arguments before filesystem, authentication or network access.
    argparse.ArgumentParser(
        description="Verify an already provisioned Telegram session. Dhan onboarding is disabled."
    ).parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    warnings.simplefilter("error", GetPassWarning)
    try:
        with exclusive(ROOT / "data/onboarding.lock"):
            creds = load_secrets()
            if not creds.telegram_id or not creds.telegram_hash:
                raise ValueError("Telegram credentials must already be provisioned")
            protect_private()
            configure_channel(asyncio.run(authenticate(creds)))
            print("Telegram authenticated and the exact ARES channel was verified.")
    except (
        OSError,
        RuntimeError,
        ValueError,
        subprocess.SubprocessError,
        GetPassWarning,
    ) as exc:
        print(f"Setup incomplete ({type(exc).__name__}).")
    except KeyboardInterrupt:
        print("\nSetup window closed.")


if __name__ == "__main__":
    main()
