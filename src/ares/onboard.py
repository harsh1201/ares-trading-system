"""Interactive local credential entry for ARES."""

import argparse
import asyncio
import csv
import json
import logging
import re
import secrets
import subprocess
import warnings
from dataclasses import replace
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


def save_creds(value: Secrets) -> None:
    values = {
        "ARES_TELEGRAM_API_ID": str(value.telegram_id or ""),
        "ARES_TELEGRAM_API_HASH": value.telegram_hash,
        "ARES_DHAN_CLIENT_ID": value.dhan_id,
        "ARES_DHAN_ACCESS_TOKEN": value.dhan_token,
        "ARES_CONTROL_SECRET": value.control or secrets.token_urlsafe(32),
    }
    if any("\r" in field or "\n" in field for field in values.values()):
        raise ValueError("credentials must be single-line values")
    atomic_write(PRIVATE / ".env", "".join(f"{k}={v}\n" for k, v in values.items()))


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
    parser = argparse.ArgumentParser()
    parser.add_argument("--native-dhan", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    warnings.simplefilter("error", GetPassWarning)
    print("ARES credential setup. Credentials and codes are hidden as you type.")
    print(
        "Enter them here in this local window only. Leave an unavailable credential blank."
    )
    try:
        with exclusive(ROOT / "data/onboarding.lock"):
            protect_private()
            if args.native_dhan:
                account = load_settings(native=True).native_live_account
                token = getpass("Native Dhan access token: ").strip()
                if not account or not re.fullmatch(
                    r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", token
                ):
                    raise ValueError("configured native account and JWT are required")
                atomic_write(
                    PRIVATE / ".env.native",
                    f"ARES_DHAN_CLIENT_ID={account}\nARES_DHAN_ACCESS_TOKEN={token}\n",
                )
                print("Native Dhan token saved in the local private profile.")
                return
            creds = load_secrets()
            try:
                api_id = getpass(
                    "Telegram API ID (Enter to keep the current value): "
                ).strip()
                api_hash = getpass(
                    "Telegram API hash (Enter to keep the current value): "
                ).strip()
                if (
                    api_id.isdecimal()
                    and int(api_id) > 0
                    and re.fullmatch(r"[a-fA-F0-9]{32}", api_hash)
                ):
                    pending = replace(
                        creds, telegram_id=int(api_id), telegram_hash=api_hash
                    )
                elif not api_id and not api_hash:
                    pending = creds
                else:
                    raise ValueError(
                        "provide both a numeric API ID and 32-character API hash"
                    )
                if pending.telegram_id and pending.telegram_hash:
                    channel = asyncio.run(authenticate(pending))
                    configure_channel(channel)
                    save_creds(pending)
                    creds = load_secrets()
                    print(
                        "Telegram authenticated and the exact ARES channel was verified."
                    )
                else:
                    print("Telegram setup skipped.")
            except Exception as exc:
                print(f"Telegram setup incomplete ({type(exc).__name__}).")
            dhan_id = getpass("Dhan client ID (Enter to skip): ").strip()
            dhan_token = (
                getpass("Dhan API access token (Enter to skip): ").strip()
                if dhan_id
                else ""
            )
            if dhan_id and dhan_token:
                save_creds(replace(creds, dhan_id=dhan_id, dhan_token=dhan_token))
                print("Dhan credentials saved locally for read-only verification.")
            elif dhan_id:
                print("Dhan setup incomplete. Both values are required.")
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
