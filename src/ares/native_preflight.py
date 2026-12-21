"""Read-only ARES native deployment checks. Never starts a service."""

import asyncio
import hashlib
import sqlite3
from datetime import datetime

from ares.broker import BrokerError, Dhan
from ares.config import ROOT, Settings, load_secrets, load_settings
from ares.instruments import Instruments
from ares.models import IST
from ares.session import ledger_state
from ares.super_orders import SuperOrderAdapter
from ares.trading_calendar import resolve_session


async def preflight(
    settings: Settings | None = None, instruments: Instruments | None = None
) -> list[str]:
    settings = settings or load_settings(native=True)
    instruments = instruments or Instruments.load(
        ROOT / "data/instruments.csv",
        default_nifty_lot_size=settings.default_nifty_lot_size,
    )
    now = datetime.now(IST)
    today = now.date()
    settings = resolve_session(settings, instruments, today, now=now)
    secrets = load_secrets(native=True)
    policy = settings.live
    blockers: list[str] = []
    if not policy or not settings.normal_live_authorized:
        blockers.append(
            "Normal-order LIVE requires explicit authorization for the configured session."
        )
    if not settings.talos_broker_verified:
        blockers.append("TALOS regular-stop payload approval is required.")
    if not settings.native_startup_live:
        blockers.append(
            "LIVE startup has not been explicitly requested in the native profile."
        )
    if not settings.sources or any(
        not settings.trusted_senders.get(source) for source in settings.sources
    ):
        blockers.append(
            "Every configured LIVE Telegram source requires a verified sender allowlist."
        )
    if not secrets.control:
        blockers.append("Dashboard control secret is unavailable.")
    if (
        not policy
        or not policy.expiry
        or policy.expiry < today
        or not any(row.expiry == policy.expiry for row in instruments.by_id.values())
    ):
        blockers.append(
            "The configured LIVE expiry is unavailable in the instrument master."
        )
    native = ledger_state(
        ROOT / "data/ares-native.sqlite3", live_only=settings.native_unattended
    )
    shadow = ledger_state(ROOT / "data/ares.sqlite3")
    expected = hashlib.sha256(settings.native_live_account.encode()).hexdigest()
    if (
        not native.flat
        or shadow.has_live_orders
        or (not shadow.flat and not settings.native_unattended)
    ):
        blockers.append("ARES has outstanding exposure, orders or ownership evidence.")
    if native.binding != expected or shadow.binding == expected:
        blockers.append("The native ledger is not isolated to its configured account.")
        return blockers
    if (
        not secrets.dhan_token
        or not secrets.dhan_id
        or secrets.dhan_id != settings.native_live_account
    ):
        blockers.append(
            "Dhan order-access and source-IP checks could not run: the native connection is unavailable."
        )
        return blockers
    if not policy:
        return blockers
    broker = Dhan(
        secrets.dhan_id,
        secrets.dhan_token,
        settings.order_rps,
        read_only=True,
        account_read=True,
    )
    try:
        await broker.verify_profile()
        await broker.verify_order_access()
        if await broker.available_balance() is None:
            blockers.append("Dhan fundlimit did not verify positive available capital.")
        scoped = policy.exclusive_intraday
        positions, orders = await broker.account(intraday_only=scoped)
        adapter = SuperOrderAdapter(
            broker, approved_account=settings.native_live_account, intraday_only=scoped
        )
        if positions or orders or await adapter.active_parents():
            blockers.append(
                "The configured broker scope has open positions or working orders."
            )
    except BrokerError as exc:
        blockers.append(str(exc))
    finally:
        await broker.http.aclose()
    return blockers


def main() -> None:
    try:
        blockers = asyncio.run(preflight())
    except (OSError, ValueError, sqlite3.Error) as exc:
        blockers = [
            f"ARES could not complete local deployment checks ({type(exc).__name__})."
        ]
    for blocker in blockers:
        print(blocker)
    if blockers:
        raise SystemExit(1)
    print(
        "Native deployment preflight passed: ledger ownership, account scope and Dhan source IP."
    )


if __name__ == "__main__":
    main()
