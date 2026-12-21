"""Confirm ARES exposure before the Windows launcher ends a session."""

import argparse
import asyncio
import hashlib
import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from ares.broker import BrokerError, Dhan
from ares.config import ROOT, load_secrets, load_settings
from ares.ledger import ACTIVE, PENDING, connect_db
from ares.super_orders import SuperOrderAdapter


@dataclass(frozen=True)
class LedgerState:
    flat: bool
    has_live_orders: bool = False
    binding: str = ""


def ledger_state(path: Path, *, live_only: bool = False) -> LedgerState:
    with closing(connect_db(path, read_only=True)) as db:
        db.execute("BEGIN")
        scope = "AND coalesce(mode,'')!='SHADOW'" if live_only else ""
        active = db.execute(
            f"SELECT 1 FROM ownership WHERE (remaining<>0 OR state IN {ACTIVE}) {scope} LIMIT 1"
        ).fetchone()
        amendment = (
            "OR orders.pending_quantity IS NOT NULL"
            if any(
                row["name"] == "pending_quantity"
                for row in db.execute("PRAGMA table_info(orders)")
            )
            else ""
        )
        pending = db.execute(
            f"""SELECT 1 FROM orders LEFT JOIN trades ON trades.id=orders.trade
                WHERE (orders.status IN {PENDING} {amendment})
                {scope} LIMIT 1"""
        ).fetchone()
        live = db.execute(
            """SELECT 1 FROM orders LEFT JOIN trades ON trades.id=orders.trade
               WHERE coalesce(trades.mode,'')!='SHADOW'
               UNION ALL SELECT 1 FROM trades WHERE coalesce(mode,'')!='SHADOW'
                   AND state IN ('ENTRY','OPEN','EXIT') LIMIT 1"""
        ).fetchone()
        linked = None
        if db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='super_order_attempts'"
        ).fetchone():
            linked = db.execute(
                """SELECT 1 FROM super_order_attempts a WHERE a.parent_id IS NULL OR
                   3<>(SELECT count(*) FROM super_order_legs l WHERE l.entry=a.entry
                       AND l.status IN ('TRADED','CANCELLED','REJECTED','EXPIRED'))
                   LIMIT 1"""
            ).fetchone()
        binding = db.execute(
            "SELECT value FROM status WHERE key='dhan_account'"
        ).fetchone()
        return LedgerState(
            not (active or pending or linked),
            bool(live or linked),
            binding[0] if binding else "",
        )


async def broker_flat(binding: str) -> bool:
    if not binding:
        return False
    settings = load_settings(native=True)
    secrets = load_secrets(native=True)
    if (
        not settings.live
        or not secrets.dhan_id
        or not secrets.dhan_token
        or secrets.dhan_id != settings.native_live_account
        or hashlib.sha256(secrets.dhan_id.encode()).hexdigest() != binding
    ):
        return False
    dhan = Dhan(
        secrets.dhan_id,
        secrets.dhan_token,
        settings.order_rps,
        read_only=True,
        account_read=True,
    )
    try:
        await dhan.verify_profile()
        scoped = settings.live.exclusive_intraday
        positions, orders = await dhan.account(intraday_only=scoped)
        adapter = SuperOrderAdapter(
            dhan, approved_account=settings.native_live_account, intraday_only=scoped
        )
        return not (positions or orders or await adapter.active_parents())
    finally:
        await dhan.http.aclose()


async def session_state(profile: str) -> dict[str, bool]:
    shadow_ok = native_ok = False
    unattended = False
    if profile == "native":
        try:
            unattended = load_settings(native=True).native_unattended
        except (OSError, ValueError):
            pass
    try:
        shadow = ledger_state(ROOT / "data/ares.sqlite3")
        shadow_ok = not shadow.has_live_orders and (shadow.flat or unattended)
    except (OSError, ValueError, sqlite3.Error):
        pass
    path = ROOT / "data/ares-native.sqlite3"
    try:
        if not path.exists() and profile == "shadow":
            native_ok = True
        else:
            native = ledger_state(path, live_only=unattended)
            native_ok = native.flat and (
                (profile == "shadow" and not native.has_live_orders)
                or await broker_flat(native.binding)
            )
    except (BrokerError, OSError, ValueError, sqlite3.Error):
        pass
    return {"shadow_flat": shadow_ok, "native_flat": native_ok}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("profile", choices=("shadow", "native"))
    profile = parser.parse_args().profile
    print(json.dumps(asyncio.run(session_state(profile))))


if __name__ == "__main__":
    main()
