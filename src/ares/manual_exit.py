"""Reconcile an explicitly identified, fully closed native position without broker writes."""

import argparse
import asyncio
import hashlib
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from ares.broker import SEGMENT, BrokerError, Dhan, snapshot_order
from ares.config import ROOT, load_secrets, load_settings
from ares.ledger import ACTIVE, PENDING, connect_db
from ares.main import exclusive
from ares.models import IST, Fill, Side, Snapshot, Ticket
from ares.super_orders import SuperOrderAdapter


def require(condition: bool, reason: str) -> None:
    if not condition:
        raise ValueError(reason)


def candidate(db: sqlite3.Connection, correlation: str, broker_id: str) -> sqlite3.Row:
    require(
        db.execute(
            "SELECT 1 FROM status WHERE key='paused' AND value='true'"
        ).fetchone()
        is not None,
        "Pause new entries before reconciliation.",
    )
    rows = db.execute(
        f"""SELECT t.*,o.id AS entry_id,o.price AS entry_limit,o.broker_id AS entry_broker
            FROM trades t JOIN orders o ON o.trade=t.id
            WHERE t.state IN {ACTIVE} AND t.mode='LIVE' AND t.normal_order=1
              AND t.product='INTRADAY' AND t.close_all=1 AND o.side='BUY'
              AND o.id=? AND o.broker_id=? AND o.status='UNCERTAIN'""",
        (correlation, broker_id),
    ).fetchall()
    require(
        len(rows) == 1,
        "Original unresolved native entry and close intent are required.",
    )
    row = rows[0]
    require(
        db.execute(
            "SELECT count(*) FROM orders WHERE trade=?", (row["id"],)
        ).fetchone()[0]
        == 1
        and db.execute(
            f"SELECT 1 FROM ownership WHERE id<>? AND (remaining<>0 OR state IN {ACTIVE})",
            (row["id"],),
        ).fetchone()
        is None
        and db.execute(
            f"SELECT 1 FROM orders WHERE id<>? AND status IN {PENDING}", (correlation,)
        ).fetchone()
        is None,
        "The incident must be the only unresolved order and exposure.",
    )
    return row


async def confirmed_times(broker: Dhan, snapshot: Snapshot) -> dict[str, datetime]:
    rows = await broker.request("GET", f"trades/{snapshot.order_id}")
    require(
        isinstance(rows, list) and len(rows) == len(snapshot.fills),
        "Trade book changed.",
    )
    confirmed = {fill.id: fill for fill in snapshot.fills}
    times = {}
    for row in rows:
        key = str(row["exchangeTradeId"])
        require(
            str(row["orderId"]) == snapshot.order_id
            and key not in times
            and confirmed.get(key)
            == Fill(key, int(row["tradedQuantity"]), Decimal(str(row["tradedPrice"]))),
            "Broker fill identity or economics changed.",
        )
        stamp = datetime.fromisoformat(row["exchangeTime"])
        times[key] = (stamp if stamp.tzinfo else stamp.replace(tzinfo=IST)).astimezone(
            UTC
        )
    return times


async def evidence(
    broker: Dhan, account: str, row: sqlite3.Row, sell_id: str
) -> tuple[Snapshot, Snapshot, dict[str, datetime], dict[str, datetime]]:
    await broker.verify_profile()
    buy_id = row["entry_broker"]
    buy_detail = snapshot_order(await broker.request("GET", f"orders/{buy_id}"))
    sell_detail = snapshot_order(await broker.request("GET", f"orders/{sell_id}"))
    require(
        all(
            str(item.get("dhanClientId")) == account
            for item in (buy_detail, sell_detail)
        )
        and buy_detail.get("orderType") == "LIMIT"
        and Decimal(str(buy_detail["price"])) == Decimal(row["entry_limit"])
        and sell_detail.get("orderType") == "MARKET"
        and sell_detail.get("correlationId") == "NA",
        "Broker evidence does not identify the original limit BUY and a manual market SELL.",
    )
    quantity = row["requested"]
    security = row["security"]
    buy_ticket = Ticket(
        row["entry_id"],
        security,
        Side.BUY,
        quantity,
        Decimal(row["entry_limit"]),
        "INTRADAY",
    )
    sell_ticket = Ticket("NA", security, Side.SELL, quantity, Decimal(0), "INTRADAY")
    buy = await broker.snapshot(buy_ticket, buy_id)
    original = await broker.snapshot(buy_ticket, None)
    sell = await broker.snapshot(sell_ticket, sell_id)
    require(
        (buy.order_id, buy.status, buy.fills)
        == (original.order_id, original.status, original.fills)
        and buy.status == sell.status == "TRADED",
        "Both broker lookups must agree on the filled buy and the manual sell must be fully filled.",
    )
    buy_times = await confirmed_times(broker, buy)
    sell_times = await confirmed_times(broker, sell)
    require(
        bool(buy_times)
        and bool(sell_times)
        and max(buy_times.values()) <= min(sell_times.values())
        and all(
            t.astimezone(IST).date().isoformat() == row["day"]
            for t in (*buy_times.values(), *sell_times.values())
        ),
        "Broker fills do not match the incident trading day and chronology.",
    )
    day_orders = await broker.request("GET", "orders")
    require(
        isinstance(day_orders, list)
        and sorted(
            str(item["orderId"])
            for item in day_orders
            if str(item.get("securityId")) == security
            and item.get("exchangeSegment") == SEGMENT
            and item.get("productType") == "INTRADAY"
        )
        == sorted((buy_id, sell_id)),
        "Additional broker orders prevent unambiguous attribution on this contract.",
    )
    positions, working = await broker.account(intraday_only=True)
    native = SuperOrderAdapter(broker, approved_account=account, intraday_only=True)
    require(
        not positions and not working and not await native.active_parents(),
        "MOM INTRADAY scope is not confirmed flat with zero working orders or linked legs.",
    )
    return buy, sell, buy_times, sell_times


def record(
    db: sqlite3.Connection,
    row: sqlite3.Row,
    buy: Snapshot,
    sell: Snapshot,
    buy_times: dict[str, datetime],
    sell_times: dict[str, datetime],
) -> None:
    entry = row["entry_id"]
    sell_key = f"manual-exit-{sell.order_id}"
    with db:
        db.execute("BEGIN IMMEDIATE")
        candidate(db, entry, buy.order_id)
        require(
            db.execute(
                "SELECT 1 FROM orders WHERE broker_id=?", (sell.order_id,)
            ).fetchone()
            is None,
            "This broker sell is already attributed in the ledger.",
        )
        known = {f.id: (f.quantity, f.price) for f in buy.fills}
        for item in db.execute("SELECT * FROM fills WHERE order_id=?", (entry,)):
            require(
                known.get(item["fill_id"])
                == (item["quantity"], Decimal(item["price"])),
                "Existing entry fills disagree with the broker.",
            )
        db.execute(
            "UPDATE orders SET status='TRADED',broker_status='TRADED',note=? WHERE id=?",
            ("Original BUY verified from Dhan trade book", entry),
        )
        db.execute(
            """INSERT INTO orders(id,trade,side,quantity,status,broker_id,broker_status,created_at,note)
               VALUES (?,?,'SELL',?,'TRADED',?,'TRADED',?,?)""",
            (
                sell_key,
                row["id"],
                row["requested"],
                sell.order_id,
                min(sell_times.values()).isoformat(),
                "Operator manual market exit verified from Dhan trade book",
            ),
        )
        for key, snapshot, times in (
            (entry, buy, buy_times),
            (sell_key, sell, sell_times),
        ):
            db.executemany(
                "INSERT INTO fills VALUES (?,?,?,?,?) ON CONFLICT(order_id,fill_id) DO NOTHING",
                (
                    (
                        key,
                        fill.id,
                        fill.quantity,
                        str(fill.price),
                        times[fill.id].isoformat(),
                    )
                    for fill in snapshot.fills
                ),
            )
        flat = db.execute(
            "SELECT bought,sold,remaining FROM ownership WHERE id=?", (row["id"],)
        ).fetchone()
        require(
            tuple(flat) == (row["requested"], row["requested"], 0),
            "Fill totals do not reconcile.",
        )
        db.execute(
            """UPDATE trades SET state='CLOSED',exit_trigger='manual broker exit',
               note='Operator manual exit reconciled from broker fills',unprotected_since=NULL
               WHERE id=?""",
            (row["id"],),
        )


async def reconcile(
    path: Path, entry: str, buy_id: str, sell_id: str, apply: bool
) -> None:
    settings, secrets = load_settings(native=True), load_secrets(native=True)
    account = settings.native_live_account
    require(
        settings.live is not None
        and settings.live.exclusive_intraday
        and bool(account and account == secrets.dhan_id and secrets.dhan_token),
        "Exclusive native INTRADAY account binding is unavailable.",
    )
    with closing(connect_db(path, read_only=True)) as db:
        binding = db.execute(
            "SELECT value FROM status WHERE key='dhan_account'"
        ).fetchone()
        require(
            bool(
                binding and binding[0] == hashlib.sha256(account.encode()).hexdigest()
            ),
            "Ledger account binding mismatch.",
        )
        row = candidate(db, entry, buy_id)
        require(
            db.execute("SELECT 1 FROM orders WHERE broker_id=?", (sell_id,)).fetchone()
            is None,
            "Broker sell is already attributed.",
        )
    broker = Dhan(
        account,
        secrets.dhan_token,
        settings.order_rps,
        read_only=True,
        account_read=True,
    )
    try:
        buy, sell, buy_times, sell_times = await evidence(broker, account, row, sell_id)
    finally:
        await broker.http.aclose()
    gross = sum(f.quantity * f.price for f in sell.fills) - sum(
        f.quantity * f.price for f in buy.fills
    )
    if apply:
        with closing(connect_db(path)) as db:
            record(db, row, buy, sell, buy_times, sell_times)
    print(
        f"{'Recorded' if apply else 'Verified'} signal {row['signal']}: {row['requested']} units each side, gross INR {gross:.2f}."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("correlation")
    parser.add_argument("buy_order")
    parser.add_argument("manual_sell_order")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    try:
        require(
            all(
                value.isascii() and value.isdigit()
                for value in (args.buy_order, args.manual_sell_order)
            )
            and args.buy_order != args.manual_sell_order,
            "Two distinct numeric broker order IDs are required.",
        )
        path = ROOT / "data/ares-native.sqlite3"
        task = reconcile(
            path, args.correlation, args.buy_order, args.manual_sell_order, args.apply
        )
        if args.apply:
            with exclusive(ROOT / "data/engine.lock"):
                asyncio.run(task)
        else:
            asyncio.run(task)
    except (
        BrokerError,
        RuntimeError,
        ValueError,
        KeyError,
        TypeError,
        InvalidOperation,
        sqlite3.Error,
    ) as exc:
        message = (
            str(exc)
            if isinstance(exc, (BrokerError, ValueError, RuntimeError))
            else type(exc).__name__
        )
        parser.exit(1, f"Reconciliation refused: {message}\n")


if __name__ == "__main__":
    main()
