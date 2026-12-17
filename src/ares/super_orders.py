"""Dhan Super Order transport and durable protection checks."""

import re
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal, DecimalException
from time import perf_counter_ns
from typing import Any, Literal

from ares.broker import ABORTED, BrokerError, Dhan, order_id
from ares.ledger import Ledger
from ares.market_data import limit_price
from ares.models import MAX_OPTION_PRICE_INR, Contract, Fill, Quote, Side, Ticket

LegName = Literal["ENTRY_LEG", "TARGET_LEG", "STOP_LOSS_LEG"]
LEGS: tuple[LegName, ...] = ("ENTRY_LEG", "TARGET_LEG", "STOP_LOSS_LEG")
TERMINAL = frozenset({"TRADED", "CANCELLED", "REJECTED", "EXPIRED"})
WORKING = frozenset(
    {"TRANSIT", "PENDING", "OPEN", "PART_TRADED", "TRIGGERED", "INACTIVE"}
)


def payload(
    ticket: Ticket,
    contract: Contract,
    quote: Quote,
    stop: Decimal,
    target: Decimal,
    buffer: Decimal,
    quote_max_age: float,
    *,
    lots: int = 1,
) -> dict[str, str | int | float]:
    """Build the Dhan v2 payload for an already-gated managed entry ticket."""
    if (
        ticket.side != Side.BUY
        or ticket.product != "INTRADAY"
        or ticket.security_id != contract.security_id
        or type(lots) is not int
        or lots <= 0
        or ticket.quantity != lots * contract.lot
        or quote.ask_qty < ticket.quantity
        or quote.bid_qty <= 0
        or not 0 <= perf_counter_ns() - quote.received_ns <= quote_max_age * 1e9
        or not re.fullmatch(r"ares[0-9a-f]{20}", ticket.correlation)
        or not all(
            value.is_finite()
            for value in (
                stop,
                quote.bid,
                quote.ask,
                target,
                buffer,
                ticket.price,
                contract.tick,
            )
        )
        or not 0
        < stop
        < quote.bid
        <= quote.ask
        <= ticket.price
        < target
        <= MAX_OPTION_PRICE_INR
        or not 0 <= buffer <= MAX_OPTION_PRICE_INR
        or contract.tick <= 0
    ):
        raise ValueError("invalid Super Order quantity, entry, or bracket")
    try:
        expected = limit_price(contract, Side.BUY, quote, 0, entry_buffer_inr=buffer)
        if ticket.price != expected or stop % contract.tick or target % contract.tick:
            raise ValueError("Super Order prices must match the entry policy and tick")
    except DecimalException as exc:
        raise ValueError("unsupported Super Order price arithmetic") from exc
    return {
        "correlationId": ticket.correlation,
        "transactionType": "BUY",
        "exchangeSegment": "NSE_FNO",
        "productType": "INTRADAY",
        "orderType": "LIMIT",
        "securityId": ticket.security_id,
        "quantity": ticket.quantity,
        "price": float(ticket.price),
        "targetPrice": float(target),
        "stopLossPrice": float(stop),
        "trailingJump": 0,
    }


@dataclass(frozen=True)
class Leg:
    """Normalized mock or independently verified broker-leg evidence."""

    name: LegName
    broker_id: str
    status: str
    quantity: int
    filled: int


@dataclass(frozen=True)
class NativeSnapshot:
    legs: tuple[Leg, ...]
    fills: dict[LegName, tuple[Fill, ...]]
    target_price: Decimal
    stop_price: Decimal


class SuperOrderAdapter:
    """Use the v2 API only on an explicitly permitted, account-bound transport."""

    def __init__(
        self, dhan: Dhan, *, approved_account: str, intraday_only: bool = False
    ):
        self.dhan = dhan
        self.approved_account = approved_account
        self.intraday_only = intraday_only

    def require_permission(self) -> None:
        if (
            self.dhan.read_only
            or not self.approved_account
            or self.dhan.client_id != self.approved_account
        ):
            raise BrokerError(
                "Native Super Order mutation is disabled for this account"
            )

    async def submit(
        self, body: dict[str, str | int | float], before: Callable[[], bool]
    ) -> str | None:
        self.require_permission()
        if (
            body.get("productType") != "INTRADAY"
            or body.get("exchangeSegment") != "NSE_FNO"
        ):
            raise BrokerError("Native Super Orders require NSE F&O INTRADAY")
        result = await self.dhan.request("POST", "super/orders", body, before=before)
        return None if result is ABORTED else order_id(result)

    async def active_parents(self, *, recovery: bool = False) -> set[str]:
        rows = await self.dhan.request("GET", "super/orders", recovery=recovery)
        try:
            if not isinstance(rows, list):
                raise ValueError
            parents = set()
            terminal = TERMINAL | {"CLOSED"}
            for row in rows:
                if not self.dhan.in_account_scope(row, self.intraday_only):
                    continue
                legs = row["legDetails"]
                if not isinstance(legs, list) or not legs:
                    raise ValueError
                if row["orderStatus"] not in terminal or any(
                    leg["orderStatus"] not in terminal for leg in legs
                ):
                    parents.add(order_id(row))
            return parents
        except (AttributeError, KeyError, TypeError, ValueError):
            raise BrokerError("Dhan Super Order account snapshot invalid") from None

    async def snapshot(self, ticket: Ticket, parent: str | None) -> NativeSnapshot:
        """Recover by original correlation and confirm fills from the trade book."""
        if ticket.product != "INTRADAY":
            raise BrokerError("Native Super Order ownership requires INTRADAY")
        ordered = await self.dhan.request("GET", "super/orders")
        try:
            if not isinstance(ordered, list):
                raise ValueError
            matches = [
                row
                for row in ordered
                if isinstance(row, dict)
                and row.get("correlationId") == ticket.correlation
            ]
            if len(matches) != 1:
                raise ValueError
            entry = matches[0]
            remote = order_id(entry)
            if (
                (parent and parent != remote)
                or str(entry["dhanClientId"]) != self.dhan.client_id
                or str(entry["securityId"]) != ticket.security_id
                or entry["productType"] != ticket.product
                or entry["exchangeSegment"] != "NSE_FNO"
                or entry["orderType"] != "LIMIT"
                or entry["transactionType"] != "BUY"
                or entry["legName"] != "ENTRY_LEG"
                or int(entry["quantity"]) != ticket.quantity
                or Decimal(str(entry["price"])) != ticket.price
                or not isinstance(entry["legDetails"], list)
            ):
                raise ValueError
            rows: dict[LegName, dict[str, Any]] = {"ENTRY_LEG": entry}
            for leg in entry["legDetails"]:
                if (
                    leg["legName"] not in LEGS[1:]
                    or leg["legName"] in rows
                    or leg["transactionType"] != "SELL"
                ):
                    raise ValueError
                rows[leg["legName"]] = leg
            if set(rows) != set(LEGS):
                raise ValueError
            target_price = Decimal(str(rows["TARGET_LEG"]["price"]))
            stop_price = Decimal(str(rows["STOP_LOSS_LEG"]["price"]))
            if (
                not target_price.is_finite()
                or not stop_price.is_finite()
                or not 0
                < stop_price
                < ticket.price
                < target_price
                <= MAX_OPTION_PRICE_INR
                or Decimal(str(rows["STOP_LOSS_LEG"]["trailingJump"])) != 0
            ):
                raise ValueError
            ids = {name: order_id(row) for name, row in rows.items()}
            collected: dict[LegName, list[Fill]] = {name: [] for name in LEGS}
            seen: set[str] = set()
            for broker_id in sorted(set(ids.values())):
                trades = await self.dhan.request("GET", f"trades/{broker_id}")
                if not isinstance(trades, list):
                    raise ValueError
                for fill in trades:
                    side = fill["transactionType"]
                    candidates = [
                        name
                        for name, identity in ids.items()
                        if identity == broker_id
                        and side == ("BUY" if name == "ENTRY_LEG" else "SELL")
                    ]
                    if fill.get("legName") not in (None, "NA"):
                        candidates = [
                            name for name in candidates if name == fill["legName"]
                        ]
                    if len(candidates) > 1 and fill.get("exchangeOrderId"):
                        candidates = [
                            name
                            for name in candidates
                            if rows[name].get("exchangeOrderId")
                            and str(rows[name]["exchangeOrderId"])
                            == str(fill["exchangeOrderId"])
                        ]
                    identity = str(fill["exchangeTradeId"])
                    price = Decimal(str(fill["tradedPrice"]))
                    qty = int(fill["tradedQuantity"])
                    if (
                        len(candidates) != 1
                        or str(fill["orderId"]) != broker_id
                        or str(fill.get("dhanClientId", self.dhan.client_id))
                        != self.dhan.client_id
                        or str(fill["securityId"]) != ticket.security_id
                        or fill["productType"] != ticket.product
                        or fill["exchangeSegment"] != "NSE_FNO"
                        or identity in {"", "None"}
                        or identity in seen
                        or qty <= 0
                        or not price.is_finite()
                        or price <= 0
                        or (side == "BUY" and price > ticket.price)
                    ):
                        raise ValueError
                    collected[candidates[0]].append(Fill(identity, qty, price))
                    seen.add(identity)
            legs = []
            entry_filled = sum(f.quantity for f in collected["ENTRY_LEG"])
            if entry_filled != int(entry["filledQty"]):
                raise ValueError
            for name in LEGS:
                row = rows[name]
                filled = sum(f.quantity for f in collected[name])
                status = row["orderStatus"]
                if (
                    status == "CLOSED"
                    and name == "ENTRY_LEG"
                    and filled == ticket.quantity
                ):
                    status = "TRADED"
                if (
                    status == "TRIGGERED"
                    and name != "ENTRY_LEG"
                    and filled == entry_filled
                    and filled
                ):
                    status = "TRADED"
                quantity = (
                    ticket.quantity
                    if name == "ENTRY_LEG"
                    else int(
                        row.get("totalQuatity", row.get("totalQuantity", entry_filled))
                    )
                )
                legs.append(Leg(name, ids[name], status, quantity, filled))
            return NativeSnapshot(
                tuple(legs),
                {name: tuple(items) for name, items in collected.items()},
                target_price,
                stop_price,
            )
        except (KeyError, TypeError, ValueError, DecimalException) as exc:
            raise BrokerError(
                "Super Order identities or confirmed fills are unresolved"
            ) from exc

    async def cancel(
        self, ticket: Ticket, parent: str, name: LegName, before: Callable[[int], bool]
    ) -> None:
        self.require_permission()
        latest = await self.snapshot(ticket, parent)
        leg = next(leg for leg in latest.legs if leg.name == name)
        earlier = LEGS.index(name)
        if any(prior.status not in TERMINAL for prior in latest.legs[:earlier]):
            raise BrokerError(
                "Earlier Super Order legs must be terminal before cancellation"
            )
        if leg.status not in {"PENDING", "PART_TRADED", "OPEN"}:
            raise BrokerError("Super Order leg is not verified cancellable")
        entry, target, stop = latest.legs
        remaining = entry.filled - target.filled - stop.filled
        if remaining < 0:
            raise BrokerError("Super Order sell fills exceed its entry")
        if name == "ENTRY_LEG" or remaining:
            raise BrokerError(
                "Cancellation could remove protection from a filled entry"
            )
        await self.dhan.request(
            "DELETE",
            f"super/orders/{parent}/{name}",
            empty=True,
            before=lambda: before(remaining),
        )


class SuperOrderJournal:
    """Own only native legs attached to a durable local BUY intent."""

    def __init__(self, ledger: Ledger):
        self.ledger = ledger
        ledger.db.executescript("""
            CREATE TABLE IF NOT EXISTS super_order_attempts (
                entry TEXT PRIMARY KEY REFERENCES orders(id), parent_id TEXT UNIQUE,
                early_exit_reserved INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS super_order_legs (
                entry TEXT NOT NULL REFERENCES super_order_attempts(entry),
                name TEXT NOT NULL, broker_id TEXT NOT NULL,
                status TEXT NOT NULL, quantity INTEGER NOT NULL, filled INTEGER NOT NULL,
                PRIMARY KEY(entry,name)
            );
            CREATE TABLE IF NOT EXISTS super_order_cancellations (
                entry TEXT NOT NULL REFERENCES super_order_attempts(entry), name TEXT NOT NULL,
                PRIMARY KEY(entry,name)
            );
        """)

    def begin(self, correlation: str) -> bool:
        """Record uncertainty before submission. A repeated attempt is never eligible."""
        with self.ledger.db:
            cursor = self.ledger.db.execute(
                """INSERT OR IGNORE INTO super_order_attempts(entry)
                   SELECT o.id FROM orders o JOIN trades t ON t.id=o.trade
                   WHERE o.id=? AND o.side='BUY' AND t.product='INTRADAY'
                     AND t.option_sl IS NOT NULL AND t.option_t1 IS NOT NULL""",
                (correlation,),
            )
        return cursor.rowcount == 1

    def record_cancel_attempt(self, correlation: str, name: LegName) -> bool:
        """A lost cancel acknowledgement requires observation, never an automatic retry."""
        with self.ledger.db:
            cursor = self.ledger.db.execute(
                """INSERT OR IGNORE INTO super_order_cancellations
                   SELECT entry,name FROM super_order_legs WHERE entry=? AND name=?
                   AND status IN ('PENDING','PART_TRADED','OPEN')""",
                (correlation, name),
            )
        return cursor.rowcount == 1

    def terminal(self, correlation: str) -> bool:
        row = self.ledger.one(
            """SELECT count(*) AS n FROM super_order_legs WHERE entry=?
               AND status IN ('TRADED','CANCELLED','REJECTED','EXPIRED')""",
            (correlation,),
        )
        return row is not None and row["n"] == 3

    def reconcile(self, correlation: str, legs: tuple[Leg, ...]) -> None:
        db = self.ledger
        by_name = {leg.name: leg for leg in legs}
        if len(legs) != 3 or set(by_name) != set(LEGS):
            raise ValueError("missing owned Super Order attempt or legs")
        entry, target, stop = (by_name[name] for name in LEGS)
        if (
            len({leg.broker_id for leg in legs if leg.broker_id != entry.broker_id})
            != sum(leg.broker_id != entry.broker_id for leg in legs)
            or target.filled + stop.filled > entry.filled
            or any(
                not leg.broker_id
                or leg.status not in WORKING | TERMINAL
                or not 0 <= leg.filled <= leg.quantity <= entry.quantity
                or (leg.status == "TRADED" and not 0 < leg.filled == leg.quantity)
                for leg in legs
            )
        ):
            raise ValueError(
                "Super Order evidence conflicts with owned quantities or identities"
            )
        with db.db:
            db.db.execute("BEGIN IMMEDIATE")
            current = db.one(
                """SELECT a.parent_id,o.quantity FROM super_order_attempts a
                   JOIN orders o ON o.id=a.entry WHERE a.entry=?""",
                (correlation,),
            )
            if (
                not current
                or entry.quantity != current["quantity"]
                or current["parent_id"] not in {None, entry.broker_id}
            ):
                raise ValueError("Super Order parent conflicts with the local entry")
            for leg in legs:
                old = db.one(
                    "SELECT * FROM super_order_legs WHERE entry=? AND name=?",
                    (correlation, leg.name),
                )
                if old and (
                    (
                        old["broker_id"] != leg.broker_id
                        and not (
                            leg.name != "ENTRY_LEG"
                            and old["broker_id"] == entry.broker_id
                            and old["filled"] == 0
                            and old["status"] not in TERMINAL
                        )
                    )
                    or old["filled"] > leg.filled
                    or (
                        old["status"] in TERMINAL
                        and (old["status"], old["filled"]) != (leg.status, leg.filled)
                    )
                ):
                    raise ValueError(
                        "Super Order leg identity or confirmed state regressed"
                    )
                db.write(
                    """INSERT INTO super_order_legs VALUES (?,?,?,?,?,?)
                       ON CONFLICT(entry,name) DO UPDATE SET broker_id=excluded.broker_id,status=excluded.status,
                       quantity=excluded.quantity,filled=excluded.filled""",
                    (
                        correlation,
                        leg.name,
                        leg.broker_id,
                        leg.status,
                        leg.quantity,
                        leg.filled,
                    ),
                )
            db.write(
                "UPDATE super_order_attempts SET parent_id=? WHERE entry=?",
                (entry.broker_id, correlation),
            )

    def protection(self, correlation: str) -> tuple[str, int]:
        rows = {
            r["name"]: r
            for r in self.ledger.all(
                "SELECT * FROM super_order_legs WHERE entry=?", (correlation,)
            )
        }
        if set(rows) != set(LEGS):
            return "uncertain", 0
        entry, target, stop = (rows[name] for name in LEGS)
        remaining = entry["filled"] - target["filled"] - stop["filled"]
        exits = (target, stop)
        if all(row["status"] in TERMINAL for row in rows.values()):
            return ("flat" if remaining == 0 else "unprotected"), remaining
        if remaining and all(
            r["status"] in {"PENDING", "OPEN", "PART_TRADED"}
            and r["quantity"] - r["filled"] == remaining
            for r in exits
        ):
            return "protected", remaining
        if any(r["status"] == "REJECTED" for r in exits):
            return "unprotected", remaining
        return "pending or unverified", remaining

    def reserve_early_exit(self, correlation: str, *, isolated_ownership: bool) -> int:
        """Reserve once only after the entry and both linked exits are terminal."""
        if not isolated_ownership:
            return 0
        with self.ledger.db:
            self.ledger.db.execute("BEGIN IMMEDIATE")
            status, remaining = self.protection(correlation)
            if status != "unprotected" or not remaining:
                return 0
            if not self.terminal(correlation):
                return 0
            result = self.ledger.db.execute(
                "UPDATE super_order_attempts SET early_exit_reserved=1 WHERE entry=? AND early_exit_reserved=0",
                (correlation,),
            )
        return remaining if result.rowcount else 0
