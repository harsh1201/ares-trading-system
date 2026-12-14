"""Dhan Super Order payload and durable protection checks for isolated validation."""

import re
from dataclasses import dataclass
from decimal import Decimal, DecimalException
from time import perf_counter_ns
from typing import Literal

from ares.ledger import Ledger
from ares.market_data import limit_price
from ares.models import MAX_OPTION_PRICE_INR, Contract, Quote, Side, Ticket

LegName = Literal["ENTRY_LEG", "TARGET_LEG", "STOP_LOSS_LEG"]
LEGS: tuple[LegName, ...] = ("ENTRY_LEG", "TARGET_LEG", "STOP_LOSS_LEG")
TERMINAL = frozenset({"TRADED", "CANCELLED", "REJECTED", "EXPIRED"})
WORKING = frozenset({"PENDING", "OPEN", "PART_TRADED"})


def payload(
    ticket: Ticket,
    contract: Contract,
    quote: Quote,
    stop: Decimal,
    target: Decimal,
    buffer: Decimal,
    quote_max_age: float,
) -> dict[str, str | int | float]:
    """Build the Dhan v2 payload for an already-gated managed entry ticket."""
    if (
        ticket.side != Side.BUY
        or ticket.product != "INTRADAY"
        or ticket.security_id != contract.security_id
        or ticket.quantity != contract.lot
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
        raise ValueError("invalid one-lot Super Order entry or bracket")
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
                name TEXT NOT NULL, broker_id TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL, quantity INTEGER NOT NULL, filled INTEGER NOT NULL,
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

    def reconcile(self, correlation: str, legs: tuple[Leg, ...]) -> None:
        db = self.ledger
        by_name = {leg.name: leg for leg in legs}
        if len(legs) != 3 or set(by_name) != set(LEGS):
            raise ValueError("missing owned Super Order attempt or legs")
        entry, target, stop = (by_name[name] for name in LEGS)
        if (
            len({leg.broker_id for leg in legs}) != 3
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
                    old["broker_id"] != leg.broker_id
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
                       ON CONFLICT(entry,name) DO UPDATE SET status=excluded.status,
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
            r["status"] in WORKING and r["quantity"] - r["filled"] == remaining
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
            terminal = self.ledger.one(
                """SELECT count(*) AS n FROM super_order_legs WHERE entry=?
                   AND status IN ('TRADED','CANCELLED','REJECTED','EXPIRED')""",
                (correlation,),
            )
            if terminal is None or terminal["n"] != 3:
                return 0
            result = self.ledger.db.execute(
                "UPDATE super_order_attempts SET early_exit_reserved=1 WHERE entry=? AND early_exit_reserved=0",
                (correlation,),
            )
        return remaining if result.rowcount else 0
