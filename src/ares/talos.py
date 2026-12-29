"""TALOS regular-order lifecycle for owned native INTRADAY positions."""

import asyncio
import logging
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from time import perf_counter_ns
from typing import TYPE_CHECKING, Any

from ares.broker import TERMINAL, BrokerError, DefinitiveRejection
from ares.config import Settings
from ares.ledger import MAX_ORDER_UNITS, PENDING
from ares.models import (
    IST,
    JITU,
    TELEGRAM_FUTURE_SKEW_SECONDS,
    Event,
    Message,
    Mode,
    Quote,
    Side,
    Snapshot,
    Ticket,
    elapsed_ms,
)
from ares.runtime_log import lifecycle

if TYPE_CHECKING:
    from ares.execution import Engine

UNFILLED = {"CANCELLED", "EXPIRED"}
WORKING_STOP = {"PENDING", "PART_TRADED", "OPEN"}
STABLE_STOP_DETAIL_MS = 6500
CANCEL_RETRY_SECONDS = 10
MAX_CANCEL_ATTEMPTS = 3
STOP_AMEND_RETRY_DELAY = timedelta(seconds=5)


def round_tick(value: Decimal, tick: Decimal) -> Decimal:
    return (value / tick).to_integral_value(rounding=ROUND_HALF_UP) * tick


def entry_ceiling(
    anchor: Decimal, stop: Decimal, t1: Decimal, tick: Decimal, cfg: Settings
) -> Decimal:
    distance = max(Decimal(0), anchor - stop)
    ceiling = min(
        anchor + cfg.entry_max_chase_pts,
        anchor * (1 + cfg.entry_max_chase_pct / 100),
        anchor + distance * cfg.entry_max_sl_inflation_pct / 100,
    )
    if t1 > anchor:
        ceiling = min(ceiling, t1 - tick)
    return round_tick(max(anchor, ceiling), tick)


def order_lots(
    balance: Decimal | None,
    ceiling: Decimal,
    stop: Decimal,
    lot: int,
    fixed: int,
    cfg: Settings,
    risk_loss_pts: Decimal = Decimal(0),
    *,
    dynamic: bool = False,
) -> tuple[int, str]:
    if balance is None or not balance.is_finite() or balance <= 0:
        return 0, "NO_AVAILABLE_CAPITAL"
    if not ceiling.is_finite() or ceiling <= 0 or lot <= 0:
        return 0, "INVALID_CONTRACT_PRICING"
    affordable = int(balance // (ceiling * lot))
    if not (cfg.dynamic_sizing_enabled or dynamic):
        return (fixed, "") if affordable >= fixed > 0 else (0, "INSUFFICIENT_CAPITAL")
    risk = max(risk_loss_pts, ceiling - stop, Decimal(0))
    suggested = (
        int((balance * cfg.risk_per_trade_pct / 100) // (risk * lot)) if risk else 0
    )
    lots = min(suggested, affordable, cfg.max_lots_cap or suggested)
    return (lots, "") if lots else (0, "INSUFFICIENT_CAPITAL_OR_RISK_BUDGET")


RUNNER_STEP = Decimal("1")


def runner_lock(entry: Decimal, peak: Decimal, tick: Decimal) -> Decimal:
    """Half the premium gain, rounded to the contract tick."""
    return round_tick((entry + peak) / 2, tick)


def stepped_floor(
    entry: Decimal, peak: Decimal, previous: Decimal, tick: Decimal
) -> Decimal:
    """Advance only by a full rupee after exchange tick rounding."""
    candidate = runner_lock(entry, peak, tick)
    return candidate if candidate >= previous + RUNNER_STEP else previous


def stop_limit(trigger: Decimal, tick: Decimal, gap: Decimal) -> Decimal:
    return round_tick(max(tick, trigger - gap), tick)


def exit_seed(bid: Decimal, tick: Decimal) -> Decimal:
    return round_tick(max(tick, bid - Decimal("0.50"), bid * Decimal("0.985")), tick)


@dataclass(frozen=True)
class ExitScope:
    """Single-cycle positions evidence for one already verified full exit."""

    trade: str
    remaining: int
    positions: dict[tuple[str, str], int]
    observed_ns: int


class TalosExecution:
    """Advance persisted intents only after verified order and position evidence."""

    def __init__(self, engine: "Engine"):
        assert engine.native is not None
        self.engine = engine
        self.db = engine.ledger
        self.cfg = engine.settings
        self.dhan = engine.native.dhan
        self.order_stream_ready = False
        self.order_detail_generation = 0
        self.stable_stop_details: dict[str, int] = {}
        self.deferred_stop_details: set[str] = set()

    def invalidate_stop_details(self) -> None:
        self.order_detail_generation += 1
        self.stable_stop_details.clear()

    def can_defer_stop(self, order: sqlite3.Row) -> bool:
        verified = self.stable_stop_details.get(order["id"])
        if not (
            self.order_stream_ready
            and self.engine.mode == Mode.LIVE
            and verified is not None
            and elapsed_ms(verified, perf_counter_ns()) < STABLE_STOP_DETAIL_MS
            and order["trigger_price"] is not None
            and order["status"] == "OPEN"
            and order["broker_status"] in {"PENDING", "OPEN"}
            and not order["cancel_sent"]
            and order["pending_quantity"] is None
        ):
            return False
        trade = self.db.trade(order["trade"])
        return bool(
            trade["state"] == "OPEN"
            and self.allowed(trade)
            and trade["remaining"] == order["quantity"]
            and not trade["close_all"]
            and not trade["exit_kind"]
        )

    def defer_stop_if_unchanged(
        self, order: sqlite3.Row, book: dict[str, dict[str, Any] | None]
    ) -> bool:
        remote = order["broker_id"]
        evidence = book.get(remote)
        if evidence is None or not self.can_defer_stop(order):
            return False
        ticket = self.ticket(self.db.trade(order["trade"]), order)
        if not self.dhan.same_working_stop(
            evidence, ticket, remote, order["broker_status"]
        ):
            return False
        self.deferred_stop_details.add(order["id"])
        return True

    def stop_mutation_generation(self, order: sqlite3.Row) -> int | None:
        if order["id"] in self.deferred_stop_details:
            return self.order_detail_generation
        return None

    def stop_mutation_evidence_current(
        self, order: sqlite3.Row, generation: int | None
    ) -> bool:
        if generation is None or (
            generation == self.order_detail_generation and self.engine.account_fresh()
        ):
            return True
        # A later cycle must verify detail again before mutating this stop.
        self.deferred_stop_details.add(order["id"])
        self.engine.ready_ns = 0
        self.engine.reconcile_wakeup.set()
        return False

    async def verify_stop_for_mutation(
        self, order: sqlite3.Row, generation: int | None
    ) -> bool:
        if generation is None:
            return True
        try:
            result = await self.snapshot(order)
            if result.status == order["broker_status"] and not result.fills:
                return self.stop_mutation_evidence_current(order, generation)
        except (BrokerError, sqlite3.IntegrityError):
            pass
        self.engine.ready_ns = 0
        self.engine.reconcile_wakeup.set()
        return False

    def observe(self, row: sqlite3.Row, event: Event, msg: Message) -> None:
        stamp = msg.sent_at.astimezone(UTC).isoformat()
        key = row["id"]
        if event.status in {"T1_HIT", "T2_HIT"}:
            milestone = 2 if event.status == "T2_HIT" else 1
            self.db.write(
                "UPDATE trades SET highest_milestone=max(highest_milestone,?) WHERE id=?",
                (milestone, key),
            )
            if milestone == 2 and (
                not row["milestone_at"] or stamp >= row["milestone_at"]
            ):
                self.db.write(
                    "UPDATE trades SET milestone_at=? WHERE id=?", (stamp, key)
                )
                if event.protection_mode == "T1_FLOOR" and (
                    not row["atr_at"] or stamp >= row["atr_at"]
                ):
                    self.db.write(
                        "UPDATE trades SET atr_active=0, locked_option_sl=NULL, atr_at=?, protection_mode='T1_FLOOR' WHERE id=?",
                        (stamp, key),
                    )
        stop = (
            event.active_option_stop
            if event.status == "OPTION_SL_UPDATED"
            else event.option_stop
            if event.protection_mode == "ATR"
            else None
        )
        if (
            stop is not None
            and stop.is_finite()
            and stop > 0
            and (not row["atr_at"] or stamp >= row["atr_at"])
            and (
                not row["locked_option_sl"] or stop >= Decimal(row["locked_option_sl"])
            )
        ):
            self.db.write(
                "UPDATE trades SET atr_active=1, locked_option_sl=?, atr_at=?, protection_mode='ATR' WHERE id=?",
                (str(stop), stamp, key),
            )

    def note(self, key: str, reason: str) -> None:
        if self.db.trade(key)["note"] != reason:
            with self.db.db:
                self.db.write("UPDATE trades SET note=? WHERE id=?", (reason, key))
            lifecycle(reason, logging.WARNING, trade=key)

    def orders(self, key: str) -> list[sqlite3.Row]:
        return self.db.all(
            f"SELECT * FROM orders WHERE trade=? AND status IN {PENDING}", (key,)
        )

    def filled(self, order: sqlite3.Row) -> int:
        total = self.db.one(
            "SELECT coalesce(sum(quantity),0) n FROM fills WHERE order_id=?",
            (order["id"],),
        )
        assert total is not None
        return int(total["n"])

    def ticket(self, row: sqlite3.Row, order: sqlite3.Row) -> Ticket:
        return Ticket(
            order["id"],
            row["security"],
            Side(order["side"]),
            order["quantity"],
            Decimal(order["price"]),
            row["product"],
            Decimal(order["trigger_price"])
            if order["trigger_price"] is not None
            else None,
            day_exit=order["side"] == Side.SELL and order["trigger_price"] is None,
            parity=True,
        )

    async def snapshot(self, order: sqlite3.Row) -> Snapshot:
        row = self.db.trade(order["trade"])
        pending = (
            (
                order["pending_quantity"],
                Decimal(order["pending_price"]),
                Decimal(order["pending_trigger"]),
            )
            if order["pending_quantity"] is not None
            else None
        )
        generation = self.order_detail_generation
        self.stable_stop_details.pop(order["id"], None)
        snapshot = await self.dhan.snapshot(
            self.ticket(row, order),
            order["broker_id"],
            pending_terms=pending,
            original_stop_price=Decimal(order["first_stop_price"])
            if order["first_stop_price"]
            else None,
        )
        rejected = pending is not None and (
            order["rejected_quantity"],
            order["rejected_trigger"],
        ) == (pending[0], str(pending[2]))
        self.record(order, snapshot, pending)
        self.deferred_stop_details.discard(order["id"])
        if (
            self.order_stream_ready
            and generation == self.order_detail_generation
            and order["trigger_price"] is not None
            and snapshot.status in {"PENDING", "OPEN"}
            and not snapshot.fills
            and pending is None
            and not order["cancel_sent"]
        ):
            self.stable_stop_details[order["id"]] = perf_counter_ns()
        if rejected and snapshot.status in WORKING_STOP and snapshot.terms != pending:
            self.recover_rejected_amendment(order, snapshot)
        return snapshot

    def record(
        self,
        order: sqlite3.Row,
        result: Snapshot,
        pending: tuple[int, Decimal, Decimal] | None = None,
    ) -> None:
        key = order["trade"]
        total = sum(fill.quantity for fill in result.fills)
        known = self.db.all(
            "SELECT fill_id,quantity,price FROM fills WHERE order_id=?", (order["id"],)
        )
        reported = {fill.id: (fill.quantity, fill.price) for fill in result.fills}
        if any(
            reported.get(fill["fill_id"]) != (fill["quantity"], Decimal(fill["price"]))
            for fill in known
        ):
            raise BrokerError("Dhan snapshot regressed or altered a recorded fill")
        delta = total - sum(fill["quantity"] for fill in known)
        before = self.db.trade(key)
        if order["side"] == Side.SELL and delta > before["remaining"]:
            raise BrokerError("broker SELL exceeds signal-owned residual")
        terminal = result.status in TERMINAL
        edited = pending is not None and (result.terms == pending or terminal)
        if (
            not delta
            and not edited
            and order["status"] == "OPEN"
            and order["broker_id"] == result.order_id
            and order["broker_status"] == result.status
            and order["note"] == result.note
        ):
            return
        recording = perf_counter_ns()
        with self.db.db:
            for fill in result.fills:
                self.db.write(
                    "INSERT OR IGNORE INTO fills VALUES (?,?,?,?,?)",
                    (
                        order["id"],
                        fill.id,
                        fill.quantity,
                        str(fill.price),
                        self.now().isoformat(),
                    ),
                )
                if fill.exchange_at is not None:
                    self.db.write(
                        "INSERT OR IGNORE INTO fill_exchange_times VALUES (?,?,?)",
                        (
                            order["id"],
                            fill.id,
                            fill.exchange_at.astimezone(UTC).isoformat(),
                        ),
                    )
            self.db.write(
                "UPDATE orders SET broker_id=?,broker_status=?,status=?,note=? WHERE id=?",
                (
                    result.order_id,
                    result.status,
                    result.status if terminal else "OPEN",
                    result.note,
                    order["id"],
                ),
            )
            if result.terms is not None and (terminal or result.terms == pending):
                quantity, price, trigger = result.terms
                self.db.write(
                    """UPDATE orders SET quantity=?,price=?,trigger_price=?,pending_quantity=NULL,
                       pending_price=NULL,pending_trigger=NULL,rejected_quantity=NULL,rejected_trigger=NULL,
                       rejected_retry_at=NULL,rejected_retry_used=0 WHERE id=?""",
                    (quantity, str(price), str(trigger), order["id"]),
                )
                if result.status in WORKING_STOP:
                    self.db.write(
                        "UPDATE trades SET stop_target=?,sl_failures=0 WHERE id=?",
                        (str(trigger), key),
                    )
            if result.terms is not None and result.status in WORKING_STOP:
                self.db.write("UPDATE trades SET sl_failures=0 WHERE id=?", (key,))
                if (
                    order["broker_status"] not in WORKING_STOP
                    and result.terms[0] - total == before["remaining"]
                ):
                    first_buy = self.db.one(
                        """SELECT min(f.observed_at) AS seen FROM fills f JOIN orders o ON o.id=f.order_id
                           WHERE o.trade=? AND o.side='BUY'""",
                        (key,),
                    )
                    if first_buy and first_buy["seen"] and not order["broker_status"]:
                        self.db.latency(
                            "buy_fill_to_full_stop",
                            "LIVE",
                            (
                                self.now() - datetime.fromisoformat(first_buy["seen"])
                            ).total_seconds()
                            * 1000,
                        )
            elif pending is not None and result.status in UNFILLED | {"REJECTED"}:
                self.db.write(
                    "UPDATE trades SET stop_target=? WHERE id=?", (str(pending[2]), key)
                )
            if order["side"] == Side.BUY and total:
                if delta == total and order["sent_at"]:
                    self.db.latency(
                        "dispatch_to_fill",
                        "LIVE",
                        (
                            self.now() - datetime.fromisoformat(order["sent_at"])
                        ).total_seconds()
                        * 1000,
                    )
                self.db.write(
                    "UPDATE trades SET initial_lots=max(coalesce(initial_lots,0),1,? / lot),state=CASE WHEN close_all THEN 'EXIT' ELSE 'OPEN' END WHERE id=?",
                    (before["bought"] + delta, key),
                )
                if before["source"] == JITU and delta:
                    self.engine.jitu.filled(key)
            if order["side"] == Side.SELL and delta:
                if (
                    order["trigger_price"] is None
                    and delta == before["remaining"]
                    and before["exit_started"]
                ):
                    self.db.latency(
                        "exit_to_flat_observed",
                        "LIVE",
                        (
                            self.now() - datetime.fromisoformat(before["exit_started"])
                        ).total_seconds()
                        * 1000,
                    )
                if order["trigger_price"] is None:
                    self.db.write(
                        "UPDATE trades SET exit_units=max(0,exit_units-?),t1_handled=max(t1_handled,?) WHERE id=?",
                        (delta, order["t1_tranche"], key),
                    )
                    if (
                        order["t1_tranche"]
                        and delta == before["remaining"]
                        and not before["close_all"]
                    ):
                        self.db.write(
                            "UPDATE trades SET exit_trigger='option T1' WHERE id=?",
                            (key,),
                        )
                elif delta == before["remaining"]:
                    self.db.write(
                        "UPDATE trades SET exit_trigger='option SL' WHERE id=?", (key,)
                    )
            if (
                order["trigger_price"] is not None
                and result.status == "REJECTED"
                and order["broker_status"] != "REJECTED"
            ):
                self.db.write(
                    "UPDATE trades SET sl_failures=sl_failures+1 WHERE id=?", (key,)
                )
            if not (
                order["side"] == Side.BUY
                and not total
                and result.status in UNFILLED
                and not before["close_all"]
            ):
                self.finish_if_flat(key)
        if delta:
            lifecycle(
                "talos_fill_durable",
                correlation=order["id"],
                quantity=delta,
                record_ms=elapsed_ms(recording),
                observation_to_commit_ms=elapsed_ms(result.observed_ns),
            )
        if order["side"] == Side.BUY and result.status == "REJECTED":
            self.note(key, "ENTRY_ORDER_REJECTED")
        if (
            order["trigger_price"] is not None
            and result.status in {"CANCELLED", "EXPIRED"}
            and not order["cancel_sent"]
            and before["remaining"] > 0
            and before["exit_kind"] != "FULL"
        ):
            self.note(key, "SL_CANCELLED_EXTERNALLY")
        lifecycle(
            "broker_snapshot",
            trade=key,
            correlation=order["id"],
            status=result.status,
            side=order["side"],
            quantity=order["quantity"],
            trigger=order["trigger_price"],
            residual=self.db.trade(key)["remaining"],
            observed_ns=result.observed_ns,
        )

    def finish_if_flat(self, key: str) -> None:
        row = self.db.trade(key)
        if not row["remaining"] and row["bought"]:
            self.db.write(
                "UPDATE trades SET exit_kind=NULL,exit_units=0 WHERE id=?", (key,)
            )
        self.db.finalize(key)

    def now(self) -> datetime:
        return self.engine.current_time()

    def allowed(self, row: sqlite3.Row) -> bool:
        policy = self.cfg.live
        now = self.now().astimezone(IST)
        return bool(
            self.cfg.talos_broker_verified
            and self.engine.native_authorized
            and self.engine.native_order_access
            and policy
            and policy.exclusive_intraday
            and row["product"] == "INTRADAY"
            and row["day"] == now.date().isoformat()
            and policy.session_start is not None
            and policy.session_start <= now.time() < time(15, 30)
        )

    def report_session_recovery(self, rows: list[sqlite3.Row]) -> None:
        local = self.now().astimezone(IST)
        today = local.date().isoformat()
        unresolved = [
            row["id"]
            for row in rows
            if (row["day"] < today or local.time() >= time(15, 30))
            and (
                row["remaining"]
                or any(
                    order["status"] != "PREPARED" for order in self.orders(row["id"])
                )
            )
        ]
        notice = (
            f"Operator recovery required for {len(unresolved)} TALOS trade(s) outside the order window"
            if unresolved
            else ""
        )
        if notice != self.db.setting("talos_session_recovery"):
            self.db.status("talos_session_recovery", notice)
            if notice:
                lifecycle(
                    "TALOS_SESSION_RECOVERY_REQUIRED",
                    logging.CRITICAL,
                    trades=unresolved,
                )

    def provider_enabled(self, row: sqlite3.Row) -> bool:
        if row["source"] == JITU:
            return self.engine.jitu.permitted() and row["requested"] == row["lot"]
        return self.db.setting("span_enabled", "on") == "on"

    def entry_allowed(self, row: sqlite3.Row) -> bool:
        local = self.now().astimezone(IST)
        policy = self.cfg.live
        return bool(
            self.allowed(row)
            and policy
            and policy.entry_cutoff is not None
            and local.time() < policy.entry_cutoff
            and not self.engine.paused
            and self.provider_enabled(row)
            and self.engine.mode == Mode.LIVE
            and not row["close_all"]
            and -TELEGRAM_FUTURE_SKEW_SECONDS
            <= (self.now() - datetime.fromisoformat(row["opened_at"])).total_seconds()
            <= self.cfg.max_age
            and self.engine.live_ready(local)
        )

    async def submit(
        self,
        row: sqlite3.Row,
        correlation: str,
        side: Side,
        units: int,
        price: Decimal,
        trigger: Decimal | None = None,
        *,
        tranche: bool = False,
        pricing_quote: Quote | None = None,
        profit_lock: Decimal | None = None,
    ) -> None:
        def before() -> bool:
            current = self.db.trade(row["id"])
            quote = self.engine.quotes.get(row["security"])
            if side == Side.BUY:
                provider = "jitu" if current["source"] == JITU else "span"
                capital = self.db.setting(provider + "_style") == "capital"
                if capital != bool(current["sizing"]):
                    return False
                if capital and (
                    quote is None
                    or quote.ask > price
                    or quote.bid <= Decimal(current["option_sl"])
                    or min(quote.ask_qty, quote.bid_qty) < units
                    or units * Decimal(current["entry_ceiling"])
                    + Decimal(current["fee"])
                    > self.db.available_allocation(provider, "LIVE", current["id"])
                ):
                    return False
                if (
                    not self.entry_allowed(current)
                    or quote is None
                    or quote.ltp is None
                    or quote.ltp <= Decimal(current["option_sl"])
                    or (
                        current["source"] == JITU
                        and (
                            units != current["lot"]
                            or quote.ask_qty < units
                            or quote.bid <= Decimal(current["option_sl"])
                            or quote.ask > price
                            or (
                                current["option_t1"]
                                and price >= Decimal(current["option_t1"])
                            )
                        )
                    )
                ):
                    return False
            elif (
                current["source"] == JITU
                and trigger is not None
                and quote
                and (quote.bid <= trigger or (quote.ltp and quote.ltp <= trigger))
            ):
                with self.db.db:
                    self.engine.request_close(current["id"], "Jitu stop crossed")
                self.engine.reconcile_wakeup.set()
                return False
            elif (
                not self.allowed(current)
                or units > current["remaining"]
                or (
                    trigger is None
                    and (quote is None or (tranche and current["close_all"]))
                )
            ):
                return False
            if profit_lock is not None and not self.profit_lock_ready(
                current, profit_lock
            ):
                return False
            with self.db.db:
                self.db.write(
                    """UPDATE orders SET status='SENDING', quantity=?,price=?,sent_at=?,
                       day_exit=?,first_stop_price=? WHERE id=?""",
                    (
                        units,
                        str(price),
                        self.now().isoformat(),
                        int(ticket.day_exit),
                        str(price) if trigger is not None else None,
                        correlation,
                    ),
                )
                if side == Side.BUY and correlation in self.engine.receipts:
                    self.db.latency(
                        "local_receipt_to_dispatch",
                        "LIVE",
                        elapsed_ms(self.engine.receipts[correlation]),
                    )
                if side == Side.SELL and trigger is None:
                    self.db.write(
                        "UPDATE trades SET exit_attempt=exit_attempt+1,exit_price=? WHERE id=?",
                        (str(price), row["id"]),
                    )
            self.engine.ready_ns = 0
            lifecycle(
                "order_dispatch",
                trade=row["id"],
                correlation=correlation,
                side=side,
                quantity=units,
                price=price,
                trigger=trigger,
                validity="DAY",
                bid=quote.bid if quote else None,
                ask=quote.ask if quote else None,
                ltp=quote.ltp if quote else None,
                quote_age_ms=elapsed_ms(quote.received_ns) if quote else None,
                pricing_bid=pricing_quote.bid if pricing_quote else None,
                pricing_ltp=pricing_quote.ltp if pricing_quote else None,
            )
            return True

        ticket = Ticket(
            correlation,
            row["security"],
            side,
            units,
            price,
            row["product"],
            trigger,
            day_exit=side == Side.SELL and trigger is None,
            parity=True,
        )
        try:
            remote = await self.dhan.submit(ticket, before)
        except DefinitiveRejection:
            with self.db.db:
                self.db.write(
                    "UPDATE orders SET status='REJECTED',broker_status='REJECTED' WHERE id=?",
                    (correlation,),
                )
                if trigger is not None:
                    self.db.write(
                        "UPDATE trades SET sl_failures=sl_failures+1 WHERE id=?",
                        (row["id"],),
                    )
                self.finish_if_flat(row["id"])
            if side == Side.BUY:
                self.note(row["id"], "ENTRY_ORDER_REJECTED")
        except BrokerError:
            with self.db.db:
                self.db.write(
                    "UPDATE orders SET status='UNCERTAIN' WHERE id=?", (correlation,)
                )
        else:
            with self.db.db:
                self.db.write(
                    "UPDATE orders SET status=?,broker_id=? WHERE id=?",
                    ("OPEN" if remote else "SKIPPED", remote, correlation),
                )
                self.finish_if_flat(row["id"])
        self.engine.reconcile_wakeup.set()

    def cancel_due(self, order: sqlite3.Row) -> bool:
        if not order["cancel_sent"]:
            return True
        if (
            order["cancel_sent"] >= MAX_CANCEL_ATTEMPTS
            or not order["cancel_requested_at"]
        ):
            return False
        return (
            self.now() - datetime.fromisoformat(order["cancel_requested_at"])
        ).total_seconds() >= CANCEL_RETRY_SECONDS

    async def cancel(self, row: sqlite3.Row, order: sqlite3.Row, reason: str) -> None:
        remote = order["broker_id"]
        if not remote or not self.cancel_due(order):
            return
        if order["cancel_sent"]:
            # A failed DELETE may have succeeded remotely. Confirm this exact
            # order, accounting for any late fills before another attempt.
            try:
                result = await self.snapshot(order)
            except (BrokerError, sqlite3.IntegrityError):
                self.engine.ready_ns = 0
                self.engine.reconcile_wakeup.set()
                return
            if result.order_id != remote or result.status not in WORKING_STOP:
                self.engine.reconcile_wakeup.set()
                return
        generation = self.stop_mutation_generation(order)
        if not await self.verify_stop_for_mutation(order, generation):
            return

        def before() -> bool:
            if not self.stop_mutation_evidence_current(order, generation):
                return False
            if not self.allowed(self.db.trade(row["id"])):
                return False
            with self.db.db:
                changed = self.db.write(
                    """UPDATE orders SET cancel_sent=cancel_sent+1,cancel_requested_at=?
                    WHERE id=? AND trade=? AND broker_id=? AND cancel_sent=?
                    AND status='OPEN' AND pending_quantity IS NULL""",
                    (
                        self.now().isoformat(),
                        order["id"],
                        row["id"],
                        remote,
                        order["cancel_sent"],
                    ),
                )
                if changed.rowcount != 1:
                    return False
            self.engine.ready_ns = 0
            return True

        try:
            await self.dhan.cancel(remote, before=before)
        except BrokerError:
            pass  # The immediate read decides whether competing exposure is safe.
        verification = perf_counter_ns()
        terminal = False
        try:
            current = self.db.one("SELECT * FROM orders WHERE id=?", (order["id"],))
            assert current is not None
            result = await self.snapshot(current)
            if (
                result.status not in TERMINAL
                and reason.startswith("ENTRY")
                and result.fills
            ):
                await asyncio.sleep(0.25)
                current = self.db.one("SELECT * FROM orders WHERE id=?", (order["id"],))
                assert current is not None
                result = await self.snapshot(current)
                reason = "ENTRY_PARTIAL_CANCEL_UNCONFIRMED"
            terminal = result.status in TERMINAL
            if not terminal:
                self.note(row["id"], reason)
        except BrokerError:
            self.note(row["id"], reason)
        finally:
            lifecycle(
                "talos_cancel_verification",
                correlation=order["id"],
                terminal=terminal,
                verification_ms=elapsed_ms(verification),
            )
        self.engine.reconcile_wakeup.set()

    def recover_rejected_amendment(self, order: sqlite3.Row, result: Snapshot) -> None:
        assert result.terms is not None
        key = order["trade"]
        row = self.db.trade(key)
        trigger = Decimal(order["pending_trigger"])
        covered = result.terms[0] - sum(fill.quantity for fill in result.fills)
        retry_at = (
            None
            if order["rejected_retry_used"]
            else (self.now() + STOP_AMEND_RETRY_DELAY).isoformat()
        )
        with self.db.db:
            self.db.write(
                """UPDATE orders SET pending_quantity=NULL,pending_price=NULL,pending_trigger=NULL,
                   rejected_retry_at=? WHERE id=?""",
                (retry_at, order["id"]),
            )
            if (
                row["highest_milestone"] >= 2
                and trigger > Decimal(row["option_t1"])
                and trigger != result.terms[2]
            ):
                self.db.write(
                    "UPDATE trades SET atr_active=0,locked_option_sl=NULL,protection_mode='T1_FLOOR' WHERE id=?",
                    (key,),
                )
            elif (
                row["exit_kind"] == "T1"
                and not row["exit_attempt"]
                and order["pending_quantity"] < result.terms[0]
                and covered == row["remaining"]
            ):
                self.db.write(
                    "UPDATE trades SET exit_kind=NULL,exit_units=0,exit_block=1,note='T1_PRE_SHRINK_REJECTED' WHERE id=?",
                    (key,),
                )
            elif order["pending_quantity"] != result.terms[0]:
                self.db.write(
                    "UPDATE trades SET note='SL_QUANTITY_SYNC_REJECTED' WHERE id=?",
                    (key,),
                )
            else:
                self.db.write(
                    "UPDATE trades SET note='SL_RATCHET_REJECTED' WHERE id=?", (key,)
                )

    async def amend(
        self,
        row: sqlite3.Row,
        stop: sqlite3.Row,
        desired: int,
        trigger: Decimal,
        *,
        profit_lock: Decimal | None = None,
    ) -> None:
        key = row["id"]
        tick = Decimal(row["tick"])
        price = stop_limit(trigger, tick, self.cfg.sl_limit_gap_pts)
        if desired <= 0 or not 0 < price < trigger:
            self.note(key, "INVALID_STOP_TERMS")
            return
        if stop["pending_quantity"] is not None or stop["cancel_sent"]:
            return
        if stop["modify_count"] >= 25:
            self.note(key, "SL_MODIFICATION_LIMIT")
            return
        quantity = self.filled(stop) + desired
        same_rejection = (
            stop["rejected_quantity"] == quantity
            and stop["rejected_trigger"] is not None
            and Decimal(stop["rejected_trigger"]) == trigger
        )
        if same_rejection and (
            stop["rejected_retry_used"]
            or not stop["rejected_retry_at"]
            or self.now() < datetime.fromisoformat(stop["rejected_retry_at"])
        ):
            return

        generation = self.stop_mutation_generation(stop)
        if not await self.verify_stop_for_mutation(stop, generation):
            return

        def before() -> bool:
            if not self.stop_mutation_evidence_current(stop, generation):
                return False
            current = self.db.trade(key)
            if (
                profit_lock is not None
                and Decimal(current["trail_floor"] or 0) > trigger
            ):
                self.engine.reconcile_wakeup.set()
                return False
            if generation is not None and current["close_all"] != row["close_all"]:
                self.engine.reconcile_wakeup.set()
                return False
            if not self.allowed(current):
                return False
            if current["source"] == JITU:
                book = self.engine.quotes.get(current["security"])
                if (
                    current["close_all"]
                    or not book
                    or not book.ltp
                    or min(book.ltp, book.bid) <= trigger
                ):
                    return False
            if profit_lock is not None and not self.profit_lock_ready(
                current, profit_lock
            ):
                return False
            with self.db.db:
                self.db.write(
                    """UPDATE orders SET pending_quantity=?,pending_price=?,pending_trigger=?,
                       rejected_quantity=NULL,rejected_trigger=NULL,rejected_retry_at=NULL,
                       rejected_retry_used=?,modify_count=modify_count+1 WHERE id=?""",
                    (
                        quantity,
                        str(price),
                        str(trigger),
                        int(same_rejection),
                        stop["id"],
                    ),
                )
            self.engine.ready_ns = 0
            return True

        try:
            await self.dhan.modify_stop_loss(
                stop["broker_id"], quantity, price, trigger, before
            )
        except DefinitiveRejection:
            with self.db.db:
                self.db.write(
                    """UPDATE orders SET rejected_quantity=?,rejected_trigger=?
                       WHERE id=? AND pending_quantity=? AND pending_trigger=?""",
                    (quantity, str(trigger), stop["id"], quantity, str(trigger)),
                )
        except BrokerError:
            pass
        try:
            current = self.db.one("SELECT * FROM orders WHERE id=?", (stop["id"],))
            assert current is not None
            await self.snapshot(current)
        except BrokerError:
            self.note(key, "SL_EDIT_UNCONFIRMED")
        self.engine.reconcile_wakeup.set()

    async def buy(self, row: sqlite3.Row, prepared: sqlite3.Row | None) -> None:
        key = row["id"]
        if not self.entry_allowed(row):
            if (
                self.engine.paused
                or not self.provider_enabled(row)
                or self.engine.mode != Mode.LIVE
                or row["close_all"]
                or (
                    self.now() - datetime.fromisoformat(row["opened_at"])
                ).total_seconds()
                > self.cfg.max_age
            ):
                self.retire_buy(key, prepared)
            return
        quote = self.engine.quotes.get(row["security"])
        if quote is None or quote.ltp is None:
            return
        stop, tick = Decimal(row["option_sl"]), Decimal(row["tick"])
        t1 = Decimal(row["option_t1"] or 0)
        if quote.ltp <= stop:
            self.retire_buy(key, prepared)
            self.note(key, "PRICE_BELOW_SL")
            return
        if prepared:
            ceiling = entry_ceiling(
                Decimal(row["entry_anchor"]), stop, t1, tick, self.cfg
            )
            if row["source"] == JITU:
                plan = self.db.one(
                    "SELECT entry,reason FROM simulations WHERE source=? AND root=?",
                    (JITU, row["message"]),
                )
                if plan and plan["reason"] == "awaiting book" and plan["entry"]:
                    ceiling = min(ceiling, Decimal(plan["entry"]))
            balance = await self.dhan.available_balance()
            if row["sizing"] and balance is not None and balance.is_finite():
                provider = "jitu" if row["source"] == JITU else "span"
                balance = min(
                    balance,
                    self.db.available_allocation(provider, "LIVE", key),
                    Decimal(row["sizing"]),
                ) - Decimal(row["fee"])
            lots, reason = order_lots(
                balance,
                ceiling,
                stop,
                row["lot"],
                row["requested"] // row["lot"],
                self.cfg,
                dynamic=bool(row["sizing"]),
            )
            if row["source"] == JITU:
                lots = min(lots, 1)

            quote = self.engine.quotes.get(row["security"])
            if (
                quote is None
                or quote.ltp is None
                or not self.entry_allowed(self.db.trade(key))
            ):
                return
            if row["sizing"]:
                lots = min(lots, min(quote.bid_qty, quote.ask_qty) // row["lot"])
                if quote.ask > ceiling or quote.bid <= stop:
                    lots = 0
            if lots <= 0 or lots * row["lot"] > MAX_ORDER_UNITS:
                with self.db.db:
                    self.db.write(
                        "UPDATE orders SET status='SKIPPED',note=? WHERE id=?",
                        (reason or "INVALID_CONTRACT_PRICING", prepared["id"]),
                    )
                    self.db.finalize(key)
                self.note(key, reason or "INVALID_CONTRACT_PRICING")
                return
            units = lots * row["lot"]
            price = round_tick(
                max(tick, min(ceiling, quote.ltp + self.cfg.entry_slippage_pts)), tick
            )
            if row["sizing"]:
                price = max(price, quote.ask)
            if row["source"] == JITU:
                if (
                    quote.ask > ceiling
                    or (t1 and quote.ask >= t1)
                    or quote.bid <= stop
                    or quote.ask_qty < units
                ):
                    self.retire_buy(key, prepared)
                    return
                price = quote.ask
            with self.db.db:
                self.db.write(
                    "UPDATE trades SET requested=?,entry_ceiling=? WHERE id=?",
                    (units, str(ceiling), key),
                )
            await self.submit(
                row, prepared["id"], Side.BUY, units, price, pricing_quote=quote
            )
            return
        attempts = self.db.all(
            "SELECT * FROM orders WHERE trade=? AND side='BUY' ORDER BY rowid", (key,)
        )
        if not attempts or len(attempts) > self.cfg.entry_max_retries:
            self.retire_buy(key, None)
            return
        previous = attempts[-1]
        if (
            previous["status"] not in UNFILLED
            or not previous["price"]
            or not row["entry_ceiling"]
        ):
            self.retire_buy(key, None)
            return
        last = Decimal(previous["price"])
        price = min(
            Decimal(row["entry_ceiling"]),
            round_tick(last + self.cfg.entry_chase_step_pts, tick),
        )
        if price <= last:
            self.retire_buy(key, None)
            return
        with self.db.db:
            order = self.db.intent(key, Side.BUY, row["requested"])
        await self.submit(row, order, Side.BUY, row["requested"], price)

    def retire_buy(self, key: str, prepared: sqlite3.Row | None) -> None:
        with self.db.db:
            if prepared:
                self.db.write(
                    "UPDATE orders SET status='SKIPPED' WHERE id=?", (prepared["id"],)
                )
            self.db.finalize(key)

    def manual_tighten(self, key: str, value: str) -> str:
        try:
            row = self.db.trade(key)
            target = Decimal(value)
        except (LookupError, InvalidOperation):
            return "invalid owned trade or stop price"
        quote = self.engine.quotes.get(row["security"])
        if (
            not target.is_finite()
            or target <= 0
            or not row["parity"]
            or row["close_all"]
            or row["remaining"] <= 0
            or quote is None
            or not quote.ltp
        ):
            return "manual SL requires an open owned trade and fresh LTP"
        tick = Decimal(row["tick"])
        target = round_tick(target, tick)
        current = Decimal(row["stop_target"] or row["option_sl"])
        if not current < target < round_tick(quote.ltp, tick):
            return "manual SL must tighten and stay below live LTP"
        with self.db.db:
            self.db.write(
                "UPDATE trades SET manual_stop=? WHERE id=?", (str(target), key)
            )
        self.engine.wakeup.set()
        return "manual SL queued"

    def observe_runner(self, security: str, quote: Quote) -> None:
        """Keep eligible peaks even while the previous broker amendment is pending."""
        for r in self.db.all(
            """SELECT * FROM trades WHERE security=? AND parity=1 AND source<>?
            AND mode='LIVE' AND state='OPEN' AND t1_handled=1 AND close_all=0
            AND CAST(runner_peak AS REAL)<?""",
            (security, JITU, float(quote.bid)),
        ):
            self.runner_floor(self.db.trade(r["id"]), Decimal(r["tick"]), quote)

    def runner_floor(
        self, row: sqlite3.Row, tick: Decimal, quote: Quote | None = None
    ) -> tuple[Decimal, bool]:
        key = row["id"]
        fills = self.db.all(
            "SELECT f.quantity,f.price FROM fills f JOIN orders o ON o.id=f.order_id WHERE o.trade=? AND o.side='BUY'",
            (key,),
        )
        cost = sum(
            (Decimal(fill["price"]) * fill["quantity"] for fill in fills), Decimal(0)
        )
        entry = cost / sum(fill["quantity"] for fill in fills)
        # The first dispatch reserves the full tranche. Retries only sell its remainder.
        tranche = self.db.one(
            """SELECT coalesce(sum(f.quantity),0) >= (
                   SELECT quantity FROM orders
                   WHERE trade=? AND t1_tranche=1 AND sent_at IS NOT NULL
                   ORDER BY rowid LIMIT 1
               ) AS complete
               FROM fills f JOIN orders o ON o.id=f.order_id
               WHERE o.trade=? AND o.t1_tranche=1""",
            (key, key),
        )
        if tranche and tranche["complete"]:
            floor = max(
                Decimal(row["trail_floor"] or 0),
                runner_lock(entry, Decimal(row["option_t1"]), tick),
            )
            peak = Decimal(row["runner_peak"] or 0)
            if quote and quote.bid_qty >= row["remaining"] and quote.bid > peak:
                peak = quote.bid
                floor = stepped_floor(entry, peak, floor, tick)
                if peak >= Decimal(row["option_t2"]):
                    floor = max(floor, Decimal(row["option_t1"]))
                with self.db.db:
                    self.db.write(
                        "UPDATE trades SET runner_peak=?,trail_floor=?,highest_milestone=max(highest_milestone,?) WHERE id=?",
                        (
                            str(peak),
                            str(floor),
                            2 if peak >= Decimal(row["option_t2"]) else 1,
                            key,
                        ),
                    )
            return floor, True
        return round_tick(entry, tick), False

    def profit_lock_ready(self, row: sqlite3.Row, floor: Decimal) -> bool:
        if row["close_all"]:
            return False
        quote = self.engine.quotes.get(row["security"])
        if quote is None or quote.ltp is None:
            return False
        if min(quote.bid, quote.ltp) > floor:
            return True
        with self.db.db:
            self.engine.request_close(row["id"], "runner profit lock")
        self.engine.reconcile_wakeup.set()
        return False

    async def position_matches(
        self, row: sqlite3.Row, scope: ExitScope | None = None
    ) -> bool:
        """An account net is a ceiling. It never assigns another signal's units."""
        try:
            if (
                scope
                and row["id"] == scope.trade
                and row["remaining"] == scope.remaining
                and elapsed_ms(scope.observed_ns) <= 250
                and self.engine.account_fresh()
            ):
                net = scope.positions
            else:
                net = await self.dhan.scoped_positions()
        except BrokerError:
            self.note(row["id"], "SELL_BLOCKED_POSITIONS_UNAVAILABLE")
            return False
        if not self.engine.account_fresh():
            return False
        own = self.db.one(
            "SELECT coalesce(sum(remaining),0) n FROM ownership WHERE mode='LIVE' AND security=? AND product=?",
            (row["security"], row["product"]),
        )
        assert own is not None
        qty = net.get((row["security"], row["product"]), 0)
        if qty <= 0 or qty != own["n"]:
            self.note(
                row["id"],
                "NAKED_SHORT_PREVENTED" if qty <= 0 else "SCOPED_POSITION_MISMATCH",
            )
            return False
        return True

    async def protect_or_exit(
        self,
        row: sqlite3.Row,
        stop: sqlite3.Row | None,
        buy_open: bool,
        scope: ExitScope | None = None,
    ) -> None:
        key, remaining = row["id"], row["remaining"]
        tick = Decimal(row["tick"])
        if stop and (
            stop["status"] != "OPEN"
            or stop["pending_quantity"] is not None
            or stop["broker_status"] not in WORKING_STOP
        ):
            return
        if stop and stop["cancel_sent"]:
            await self.cancel(row, stop, "SL_CANCEL_FAILED_EXIT_ABORTED")
            return
        current = Decimal(
            stop["trigger_price"] if stop else row["stop_target"] or row["option_sl"]
        )
        covered = stop["quantity"] - self.filled(stop) if stop else 0
        if row["sl_failures"] >= 2 and not stop and not row["close_all"]:
            with self.db.db:
                self.engine.request_close(key, "HARD_SL_FAILED_EMERGENCY_EXIT")
            self.note(key, "HARD_SL_FAILED_EMERGENCY_EXIT")
            row = self.db.trade(key)
        quote = self.engine.quotes.get(row["security"])
        milestone = row["highest_milestone"]
        if row["source"] == JITU and quote and not row["close_all"]:
            floor = max(
                current, Decimal(row["manual_stop"] or 0), Decimal(row["option_sl"])
            )
            if (
                (row["option_t1"] and quote.bid >= Decimal(row["option_t1"]))
                or (floor > current or stop is None)
                and (quote.bid <= floor or (quote.ltp and quote.ltp <= floor))
            ):
                with self.db.db:
                    self.engine.request_close(
                        key,
                        "Jitu target"
                        if row["option_t1"] and quote.bid >= Decimal(row["option_t1"])
                        else "Jitu stop crossed",
                    )
                row = self.db.trade(key)
        if quote and row["source"] != JITU:
            if quote.bid >= Decimal(row["option_t2"]):
                milestone = 2
            elif quote.bid >= Decimal(row["option_t1"]):
                milestone = max(milestone, 1)
        if milestone != row["highest_milestone"]:
            with self.db.db:
                self.db.write(
                    "UPDATE trades SET highest_milestone=? WHERE id=?", (milestone, key)
                )

        lots = max(1, remaining // row["lot"])
        if not buy_open and not row["exit_kind"] and not row["exit_block"]:
            if row["close_all"] or (
                milestone and not row["t1_handled"] and (lots > 1 or not row["hold_t1"])
            ):
                kind = "FULL" if row["close_all"] else "T1_FULL" if lots <= 1 else "T1"
                units = (
                    remaining
                    if kind != "T1"
                    else max(1, round(lots * 0.5)) * row["lot"]
                )
                with self.db.db:
                    self.db.write(
                        """UPDATE trades SET exit_kind=?,exit_units=?,exit_attempt=0,exit_price=NULL,
                           exit_started=? WHERE id=?""",
                        (kind, units, self.now().isoformat(), key),
                    )
                row = self.db.trade(key)
        if row["close_all"] and row["exit_kind"] in {"T1", "T1_FULL"}:
            with self.db.db:
                self.db.write(
                    "UPDATE trades SET exit_kind='FULL',exit_units=?,exit_attempt=0,exit_price=NULL WHERE id=?",
                    (remaining, key),
                )
            row = self.db.trade(key)

        kind = row["exit_kind"]
        if kind and not buy_open and quote is not None and not row["exit_block"]:
            if row["exit_units"] and row["exit_attempt"] <= self.cfg.exit_max_retries:
                await self.sell(row, stop, current, covered, tick, scope)
                return
            with self.db.db:
                self.db.write(
                    "UPDATE trades SET exit_kind=NULL,exit_units=0,exit_block=? WHERE id=?",
                    (int(kind == "FULL" or not row["t1_handled"]), key),
                )
            if kind == "FULL" or not row["t1_handled"]:
                self.note(key, "EXIT_CHASE_EXHAUSTED")

        desired = (
            max(current, Decimal(row["option_sl"]))
            if row["source"] == JITU
            else current
        )
        profit_lock = None
        hold = bool(row["hold_t1"] and lots == 1)
        runner = not buy_open and (row["t1_handled"] or hold)
        if milestone and runner and row["source"] != JITU:
            floor, locked = self.runner_floor(row, tick, quote)
            if locked and milestone >= 2:
                floor = max(floor, Decimal(row["option_t1"]))
            if (
                locked
                and stop
                and current
                >= runner_lock(
                    Decimal(str(row["avg_buy"])), Decimal(row["option_t1"]), tick
                )
                and floor < current + RUNNER_STEP
                and not (milestone >= 2 and current < Decimal(row["option_t1"]))
            ):
                floor = current
            if locked and (floor > current or (stop is None and floor == current)):
                if quote is None or quote.ltp is None:
                    floor = current
                elif not self.profit_lock_ready(row, floor):
                    return
                else:
                    profit_lock = floor
            desired = max(desired, floor)
        if milestone >= 2 and runner and row["source"] != JITU:
            desired = max(desired, round_tick(Decimal(row["option_t1"]), tick))
        atr = round_tick(Decimal(row["locked_option_sl"] or 0), tick)
        original_one_hold = bool(row["hold_t1"] and row["initial_lots"] == 1)
        if row["atr_active"] and (
            (milestone < 2 and not original_one_hold)
            or (milestone >= 2 and runner and atr > Decimal(row["option_t1"]))
        ):
            desired = max(desired, atr)
        if row["manual_stop"] and quote and quote.ltp:
            manual = round_tick(Decimal(row["manual_stop"]), tick)
            if current < manual < round_tick(quote.ltp, tick):
                desired = max(desired, manual)
        if stop is None:
            if row["sl_failures"] >= 2:
                return
            if buy_open:
                desired = current
            await self.arm(row, remaining, desired, tick, profit_lock=profit_lock)
        elif covered != remaining or desired > current:
            if (
                row["note"] == "SL_QUANTITY_SYNC_REJECTED"
                and covered != remaining
                and not kind
            ):
                await self.cancel(row, stop, "SL_CANCEL_FAILED_EXIT_ABORTED")
            else:
                await self.amend(row, stop, remaining, desired, profit_lock=profit_lock)
        elif hold and milestone and not row["t1_handled"] and not buy_open:
            with self.db.db:
                self.db.write("UPDATE trades SET t1_handled=1 WHERE id=?", (key,))
            self.engine.reconcile_wakeup.set()

    async def arm(
        self,
        row: sqlite3.Row,
        units: int,
        trigger: Decimal,
        tick: Decimal,
        *,
        profit_lock: Decimal | None = None,
    ) -> None:
        price = stop_limit(trigger, tick, self.cfg.sl_limit_gap_pts)
        if not 0 < price < trigger or units <= 0:
            self.note(row["id"], "INVALID_STOP_TERMS")
            return
        with self.db.db:
            order = self.db.intent(row["id"], Side.SELL, units, str(trigger))
        await self.submit(
            row, order, Side.SELL, units, price, trigger, profit_lock=profit_lock
        )

    async def sell(
        self,
        row: sqlite3.Row,
        stop: sqlite3.Row | None,
        current: Decimal,
        covered: int,
        tick: Decimal,
        scope: ExitScope | None = None,
    ) -> None:
        key = row["id"]
        if not await self.position_matches(row, scope if stop is None else None):
            return
        current_row = self.db.trade(key)
        if current_row["close_all"] and row["exit_kind"] in {"T1", "T1_FULL"}:
            self.engine.wakeup.set()
            return
        units = min(row["remaining"], row["exit_units"])
        tranche = row["exit_kind"] in {"T1", "T1_FULL"}
        residual = row["remaining"] - units
        if stop:
            if not tranche or not residual:
                await self.cancel(row, stop, "SL_CANCEL_FAILED_EXIT_ABORTED")
                return
            if covered != residual:
                await self.amend(row, stop, residual, current)
                return
        elif tranche and residual:
            # Arm the reduced runner before admitting a tranche after external stop loss.
            await self.arm(row, residual, current, tick)
            return
        quote = self.engine.quotes.get(row["security"])
        if quote is None:
            return
        price = (
            max(
                tick,
                round_tick(
                    Decimal(row["exit_price"]) - self.cfg.exit_chase_step_pts, tick
                ),
            )
            if row["exit_price"]
            else exit_seed(quote.bid, tick)
        )
        with self.db.db:
            order = self.db.intent(key, Side.SELL, units, t1_tranche=tranche)
        await self.submit(
            row, order, Side.SELL, units, price, tranche=tranche, pricing_quote=quote
        )

    async def reconcile_external_reduction(
        self, security: str, product: str, quantity: int
    ) -> None:
        """Reduce a sole owner's stop without inventing attribution for external fills."""
        owners = self.db.all(
            """SELECT * FROM ownership WHERE mode='LIVE' AND security=? AND product=?
               AND remaining<>0""",
            (security, product),
        )
        if len(owners) != 1 or quantity < 0:
            return
        row = owners[0]
        if (
            not row["parity"]
            or not self.allowed(row)
            or not 0 <= quantity < row["remaining"]
        ):
            return
        orders = self.orders(row["id"])
        if any(
            order["trigger_price"] is None or order["status"] != "OPEN"
            for order in orders
        ):
            return
        try:
            confirmed = await self.dhan.scoped_positions()
        except BrokerError:
            return
        if confirmed.get((security, product), 0) != quantity:
            return
        self.note(row["id"], "EXTERNAL_REDUCTION_REQUIRES_FILL_ATTRIBUTION")
        stop = orders[0] if orders else None
        if stop and stop["pending_quantity"] is not None:
            return
        if quantity == 0:
            if stop:
                await self.cancel(row, stop, "ORPHAN_SL_CANCEL_FAILED")
            return
        if stop and stop["cancel_sent"]:
            return
        tick = Decimal(row["tick"])
        if stop is None:
            if row["sl_failures"] < 2:
                await self.arm(
                    row, quantity, Decimal(row["stop_target"] or row["option_sl"]), tick
                )
        elif (
            stop["broker_status"] in WORKING_STOP
            and stop["quantity"] - self.filled(stop) != quantity
        ):
            await self.amend(row, stop, quantity, Decimal(stop["trigger_price"]))

    async def advance(
        self, row: sqlite3.Row, verified: bool, scope: ExitScope | None = None
    ) -> None:
        if not self.allowed(row):
            return
        orders = self.orders(row["id"])
        stop = next(
            (order for order in orders if order["trigger_price"] is not None), None
        )
        regular = next(
            (order for order in orders if order["trigger_price"] is None), None
        )
        if regular and regular["status"] in {"OPEN", "UNCERTAIN"}:
            elapsed = (
                (
                    self.now() - datetime.fromisoformat(regular["sent_at"])
                ).total_seconds()
                if regular["sent_at"]
                else 0
            )
            buying = regular["side"] == "BUY"
            if (
                regular["broker_id"]
                and (
                    elapsed
                    >= (
                        self.cfg.entry_watchdog_sec
                        if buying
                        else self.cfg.exit_watchdog_sec
                    )
                    or (
                        buying
                        and (
                            self.filled(regular)
                            or row["close_all"]
                            or self.engine.paused
                            or not self.provider_enabled(row)
                        )
                    )
                )
                and self.cancel_due(regular)
            ):
                await self.cancel(
                    row,
                    regular,
                    "ENTRY_CANCEL_UNCONFIRMED" if buying else "EXIT_CANCEL_UNCONFIRMED",
                )
                return
            if not buying or not row["remaining"]:
                return
        if not verified:
            return
        if row["remaining"] == 0 and row["bought"] and stop:
            await self.cancel(row, stop, "ORPHAN_SL_CANCEL_FAILED")
        elif row["remaining"] > 0:
            await self.protect_or_exit(row, stop, regular is not None, scope)
        elif not row["bought"] and (not regular or regular["status"] == "PREPARED"):
            await self.buy(row, regular)
