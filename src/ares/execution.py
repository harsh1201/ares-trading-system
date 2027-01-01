"""Coordinate provider actions against durable per-signal ownership."""

import asyncio
import hmac
import json
import logging
import sqlite3
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from datetime import time as clock_time
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, DecimalException
from pathlib import Path
from time import perf_counter_ns, time

from ares.broker import TERMINAL, BrokerError, LiveBroker, Shadow
from ares.config import DEFAULT_FIXED_LOTS, Settings, valid_span_capital
from ares.instruments import Instruments
from ares.jitu_live import JituLive
from ares.ledger import (
    ACTIVE,
    MAX_ORDER_UNITS,
    PENDING,
    Ledger,
    command_proof,
    lot_override,
    utc,
)
from ares.locks import exclusive, file_stamp
from ares.market_data import Quotes, limit_price
from ares.market_recorder import MarketRecorder, capture
from ares.models import (
    IST,
    MAX_OPTION_PRICE_INR,
    TELEGRAM_FUTURE_SKEW_SECONDS,
    Event,
    Kind,
    Message,
    Mode,
    Quote,
    Side,
    Snapshot,
    Ticket,
    elapsed_ms,
)
from ares.parsers import PARSERS
from ares.providers import JITU, Research, configure, registry, size
from ares.runtime_log import lifecycle
from ares.super_orders import (
    LegName,
    NativeSnapshot,
    SuperOrderAdapter,
    SuperOrderJournal,
    payload,
)
from ares.talos import (
    CANCEL_RETRY_SECONDS,
    MAX_CANCEL_ATTEMPTS,
    ExitScope,
    TalosExecution,
    entry_ceiling,
)
from ares.trading_calendar import expiry_eligible, trading_open

MUTATIONS = frozenset({Kind.ENTRY, Kind.EXIT, Kind.PARTIAL, Kind.STOP})
OUTSIDE_ENTRY_BRACKET = "executable quote outside option SL/T1 bracket"
ENTRY_LIMIT_AT_TARGET = "entry limit reaches or exceeds option T1"
MAX_EXIT_RETRIES = 2
URGENT_EXIT_WORKING_SECONDS = 3
URGENT_EXIT_MAX_SLIPPAGE_TICKS = 4
URGENT_EXIT_FLOOR = "urgent exit bid below the bounded limit"
URGENT_EXIT_NO_BOOK = "urgent exit book unavailable after stop cancellation"
T2_BOOK_LOST = "T2 book lost before target dispatch"
MAX_T1_ATTEMPTS = 3
NATIVE_EXIT_BLOCKED = (
    "Native exit requested. Protected early exit is not verified. "
    "Existing protective legs remain in place; review the owned Super Order in Dhan."
)
MASTER_REFRESH_BLOCK = "instrument master replacement in progress"
MASTER_RELOAD_BLOCK = "waiting to load the replacement instrument master"
CALENDAR_BLOCK = "NSE F&O session or expiry is not currently verified"


class Engine:
    def __init__(
        self,
        settings: Settings,
        ledger: Ledger,
        instruments: Instruments,
        quotes: Quotes,
        broker: LiveBroker | None = None,
        secret: str = "",
        capture_only: bool = False,
        lock_shadow_expiry: bool = False,
        native: SuperOrderAdapter | None = None,
        normal_native: bool = False,
        legacy_native_fixture: bool = False,
        master_path: Path | None = None,
        master_stamp: tuple[int, int, int] | None = None,
        market_recorder: MarketRecorder | None = None,
    ):
        self.providers = registry(settings)
        self.research = Research(ledger, settings, instruments, master_path)
        self.settings = settings
        self.ledger = ledger
        self.instruments = instruments
        self.quotes = quotes
        self.broker = (
            None if settings.shadow.independent_exit and native is None else broker
        )
        self.native = native
        self.normal_native = normal_native
        self.master_path = master_path
        self.master_stamp = master_stamp
        self.market_recorder = market_recorder
        self.jitu = JituLive(self)
        self.research.live = self.jitu
        self.research.recorder = market_recorder
        self.talos = (
            TalosExecution(self)
            if normal_native and native and not legacy_native_fixture
            else None
        )
        self.native_cycle = asyncio.Lock()
        self.native_order_access = False
        self.startup_live_pending = False
        self.session_preflight_ready = not settings.native_unattended
        self.native_expiry_available = bool(
            native
            and settings.live
            and any(
                contract.expiry == settings.live.expiry
                for contract in instruments.by_id.values()
            )
        )
        self.protection = SuperOrderJournal(ledger) if native else None
        self.secret = secret
        self.capture_only = capture_only
        self.lock_shadow_expiry = lock_shadow_expiry
        self.mode = Mode.SHADOW
        self.paused = ledger.setting("paused") == "true"
        self.ready_ns = 0
        self._buy_recovery = ledger.setting("buy_recovery") == "pending"
        self._first_healthy_ns = 0
        self._checked_failure_ns = 0
        self.last_primary_ns = 0
        self.telegram_ready = False
        self.market_connected = False
        self.market_version = 0
        self.subscriptions_changed = asyncio.Event()
        self.wakeup = asyncio.Event()
        self.reconcile_wakeup = asyncio.Event()
        self.receipts: dict[str, int] = {}
        self.intents: dict[str, int] = {}
        self.sent: dict[str, int] = {}
        self.acks: dict[str, int] = {}
        self.exit_receipts: dict[str, int] = {}

    def current_time(self) -> datetime:
        return datetime.now(UTC)

    @property
    def native_authorized(self) -> bool:
        return (
            self.settings.normal_live_authorized
            if self.normal_native
            else self.settings.native_live_verified
        )

    def recover(self) -> None:
        db = self.ledger
        with db.db:
            db.write(
                "UPDATE orders SET status='SKIPPED', note='restart suppressed unsent entry' "
                "WHERE side='BUY' AND (status='PREPARED' OR (status='SENDING' "
                "AND trade IN (SELECT id FROM trades WHERE mode='SHADOW')))"
            )
            db.write(
                "UPDATE orders SET status='PREPARED', note='restart recovered simulated exit' "
                "WHERE side='SELL' AND status='SENDING' "
                "AND trade IN (SELECT id FROM trades WHERE mode='SHADOW')"
            )
            db.write(
                "UPDATE orders SET status='UNCERTAIN', note='restart during submission' "
                "WHERE status='SENDING'"
            )
            db.write(
                """UPDATE orders SET status='SKIPPED',note='rebuild unsent TALOS sell from broker evidence'
                   WHERE status='PREPARED' AND side='SELL'
                     AND trade IN (SELECT id FROM trades WHERE parity=1)"""
            )
            db.write(
                "UPDATE commands SET result='expired on restart' WHERE result IS NULL"
            )
            for row in db.all(f"SELECT id FROM trades WHERE state IN {ACTIVE}"):
                db.finalize(row["id"])
        db.status("mode", self.mode)
        if self.native and self.settings.native_startup_live:
            policy = self.settings.live
            self.startup_live_pending = bool(
                policy
                and policy.session_day
                and db.setting("span_mode") != "SHADOW"
                and db.setting("native_startup_shadow_day")
                != policy.session_day.isoformat()
            )
            db.status(
                "startup_live_pending", "yes" if self.startup_live_pending else "no"
            )
        db.status("lot_controls", "enabled")
        if self.talos:
            db.status(
                "sizing_mode",
                "dynamic" if self.settings.dynamic_sizing_enabled else "fixed",
            )
        db.status("paused", str(self.paused).lower())
        db.status(
            "reconciliation",
            "awaiting broker" if self.broker else "broker not configured",
        )
        if self.settings.shadow.independent_exit:
            db.status("recovery", "SHADOW ledger restored; waiting for market data")
        self.subscriptions_changed.set()
        self.wakeup.set()

    def ingest(self, msg: Message) -> str:
        if msg.source == JITU:
            if JITU not in self.providers:
                return "source not configured"
            try:
                previous = self.research.wanted
                result = self.research.ingest(
                    msg, self.paused or self.capture_only, self.current_time()
                )
                if previous != self.research.wanted:
                    self.subscriptions_changed.set()
                return result
            except Exception as exc:
                lifecycle(
                    "research_ingress_error", logging.WARNING, error=type(exc).__name__
                )
                return "research ingestion failed"
        self.last_primary_ns = perf_counter_ns()
        parser = PARSERS.get(self.settings.sources.get(msg.source, ""))
        if msg.content_protected:
            event = Event(Kind.IGNORED, "Telegram content protection; metadata only")
        elif parser and msg.operation != "delete":
            event = parser(msg.text)
        else:
            event = Event(
                Kind.IGNORED, "deletion recorded" if parser else "source not configured"
            )
        parsed = perf_counter_ns()
        db = self.ledger
        order = trade = None
        validated = parsed
        provider_age = None
        if event.kind == Kind.ENTRY:
            if self.mode == Mode.SHADOW:
                provider_age = self.settings.shadow_provider_max_age
            elif self.native and self.native_authorized:
                provider_age = self.settings.native_provider_max_age
        with ExitStack() as admission, db.db:
            recovered_close = self.authenticated_recovered_close(msg, event)
            record = db.message(msg, event)
            if record is None and recovered_close:
                prior = db.one(
                    """SELECT id FROM messages WHERE source=? AND message=? AND revision=?
                       AND outcome='historical; audit only'""",
                    (msg.source, msg.message_id, msg.revision),
                )
                record = prior["id"] if prior else None
            if record is None:
                return "duplicate revision"
            if event.kind in {Kind.IGNORED, Kind.UNSUPPORTED}:
                outcome = event.reason
            elif msg.historical and not recovered_close:
                outcome = "historical; audit only"
            elif (
                msg.recovered
                and event.kind == Kind.ENTRY
                and (msg.observed_at - msg.sent_at).total_seconds()
                > self.settings.max_age
            ):
                outcome = "stale recovered entry; audit only"
            elif event.signal and event.signal.partition("-")[0] in {
                "SAMPLE",
                "REPLAY",
            }:
                outcome = "sample or replay signal; audit only"
            elif self.capture_only and event.kind != Kind.EXIT:
                outcome = "capture only; SHADOW execution settings incomplete"
            elif provider_age is not None and not event.signal:
                outcome = "entry requires explicit signal ID"
            elif (
                event.kind == Kind.ENTRY
                and event.provider_at
                and not -self.settings.max_age
                <= (msg.sent_at - event.provider_at).total_seconds()
                <= (provider_age if provider_age is not None else self.settings.max_age)
            ):
                outcome = "provider and Telegram timestamps disagree"
            elif event.kind in MUTATIONS and db.one(
                """SELECT 1 FROM messages WHERE source=? AND message=? AND id<>?
                   AND outcome IN ('entry prepared','partial exit requested','full exit requested')""",
                (msg.source, msg.message_id, record),
            ):
                outcome = "mutation already applied for message"
            elif event.kind == Kind.ENTRY:
                if self.mode == Mode.LIVE and self.master_path is not None:
                    try:
                        admission.enter_context(
                            exclusive(self.master_path.with_suffix(".lock"))
                        )
                    except (OSError, RuntimeError):
                        outcome = MASTER_REFRESH_BLOCK
                    else:
                        outcome, trade, order, validated = self.admit_entry(msg, event)
                else:
                    outcome, trade, order, validated = self.admit_entry(msg, event)
            else:
                outcome, trade = self.apply_update(msg, event)
            db.write(
                "UPDATE messages SET outcome=?,trade=? WHERE id=?",
                (outcome, trade, record),
            )
        durable = perf_counter_ns()
        admitted = db.trade(trade) if trade else None
        mode = admitted["mode"] if admitted is not None else self.mode
        if order:
            self.receipts[order] = msg.received_ns
            self.intents[order] = durable
            self.subscriptions_changed.set()
        if (
            trade
            and event.active_option_stop is not None
            and outcome == "provider update recorded"
        ):
            self.check_option_exit(db.trade(trade)["security"], msg.received_ns, trade)
        if trade and outcome == "full exit requested":
            if db.trade(trade)["state"] == "CLOSED":
                with db.db:
                    db.latency(
                        "exit_to_flat_observed",
                        mode,
                        elapsed_ms(msg.received_ns, durable),
                    )
            else:
                self.exit_receipts.setdefault(trade, msg.received_ns)
        with db.db:
            db.latency("receipt_to_parse", mode, elapsed_ms(msg.received_ns, parsed))
            if order:
                db.latency("parse_to_validation", mode, elapsed_ms(parsed, validated))
                db.latency("validation_to_intent", mode, elapsed_ms(validated, durable))
            if event.provider_at and msg.operation == "new" and not msg.historical:
                if (
                    abs((msg.sent_at - event.provider_at).total_seconds())
                    <= self.settings.max_age
                ):
                    db.latency(
                        "provider_to_receipt",
                        mode,
                        (msg.observed_at - event.provider_at).total_seconds() * 1000,
                    )
        self.wakeup.set()
        if outcome == "full exit requested":
            self.reconcile_wakeup.set()
        lifecycle(
            "signal_decision",
            signal=event.signal,
            kind=event.kind,
            mode=mode,
            message=msg.message_id,
            outcome=outcome,
            trade=trade,
            correlation=order,
            recovered=msg.recovered,
        )
        recorder = self.market_recorder
        if (
            recorder is not None
            and admitted is not None
            and order
            and trade
            and mode == Mode.LIVE
        ):
            capture(
                lambda: recorder.entry(admitted["security"], trade, order, durable),
                recorder,
            )
        return outcome

    def admit_entry(
        self, msg: Message, event: Event
    ) -> tuple[str, str | None, str | None, int]:
        db = self.ledger
        now = datetime.now(UTC)
        day = msg.sent_at.astimezone(IST).date()
        policy = (
            self.settings.shadow if self.mode == Mode.SHADOW else self.settings.live
        )
        contract = (
            self.instruments.resolve(
                event.expiry or policy.expiry, event.strike, event.option, day
            )
            if policy
            else None
        )
        reason = ""
        age = (msg.observed_at - msg.sent_at).total_seconds()
        if (
            msg.operation != "new"
            or not -TELEGRAM_FUTURE_SKEW_SECONDS <= age <= self.settings.max_age
            or day != now.astimezone(IST).date()
        ):
            reason = "edited or stale entry"
        elif self.paused or db.setting("span_enabled", "on") != "on":
            reason = "new entries paused"
        elif (
            msg.source != JITU
            and db.setting("span_style", "fixed") == "capital"
            and not valid_span_capital(db.setting("span_capital", "0"))
        ):
            reason = "Spanquant dedicated funds must be between ₹25,000 and ₹2,00,000"
        elif self.mode == Mode.LIVE and (
            blocked := self.native_session_input_block(now)
        ):
            reason = blocked
        elif self.startup_live_pending:
            blocker = self.live_entry_block(now)
            reason = "LIVE startup requested; waiting for runtime safety checks"
            if self.normal_native and blocker:
                reason = f"LIVE startup pending: {blocker}"
        elif policy and policy.independent_exit:
            reason = self.managed_entry_block()
            if not reason and self.mode == Mode.LIVE and not event.signal:
                reason = "native LIVE entry requires explicit signal ID"
            if not reason and (
                policy.entry_cutoff is not None
                and now.astimezone(IST).time() >= policy.entry_cutoff
            ):
                reason = "intraday entry cutoff"
            elif not reason and not (
                event.option_stop
                and event.option_targets
                and 0
                < event.option_stop
                < event.option_targets[0]
                <= MAX_OPTION_PRICE_INR
            ):
                reason = "valid option SL and T1 required"
            elif not reason and db.one(
                f"SELECT 1 FROM trades WHERE option_sl IS NOT NULL AND day<? AND state IN {ACTIVE} LIMIT 1",
                (day.isoformat(),),
            ):
                reason = "unresolved prior intraday position"
        if reason:
            return reason, None, None, perf_counter_ns()
        if self.mode == Mode.LIVE and not self.live_configured(now):
            reason = "LIVE prerequisites unavailable"
        elif self.mode == Mode.LIVE and not self.trusted(msg):
            reason = "unverified LIVE signal sender"
        elif (
            (
                self.lock_shadow_expiry
                or (self.mode == Mode.LIVE and self.native is not None)
            )
            and policy
            and event.expiry is not None
            and event.expiry != policy.expiry
        ):
            reason = f"signal expiry conflicts with the configured {self.mode} expiry"
        elif not policy or not contract:
            reason = "exact expiry or contract unavailable"
        elif db.one(
            "SELECT 1 FROM trades WHERE source=? AND (message=? OR (signal=? AND day=?))",
            (msg.source, msg.message_id, event.signal, day.isoformat()),
        ):
            reason = "duplicate signal lifecycle"
        elif event.signal and db.one(
            """SELECT 1 FROM messages WHERE source=?
               AND ((message>? AND outcome='update has no unique active trade')
                    OR (? AND outcome IN ('update has no unique active trade','historical; audit only')))
               AND date(sent_at,'+05:30')=?
               AND json_extract(event,'$.signal')=? AND json_extract(event,'$.kind')='exit'
               LIMIT 1""",
            (
                msg.source,
                msg.message_id,
                (
                    self.mode == Mode.SHADOW
                    and self.settings.shadow_provider_max_age is not None
                )
                or (self.mode == Mode.LIVE and self.native is not None),
                day.isoformat(),
                event.signal,
            ),
        ):
            reason = "closure already observed before entry delivery"
        elif self.normal_native and self.mode == Mode.LIVE:
            # Existing contracts share a subscription and have no per-trade cap.
            subscriptions = db.one(
                f"""SELECT count(DISTINCT security) AS active FROM trades
                    WHERE state IN {ACTIVE} AND mode IN ('SHADOW','LIVE') AND security<>?""",
                (contract.security_id,),
            )
            if (
                subscriptions is not None
                and subscriptions["active"] >= self.settings.quote_batch
            ):
                reason = "market-data subscription capacity reached for a new contract"
        elif db.one(
            f"SELECT id FROM trades WHERE state IN {ACTIVE} LIMIT 1 OFFSET ?",
            (self.settings.max_active - 1,),
        ):
            reason = "active signal capacity reached"
        if reason or not contract or not policy:
            return reason, None, None, perf_counter_ns()
        normal_live = self.normal_native and self.mode == Mode.LIVE
        option_t2 = None
        if normal_live:
            if self.talos and (event.option_entry is None or event.option_entry <= 0):
                return (
                    "valid provider option entry required",
                    None,
                    None,
                    perf_counter_ns(),
                )
            levels = event.option_targets
            stop = event.option_stop
            if (
                levels is None
                or stop is None
                or not all(level.is_finite() for level in (stop, *levels))
                or not contract.tick
                < stop
                < levels[0]
                < levels[1]
                <= MAX_OPTION_PRICE_INR
                or any(level % contract.tick for level in (stop, *levels))
            ):
                return (
                    "valid tick-aligned option SL, T1 and T2 required",
                    None,
                    None,
                    perf_counter_ns(),
                )
            option_t2 = str(levels[1])
        validated = perf_counter_ns()
        key = f"{msg.source}/{msg.message_id}"
        fixed = policy.lots
        if (
            normal_live
            and self.talos
            and self.settings.fixed_lots != DEFAULT_FIXED_LOTS
        ):
            fixed = self.settings.fixed_lots
        lots = (
            lot_override(
                db.setting("span_fixed") or db.setting(f"lots_override_{self.mode}"),
                fixed,
            )
            if db.setting("span_style") != "capital"
            else 1
        )
        if self.mode == Mode.LIVE and db.one(
            f"""SELECT 1 FROM trades t WHERE t.mode='LIVE' AND t.source<>?
                AND t.security=? AND t.product=? AND (t.account_scope=? OR t.account_scope='' OR ?='')
                AND (t.state IN {ACTIVE} OR EXISTS(SELECT 1 FROM orders o WHERE o.trade=t.id AND o.status IN {PENDING}))""",
            (
                msg.source,
                contract.security_id,
                policy.product,
                self.settings.native_live_account,
                self.settings.native_live_account,
            ),
        ):
            return "provider ownership conflict", None, None, validated
        style = db.setting("span_style", "fixed")
        quantity = lots * contract.lot
        if style == "capital" and normal_live and self.talos:
            assert event.option_entry is not None
            assert event.option_stop is not None
            assert event.option_targets is not None
            ceiling = entry_ceiling(
                event.option_entry,
                event.option_stop,
                event.option_targets[0],
                contract.tick,
                self.settings,
            )
            budget = max(
                Decimal(0),
                db.available_allocation("span", "LIVE") - policy.estimated_fee,
            )
            affordable_lots = int(budget // (ceiling * contract.lot))
            quantity = (
                min(affordable_lots, MAX_ORDER_UNITS // contract.lot) * contract.lot
            )
            if quantity <= 0:
                return (
                    "dedicated funds cannot afford one lot at the entry ceiling",
                    None,
                    None,
                    validated,
                )
        if (
            style == "capital"
            and self.mode == Mode.LIVE
            and not (normal_live and self.talos)
        ):
            return "dedicated funds require TALOS", None, None, validated
        if style == "capital" and self.mode == Mode.SHADOW:
            if (
                not event.option_entry
                or not event.option_stop
                or not policy.independent_exit
            ):
                return "capital sizing requires premium levels", None, None, validated
            # Size at the fresh executable limit inside the dispatch gate.
            quantity = contract.lot
        if quantity > MAX_ORDER_UNITS:
            return (
                "requested lot count exceeds the supported order quantity",
                None,
                None,
                validated,
            )
        db.write(
            """INSERT INTO trades(
                   id,source,message,signal,strategy,bias,day,security,expiry,lot,tick,mode,
                   product,requested,buffer_ticks,fee,opened_at,last_stop,normal_order,account_scope,sizing
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                key,
                msg.source,
                msg.message_id,
                event.signal,
                event.strategy or "",
                event.bias or "",
                day.isoformat(),
                contract.security_id,
                contract.expiry.isoformat(),
                contract.lot,
                str(contract.tick),
                self.mode,
                policy.product,
                quantity,
                policy.buffer_ticks,
                str(policy.estimated_fee),
                msg.sent_at.isoformat(),
                str(event.stop),
                int(normal_live),
                self.settings.native_live_account,
                db.setting("span_capital", "0") if style == "capital" else "",
            ),
        )
        if policy.independent_exit:
            assert event.option_stop is not None and event.option_targets is not None
            db.write(
                "UPDATE trades SET option_sl=?,option_t1=?,option_t2=? WHERE id=?",
                (str(event.option_stop), str(event.option_targets[0]), option_t2, key),
            )
        if normal_live and self.talos:
            db.write(
                "UPDATE trades SET parity=1,entry_anchor=?,hold_t1=? WHERE id=?",
                (str(event.option_entry), int(self.settings.one_lot_hold_t1), key),
            )
        return "entry prepared", key, db.intent(key, Side.BUY, quantity), validated

    def apply_update(self, msg: Message, event: Event) -> tuple[str, str | None]:
        if not event.signal:
            return "update missing explicit signal ID; informational only", None
        db = self.ledger
        if db.one(
            """SELECT 1 FROM messages WHERE source=? AND message=? AND revision<>?
               AND json_type(event,'$.signal') IS NOT NULL
               AND json_extract(event,'$.signal') IS NOT ? LIMIT 1""",
            (msg.source, msg.message_id, msg.revision, event.signal),
        ):
            return "update changed signal ID; informational only", None
        day = msg.sent_at.astimezone(IST).date().isoformat()
        rows = db.all(
            f"""SELECT id FROM trades
                WHERE source=? AND day=? AND signal=? AND state IN {ACTIVE}
                AND (? IS NULL OR strategy='' OR strategy=?)
                AND (? IS NULL OR bias='' OR bias=?)
                LIMIT 2""",
            (
                msg.source,
                day,
                event.signal,
                event.strategy,
                event.strategy,
                event.bias,
                event.bias,
            ),
        )
        age = (msg.observed_at - msg.sent_at).total_seconds()
        if (
            event.kind in MUTATIONS or event.status in {"T1_HIT", "T2_HIT"}
        ) and age < -TELEGRAM_FUTURE_SKEW_SECONDS:
            return "stale mutation update; operator review", rows[0]["id"] if len(
                rows
            ) == 1 else None
        if len(rows) != 1:
            return "update has no unique active trade", None
        key = rows[0]["id"]
        row = db.trade(key)
        if (
            row["mode"] == Mode.SHADOW
            and event.kind in MUTATIONS
            and age > self.settings.max_age
            and not self.authenticated_recovered_close(msg, event)
        ):
            return "stale mutation update; operator review", key
        if (
            row["mode"] == Mode.LIVE
            and (event.kind in MUTATIONS or event.status in {"T1_HIT", "T2_HIT"})
            and not self.trusted(msg)
        ):
            return "unverified LIVE signal sender", key
        opened = datetime.fromisoformat(row["opened_at"])
        if msg.sent_at < opened or (
            msg.sent_at == opened and msg.message_id <= row["message"]
        ):
            return "update precedes entry", key
        if event.kind == Kind.EXIT:
            if (
                row["close_all"]
                and not row["exit_block"]
                and row["exit_trigger"] != "option T2"
            ):
                return "full exit already requested", key
            self.request_close(key, "telegram")
            return "full exit requested", key
        if event.kind == Kind.PARTIAL:
            if row["option_sl"] is not None:
                return (
                    "partial instructions do not change independently managed positions",
                    key,
                )
            units = event.units or 0
            reserved = max(row["exit_target"] - row["sold"], 0)
            previous = db.all(
                "SELECT event FROM messages WHERE trade=? AND outcome='partial exit requested'",
                (key,),
            )
            if any(json.loads(item["event"])["units"] == units for item in previous):
                return "repeated partial size requires operator review", key
            if (
                row["close_all"]
                or row["exit_block"]
                or not units
                or units % row["lot"]
                or units > row["remaining"] - reserved
            ):
                return (
                    "partial amount exceeds unreserved owned lots or trade is closing",
                    key,
                )
            db.write(
                "UPDATE trades SET exit_target=?,state='EXIT' WHERE id=?",
                (max(row["exit_target"], row["sold"]) + units, key),
            )
            return "partial exit requested", key
        if self.talos and row["parity"] and not row["close_all"]:
            self.talos.observe(row, event, msg)
        if event.stop and event.stop > 0:
            db.write("UPDATE trades SET last_stop=? WHERE id=?", (str(event.stop), key))
        if (
            row["option_sl"] is not None
            and row["mode"] == Mode.SHADOW
            and event.active_option_stop is not None
            and not row["close_all"]
            and Decimal(row["option_sl"])
            < event.active_option_stop
            <= MAX_OPTION_PRICE_INR
        ):
            db.write(
                "UPDATE trades SET option_sl=? WHERE id=?",
                (str(event.active_option_stop), key),
            )
        return "provider update recorded", key

    def managed_entry_block(self) -> str:
        if not self.market_connected:
            return "market stream unavailable; entry blocked"
        if self.normal_native and self.mode == Mode.LIVE:
            return self.buy_recovery_block()
        for row in self.ledger.all(
            """SELECT security,exit_block FROM ownership
               WHERE mode='SHADOW' AND option_sl IS NOT NULL AND remaining>0"""
        ):
            if row["exit_block"]:
                return "managed exit needs operator review"
            if self.quotes.get(row["security"]) is None:
                return "waiting for fresh book on existing managed exposure"
        return ""

    def request_close(self, key: str, trigger: str = "operator") -> None:
        db = self.ledger
        remaining = db.trade(key)["remaining"]
        db.write(
            "UPDATE trades SET close_all=1,exit_block=0,exit_retry_at=NULL,exit_retries=0,state='EXIT',note='', "
            "exit_trigger=CASE WHEN exit_trigger='option T2' AND ?<>'option T2' THEN ? "
            "ELSE COALESCE(exit_trigger,?) END WHERE id=?",
            (trigger, trigger, trigger, key),
        )
        row = db.one(
            """SELECT id FROM orders WHERE trade=? AND status='PREPARED'
               AND (side='BUY' OR quantity<? OR t1_tranche=1)""",
            (key, remaining),
        )
        if row:
            db.write(
                "UPDATE orders SET status='SKIPPED',note='full closure superseded unsent order' WHERE id=?",
                (row["id"],),
            )
            self.forget(row["id"])
        db.finalize(key)
        self.subscriptions_changed.set()
        lifecycle("exit_requested", trade=key, trigger=trigger, remaining=remaining)

    def market_state(self, connected: bool) -> None:
        self.market_connected = connected
        self.market_version += 1
        if not connected:
            self.quotes.clear()
            self.research.books.clear()
            self.ledger.replace_market_marks({})
        self.ledger.status(
            "quotes",
            "stream connected; waiting for a fresh quote"
            if connected
            else "stream disconnected",
        )
        self.ledger.status(
            "recovery",
            "SHADOW subscriptions resuming"
            if connected
            else "SHADOW waiting for market stream",
        )
        self.wakeup.set()

    def observe_order_stream_status(self, status: str) -> None:
        self.ledger.status("order_stream", status)
        if self.talos:
            ready = status == "receiving broker order updates"
            if ready != self.talos.order_stream_ready:
                self.talos.order_stream_ready = ready
                self.talos.invalidate_stop_details()
                self.reconcile_wakeup.set()

    def observe_order_alert(self, order_id: str | None, received_ns: int) -> None:
        """An alert wakes REST verification; it never attributes a fill."""
        if self.talos:
            self.talos.invalidate_stop_details()
        self.reconcile_wakeup.set()
        self.ledger.status("order_stream_observed_at", utc())
        if self.native and order_id:
            owned = self.ledger.one(
                """SELECT o.id FROM orders o JOIN trades t ON t.id=o.trade
                   WHERE o.broker_id=? AND t.mode='LIVE' AND t.parity=1""",
                (order_id,),
            )
            if owned:
                lifecycle(
                    "owned_order_alert",
                    correlation=owned["id"],
                    observed_ns=received_ns,
                )

    def observe_market_quote(self, security: str, quote: Quote) -> None:
        if not self.market_connected:
            return
        self.quotes.put(security, quote)
        self.market_version += 1
        self.check_option_exit(security, quote.received_ns)
        self.wakeup.set()

    def check_option_exit(
        self, security: str, received: int, trade: str | None = None
    ) -> None:
        quote = self.quotes.get(security)
        if not self.market_connected or quote is None:
            return
        db = self.ledger
        candidates = db.all(
            """SELECT t.* FROM ownership t
               WHERE t.security=? AND (t.mode='SHADOW' OR t.normal_order=1)
               AND t.parity=0
               AND t.product='INTRADAY' AND t.state='OPEN' AND t.option_sl IS NOT NULL
               AND t.close_all=0 AND (? IS NULL OR t.id=?)
               AND (t.option_t2 IS NULL OR (
                   t.exit_block=0 AND t.t1_quantity IS NOT NULL AND EXISTS (
                       SELECT 1 FROM orders o WHERE o.trade=t.id AND o.status='OPEN'
                       AND o.broker_status='PENDING' AND o.cancel_sent=0
                       AND o.trigger_price=coalesce(t.runner_stop,t.option_sl)
                       AND o.quantity=t.remaining)))""",
            (security, trade, trade),
        )
        if self.talos:
            with db.db:
                for row in db.all(
                    "SELECT id,option_t1,option_t2,highest_milestone FROM trades WHERE parity=1 AND option_t2 IS NOT NULL AND security=? AND state='OPEN' AND close_all=0",
                    (security,),
                ):
                    level = (
                        2
                        if quote.bid >= Decimal(row["option_t2"])
                        else int(quote.bid >= Decimal(row["option_t1"]))
                    )
                    if level and level > row["highest_milestone"]:
                        self.talos.target(row["id"], level)
        for row in candidates:
            runner = row["runner_stop"] is not None
            target = row["option_t2"] if runner else row["option_t1"]
            if row["mode"] == Mode.SHADOW and quote.bid <= Decimal(row["option_sl"]):
                trigger = "option SL"
            elif quote.bid >= Decimal(target):
                trigger = "option T2" if runner else "option T1"
            else:
                continue
            with db.db:
                if trigger == "option T1" and row["t1_quantity"] is not None:
                    if row["t1_attempts"] >= MAX_T1_ATTEMPTS:
                        continue
                    db.write(
                        """UPDATE trades SET exit_target=?,state='EXIT',
                           t1_attempts=t1_attempts+1 WHERE id=?""",
                        (row["t1_quantity"], row["id"]),
                    )
                else:
                    self.request_close(row["id"], trigger)
            self.exit_receipts[row["id"]] = received
            self.reconcile_wakeup.set()
            self.wakeup.set()

    def intraday_tick(self, now: datetime) -> None:
        cutoff = self.settings.shadow.square_off
        if cutoff is None:
            return
        local = now.astimezone(IST)
        db = self.ledger
        for row in db.all(
            f"""SELECT id FROM trades WHERE option_sl IS NOT NULL AND mode='SHADOW'
                AND state IN {ACTIVE} AND close_all=0 AND day<=?""",
            (
                local.date().isoformat()
                if local.time() >= cutoff
                else (local.date() - timedelta(days=1)).isoformat(),
            ),
        ):
            with db.db:
                self.request_close(row["id"], "intraday square-off")
            self.exit_receipts[row["id"]] = perf_counter_ns()
            self.wakeup.set()

        live = self.settings.live
        if self.native and live and live.square_off and local.time() >= live.square_off:
            for row in db.all(
                f"SELECT id FROM trades WHERE mode='LIVE' AND option_sl IS NOT NULL AND state IN {ACTIVE} "
                "AND (close_all=0 OR exit_trigger='option T2') AND day=?",
                (local.date().isoformat(),),
            ):
                with db.db:
                    self.request_close(row["id"], "intraday square-off")
                self.exit_receipts[row["id"]] = perf_counter_ns()
                self.reconcile_wakeup.set()

    def emergency(self) -> None:
        db = self.ledger
        self.paused = True
        now = perf_counter_ns()
        with db.db:
            db.write(
                "INSERT INTO status VALUES ('paused','true') ON CONFLICT(key) DO UPDATE SET value='true'"
            )
            for row in db.all(f"SELECT id FROM trades WHERE state IN {ACTIVE}"):
                key = row["id"]
                self.request_close(key)
                if db.trade(key)["state"] != "CLOSED":
                    self.exit_receipts[key] = now
        self.wakeup.set()
        self.reconcile_wakeup.set()

        try:
            with db.db:
                db.write(
                    "UPDATE simulations SET state='EXIT',reason='emergency' WHERE state='OPEN'"
                )
                db.write(
                    "UPDATE simulations SET state='BLOCKED',reason='emergency' WHERE state IN ('WAIT','ARMED')"
                )
            self.research.refresh()
        except Exception as exc:
            lifecycle("research_emergency_error", error=type(exc).__name__)

    def live_configured(self, now: datetime | None = None) -> bool:
        policy = self.settings.live
        return bool(
            self.broker
            and self.secret
            and not self.capture_only
            and policy
            and policy.confirmed
            and (
                not policy.independent_exit
                or (
                    self.native is not None
                    and self.native_authorized
                    and self.native_order_access
                    and self.native_expiry_available
                    and self.native.approved_account
                    == self.settings.native_live_account
                    and self.native.intraday_only == policy.exclusive_intraday
                )
            )
            and self.telegram_ready
            and bool(self.settings.sources)
            and all(
                self.settings.trusted_senders.get(source)
                for source in self.settings.sources
            )
            and policy.in_session(now or datetime.now(UTC))
        )

    def native_session_input_block(self, now: datetime) -> str:
        if self.master_path is None:
            return ""
        try:
            if file_stamp(self.master_path) != self.master_stamp:
                return MASTER_RELOAD_BLOCK
        except OSError:
            return MASTER_RELOAD_BLOCK
        if self.settings.native_unattended:
            local = now.astimezone(IST)
            policy = self.settings.live
            opening = trading_open(local.date(), now=local)
            if (
                opening is None
                or policy is None
                or policy.expiry is None
                or not expiry_eligible(policy.expiry, local.date(), now=local)
            ):
                return CALENDAR_BLOCK
        return ""

    def live_entry_block(self, now: datetime | None = None) -> str:
        now = now or datetime.now(UTC)
        policy = self.settings.live
        if not policy or not policy.in_session(now):
            return "outside the configured LIVE entry session"
        if blocked := self.native_session_input_block(now):
            return blocked
        if self.native and not self.native_order_access:
            return "Dhan order access or source IP is not verified"
        if not self.telegram_ready:
            return "Telegram subscription is not ready"
        if not self.settings.sources or any(
            not self.settings.trusted_senders.get(source)
            for source in self.settings.sources
        ):
            return "LIVE Telegram source is missing a verified sender allowlist"
        if self.talos and not self.settings.talos_broker_verified:
            return "TALOS regular-stop payload approval is required"
        if self.talos and self.ledger.one(
            f"SELECT 1 FROM trades WHERE normal_order=1 AND parity=0 AND state IN {ACTIVE} LIMIT 1"
        ):
            return "legacy native exposure requires operator reconciliation"
        if not self.live_configured(now):
            return "LIVE authorization, account scope, or instrument prerequisites unavailable"
        if not self.account_fresh():
            status = self.ledger.setting("reconciliation")
            return (
                status
                if status and status != "verified"
                else "account reconciliation required"
            )
        if recovery_block := self.buy_recovery_block():
            return recovery_block
        if self.native and self.ledger.one(
            f"""SELECT 1 FROM trades WHERE mode='LIVE' AND state IN {ACTIVE}
                AND (day<? OR (close_all=1 AND state IN ('ENTRY','EXIT'))) LIMIT 1""",
            (now.astimezone(IST).date().isoformat(),),
        ):
            return "prior-session exposure or a pending LIVE exit must be reconciled"
        if self.talos and self.ledger.one(
            """SELECT 1 FROM orders o JOIN trades t ON t.id=o.trade
               WHERE t.mode='LIVE' AND o.side='BUY'
                 AND o.status IN ('SENDING','OPEN','UNCERTAIN') LIMIT 1"""
        ):
            return "existing LIVE buy has unsettled capital"
        if self.normal_native:
            if self.ledger.one(
                f"""SELECT 1 FROM ownership t WHERE t.normal_order=1 AND t.state IN {ACTIVE}
                    AND (t.remaining>0 OR EXISTS (SELECT 1 FROM orders e
                                                 WHERE e.trade=t.id AND e.status IN ('SENDING','OPEN','UNCERTAIN')))
                    AND NOT EXISTS (
                    SELECT 1 FROM orders o WHERE o.trade=t.id AND o.trigger_price IS NOT NULL
                      AND o.status='OPEN' AND o.broker_status IN ('PENDING','OPEN','PART_TRADED')
                      AND o.cancel_sent=0 AND o.pending_quantity IS NULL
                      AND o.quantity-coalesce((SELECT sum(quantity) FROM fills WHERE order_id=o.id),0)=t.remaining) LIMIT 1"""
            ):
                return "existing LIVE order or protection must be reconciled"
            if not self.market_connected:
                return "market stream unavailable"
            if not self.session_preflight_ready:
                return "waiting for verified new-session preflight"
            if self.startup_live_pending and (
                self.settings.native_unattended
                or self.settings.native_auto_resume_day == now.astimezone(IST).date()
            ):
                authorized_lots = policy.lots
                effective_lots = lot_override(
                    self.ledger.setting("span_fixed")
                    or self.ledger.setting("lots_override_LIVE"),
                    authorized_lots,
                )
                if self.ledger.setting("span_style") == "capital":
                    effective_lots = 1
                if (
                    not self.settings.native_unattended
                    and effective_lots != authorized_lots
                ):
                    return "automatic LIVE startup lot override differs from authorized fixed lots"
                if not any(
                    (contract := self.instruments.by_id.get(key)) is not None
                    and contract.expiry == policy.expiry
                    and (quote := self.quotes.get(key)) is not None
                    and quote.ltp is not None
                    and effective_lots * contract.lot
                    <= min(quote.bid_qty, quote.ask_qty, MAX_ORDER_UNITS)
                    for key in self.quotes.values
                ):
                    return "awaiting a fresh executable LIVE option book"
            return ""
        age = self.quotes.age_ms()
        return (
            ""
            if age is not None and age <= self.settings.quote_age * 1000
            else "awaiting fresh market quotes"
        )

    def live_ready(self, now: datetime | None = None) -> bool:
        return not self.live_entry_block(now)

    def trusted(self, msg: Message) -> bool:
        return (
            msg.sender is not None
            and msg.sender in self.settings.trusted_senders.get(msg.source, frozenset())
        )

    def authenticated_recovered_close(self, msg: Message, event: Event) -> bool:
        return (
            msg.recovered
            and (
                event.kind in {Kind.EXIT, Kind.STOP}
                or event.status in {"T1_HIT", "T2_HIT"}
            )
            and event.signal is not None
            and self.trusted(msg)
        )

    def buy_recovery_block(self) -> str:
        if self.native and (
            self._buy_recovery
            or self.native.dhan.last_failure_ns != self._checked_failure_ns
        ):
            return "broker recovery requires two consecutive fresh reconciliations"
        return ""

    def record_buy_recovery(self, started_ns: int, status: str) -> None:
        """Only BUYs need a second check. Never delay protection or exits."""
        if not self.native:
            return
        failure = self.native.dhan.last_failure_ns
        if failure != self._checked_failure_ns:
            self._checked_failure_ns = failure
            self._first_healthy_ns = 0
        elif not self._buy_recovery and status != "broker account unavailable":
            return
        if not self._buy_recovery:
            self.ledger.status("buy_recovery", "pending")
            self._buy_recovery = True
        if status != "verified" or failure >= started_ns or not self.account_fresh():
            self._first_healthy_ns = 0
        elif not self._fresh_reconciliation(self._first_healthy_ns):
            self._first_healthy_ns = self.ready_ns
        else:
            self.ledger.status("buy_recovery", "")
            self._buy_recovery = False
            self._first_healthy_ns = 0

    def _fresh_reconciliation(self, stamp: int) -> bool:
        return bool(
            stamp and elapsed_ms(stamp) <= self.settings.reconcile_interval * 2500
        )

    def account_fresh(self) -> bool:
        return self._fresh_reconciliation(self.ready_ns)

    def control(self) -> None:
        db = self.ledger
        today = self.current_time().astimezone(IST).date()
        scheduled_day = (
            today.isoformat()
            if self.normal_native
            and (
                self.settings.native_auto_resume_day == today
                or (
                    self.settings.native_unattended
                    and self.settings.live
                    and self.settings.live.session_day == today
                )
            )
            else ""
        )
        for row in db.all(
            "SELECT * FROM commands WHERE result IS NULL ORDER BY rowid LIMIT 32"
        ):
            key, action, created = row["id"], row["action"], row["created"]
            verified = bool(self.secret) and hmac.compare_digest(
                row["proof"], command_proof(key, action, created, self.secret)
            )
            activates_live = (
                action == "resume"
                and self.startup_live_pending
                and self.mode == Mode.SHADOW
            )
            result = "applied"
            if not 0 <= time() - created <= 15:
                result = "expired"
            elif not verified and (
                action in {"live", "shadow", "emergency"} or activates_live
            ):
                result = "invalid control authorization"
            elif action.startswith("provider:"):
                result = (
                    configure(db, action)
                    if verified
                    else "invalid control authorization"
                )
            elif action.startswith("sl:"):
                if verified and self.talos:
                    trade_key, _, value = action[3:].rpartition(":")
                    result = self.talos.manual_tighten(trade_key, value)
                else:
                    result = "invalid control authorization"
            elif action.startswith("lots:"):
                with db.db:
                    result = self.apply_lot_request(action)
                    db.write("UPDATE commands SET result=? WHERE id=?", (result, key))
                continue
            elif (
                action == "live"
                or (
                    action == "resume"
                    and (self.mode == Mode.LIVE or self.startup_live_pending)
                )
            ) and not self.live_ready():
                result = "LIVE readiness blocked"
            elif action in {"shadow", "live"}:
                self.mode = Mode(action.upper())
                db.status("span_mode", self.mode)
                db.status("mode", self.mode)
                self.startup_live_pending = False
                if (
                    self.native
                    and self.settings.live
                    and self.settings.live.session_day
                ):
                    day = self.settings.live.session_day
                    db.status(
                        "native_startup_shadow_day",
                        day.isoformat() if self.mode == Mode.SHADOW else "",
                    )
                    db.status("startup_live_pending", "no")
            elif action in {"pause", "resume"}:
                self.paused = action == "pause"
                with db.db:
                    db.write(
                        "UPDATE status SET value=? WHERE key='paused'",
                        (str(self.paused).lower(),),
                    )
                    if self.paused and scheduled_day:
                        db.write(
                            "INSERT OR REPLACE INTO status VALUES ('native_auto_resume_handled_day',?)",
                            (scheduled_day,),
                        )
            elif action == "emergency":
                if scheduled_day:
                    db.status("native_auto_resume_handled_day", scheduled_day)
                self.emergency()
                if self.native and db.one(
                    "SELECT 1 FROM trades WHERE mode='LIVE' AND option_sl IS NOT NULL AND close_all=1 AND state IN ('ENTRY','EXIT') LIMIT 1"
                ):
                    result = "entries paused; native exit requested, awaiting protected resolution"
            else:
                result = "unknown command"
            with db.db:
                db.write("UPDATE commands SET result=? WHERE id=?", (result, key))
        if self.research.pending:
            before = self.research.wanted
            try:
                self.research.expire(self.current_time(), self.paused)
                if before != self.research.wanted:
                    self.subscriptions_changed.set()
            except Exception as exc:
                lifecycle(
                    "research_expiry_error", logging.WARNING, error=type(exc).__name__
                )
        scheduled_resume = bool(
            scheduled_day
            and db.setting("native_auto_resume_handled_day") != scheduled_day
        )
        if (
            self.startup_live_pending
            and (
                not self.paused
                or (scheduled_resume and not self.settings.native_unattended)
            )
            and self.live_ready()
        ):
            with db.db:
                db.write("UPDATE status SET value='LIVE' WHERE key='mode'")
                db.write(
                    "UPDATE status SET value='no' WHERE key='startup_live_pending'"
                )
                db.write("UPDATE status SET value='false' WHERE key='paused'")
                if scheduled_day:
                    db.write(
                        "INSERT OR REPLACE INTO status VALUES ('native_auto_resume_handled_day',?)",
                        (scheduled_day,),
                    )
            self.mode = Mode.LIVE
            self.startup_live_pending = False
            self.paused = False
            if scheduled_resume:
                lifecycle("scheduled_live_activated", session=scheduled_day)
        self.wakeup.set()

    def apply_lot_request(self, action: str) -> str:
        _, _, request = action.partition(":")
        mode, _, value = request.partition(":")
        lots = lot_override(value, 0)
        policy = self.settings.live if self.mode == Mode.LIVE else self.settings.shadow
        max_lot = max(
            (
                contract.lot
                for contract in self.instruments.by_id.values()
                if policy
                and (policy.expiry is None or contract.expiry == policy.expiry)
            ),
            default=0,
        )
        if self.ledger.setting("span_style"):
            return "use provider sizing"
        if mode != self.mode:
            return "entry mode changed before lot request"
        if mode == Mode.LIVE and self.talos and self.settings.dynamic_sizing_enabled:
            return "fixed lot overrides are disabled in dynamic sizing"
        if not lots or not max_lot or lots * max_lot > MAX_ORDER_UNITS:
            return "requested lot count exceeds the supported order quantity or contract is unavailable"
        self.ledger.write(
            "INSERT INTO status VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (f"lots_override_{self.mode}", str(lots)),
        )
        return "applied"

    def prepare_exits(self) -> None:
        db = self.ledger
        created: list[tuple[str, str]] = []
        with db.db:
            for candidate in db.all(
                f"""SELECT id FROM trades t WHERE state='EXIT' AND exit_block=0
                     AND parity=0 AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.trade=t.id AND o.status IN {PENDING})
                     ORDER BY close_all DESC, opened_at"""
            ):
                row = db.trade(candidate["id"])
                if (
                    row["mode"] == Mode.LIVE
                    and row["option_sl"] is not None
                    and not row["normal_order"]
                    and not self.native_exit_confirmed(row)
                ):
                    continue
                quantity = (
                    row["remaining"]
                    if row["close_all"]
                    else row["exit_target"] - row["sold"]
                )
                if 0 < quantity <= row["remaining"]:
                    t1_tranche = bool(
                        row["option_t2"]
                        and not row["close_all"]
                        and not row["runner_stop"]
                    )
                    created.append(
                        (
                            db.intent(
                                row["id"], Side.SELL, quantity, t1_tranche=t1_tranche
                            ),
                            row["id"],
                        )
                    )
        for key, trade in created:
            self.intents[key] = perf_counter_ns()
            if trade in self.exit_receipts:
                self.receipts[key] = self.exit_receipts[trade]

    def gate(self, order: sqlite3.Row) -> tuple[Ticket | None, str]:
        db = self.ledger
        trade = db.trade(order["trade"])
        side = Side(order["side"])
        trigger = Decimal(order["trigger_price"]) if order["trigger_price"] else None
        now = datetime.now(UTC)
        if side == Side.BUY:
            age = (now - datetime.fromisoformat(trade["opened_at"])).total_seconds()
            if trade["close_all"]:
                return None, "entry retired: closure already requested"
            if self.paused or self.ledger.setting("span_enabled", "on") != "on":
                return None, "entry retired: new entries paused"
            if trade["mode"] != self.mode:
                return None, "entry retired: execution mode changed"
            if age > self.settings.max_age:
                prior = f"; last blocker: {order['note']}" if order["note"] else ""
                return None, f"entry retired: Telegram freshness window elapsed{prior}"
            if trade["option_sl"] is not None:
                policy = (
                    self.settings.live
                    if trade["mode"] == Mode.LIVE
                    else self.settings.shadow
                )
                cutoff = policy.entry_cutoff if policy else None
                if cutoff is None or now.astimezone(IST).time() >= cutoff:
                    return (
                        None,
                        "entry retired: intraday entry cutoff or missing cutoff",
                    )
                if blocked := self.managed_entry_block():
                    return None, blocked
            if self.mode == Mode.LIVE and (blocker := self.live_entry_block(now)):
                return None, blocker
        elif order["quantity"] > trade["remaining"] or (
            not trade["normal_order"] and order["quantity"] % trade["lot"]
        ):
            return None, "sell quantity is not verified"
        if trade["mode"] == Mode.LIVE:
            policy = self.settings.live
            if not self.broker or not policy:
                return None, "LIVE session or broker unavailable"
            if (
                side == Side.SELL
                and trade["day"] != now.astimezone(IST).date().isoformat()
            ):
                return None, "prior-session LIVE exposure requires ownership review"
            if trade["option_sl"] is not None and (
                not self.native
                or (
                    side == Side.BUY
                    and self.normal_native
                    and not trade["normal_order"]
                )
                or (
                    side == Side.SELL
                    and not trade["normal_order"]
                    and not self.native_exit_confirmed(trade)
                )
            ):
                return None, "linked order state must be verified before LIVE exit"
            if (
                trade["normal_order"]
                and side == Side.SELL
                and not (
                    policy.session_start is not None
                    and policy.session_start
                    <= now.astimezone(IST).time()
                    < clock_time(15, 30)
                )
            ):
                return None, "native exit outside market order window"
            if trade["normal_order"] and not (
                self.native_authorized
                and self.native_order_access
                and trade["product"] == "INTRADAY"
            ):
                return None, "verified native order access required"
            if (
                trade["normal_order"]
                and trigger is not None
                and trade["close_all"]
                and not trade["exit_block"]
            ):
                return None, "closure superseded unsent protection"
            if not self.account_fresh():
                return None, "account reconciliation required"
            if db.one(
                """SELECT 1 FROM orders o JOIN trades t ON t.id=o.trade
                   WHERE t.mode='LIVE' AND o.status IN ('SENDING','UNCERTAIN') LIMIT 1"""
            ):
                return None, "LIVE submission requires reconciliation"
        quote = (
            self.quotes.for_shadow(trade["security"])
            if trade["mode"] == Mode.SHADOW
            else self.quotes.get(trade["security"])
        )
        if order["t1_tranche"] and (
            quote is None
            or quote.bid < Decimal(trade["option_t1"])
            or quote.bid_qty <= 0
        ):
            return None, "T1 book lost before tranche dispatch"
        t2 = (
            trade["normal_order"]
            and side == Side.SELL
            and trigger is None
            and trade["exit_trigger"] == "option T2"
        )
        urgent = (
            trade["normal_order"]
            and side == Side.SELL
            and trigger is None
            and trade["close_all"]
            and not t2
        )
        if t2 and (quote is None or quote.bid < Decimal(trade["option_t2"])):
            return None, T2_BOOK_LOST
        if quote is None:
            if (
                urgent
                and (now - datetime.fromisoformat(order["created_at"])).total_seconds()
                >= URGENT_EXIT_WORKING_SECONDS
            ):
                return None, URGENT_EXIT_NO_BOOK
            return None, "awaiting fresh executable quote"
        managed_buy = (
            side == Side.BUY
            and trade["option_sl"] is not None
            and (
                trade["mode"] == Mode.LIVE
                or self.settings.shadow_provider_max_age is not None
            )
        )
        if managed_buy and not Decimal(
            trade["option_sl"]
        ) < quote.bid <= quote.ask < Decimal(trade["option_t1"]):
            return None, OUTSIDE_ENTRY_BRACKET
        depth = quote.ask_qty if side == Side.BUY else quote.bid_qty
        managed_sell = (
            side == Side.SELL
            and trade["mode"] == Mode.LIVE
            and trade["option_sl"] is not None
        )
        if trade["normal_order"]:
            if depth <= 0:
                return None, "awaiting nonzero executable book depth"
        elif (trade["mode"] == Mode.SHADOW or managed_buy or managed_sell) and depth < (
            order["quantity"] if managed_buy or managed_sell else trade["lot"]
        ):
            return None, "awaiting sufficient simulated book depth"
        contract = self.instruments.by_id.get(trade["security"])
        if (
            contract is None
            or contract.expiry.isoformat() != trade["expiry"]
            or contract.expiry < now.astimezone(IST).date()
            or contract.lot != trade["lot"]
        ):
            return None, "instrument metadata mismatch or expired"
        try:
            if contract.tick != Decimal(trade["tick"]):
                return None, "instrument metadata mismatch or expired"
            if trade["normal_order"] and side == Side.BUY:
                stop = Decimal(trade["option_sl"])
                if stop <= contract.tick or stop % contract.tick:
                    return None, "invalid native stop price"
            if trigger is not None:
                if quote.bid <= trigger and not trade["exit_block"]:
                    return None, "stop breached before protection was sent"
                if (
                    trigger <= contract.tick
                    or trigger % contract.tick
                    or quote.bid <= trigger
                ):
                    return (
                        None,
                        "broker stop placement requires a fresh book above its valid trigger",
                    )
                return Ticket(
                    order["id"],
                    trade["security"],
                    side,
                    order["quantity"],
                    trigger - contract.tick,
                    trade["product"],
                    trigger,
                ), ""
            price = limit_price(
                contract,
                side,
                quote,
                trade["buffer_ticks"],
                entry_buffer_inr=self.settings.shadow.entry_buffer_inr
                if trade["mode"] == Mode.SHADOW or managed_buy
                else None,
            )
        except (DecimalException, ValueError):
            return None, "executable limit invalid: unsupported price arithmetic"
        if order["t1_tranche"]:
            price = max(price, Decimal(trade["option_t1"]))
        if t2:
            price = max(price, Decimal(trade["option_t2"]))
        if urgent:
            bid_ticks = (quote.bid / contract.tick).to_integral_value(
                rounding=ROUND_FLOOR
            )
            floor = (
                Decimal(trade["exit_floor"]) if trade["exit_floor"] else contract.tick
            )
            price = max(floor, (bid_ticks - 1) * contract.tick)
            if price > quote.bid:
                return None, URGENT_EXIT_FLOOR
        if managed_buy and price >= Decimal(trade["option_t1"]):
            return None, ENTRY_LIMIT_AT_TARGET
        if (
            price <= 0
            or (side == Side.BUY and price < quote.ask)
            or (side == Side.SELL and price > quote.bid)
        ):
            return None, "executable limit invalid"
        units = order["quantity"]
        if side == Side.BUY and trade["mode"] == "SHADOW" and trade["sizing"]:
            if db.setting("span_style") != "capital":
                return None, "entry retired: sizing changed"
            units = size(
                db,
                "span",
                self.settings,
                price,
                Decimal(trade["option_sl"]),
                trade["lot"],
                1,
                trade["id"],
            )
            if units <= 0 or units > MAX_ORDER_UNITS or units > depth:
                return None, "insufficient simulated capital or depth"
        return Ticket(
            order["id"],
            trade["security"],
            side,
            units,
            price,
            trade["product"],
            ioc=bool(trade["normal_order"] and side == Side.SELL and not urgent),
            day_exit=bool(urgent),
        ), ""

    def mark_dispatch(self, order: sqlite3.Row, ticket: Ticket) -> bool:
        db = self.ledger
        current = db.one("SELECT status FROM orders WHERE id=?", (ticket.correlation,))
        if (
            not current
            or current["status"] != "PREPARED"
            or self.gate(order)[0] != ticket
        ):
            return False
        if ticket.side == Side.BUY:
            self.prepare_exits()
        if ticket.side == Side.BUY and any(
            item["side"] == Side.SELL
            and item["status"] == "PREPARED"
            and self.gate(item)[0]
            for item in db.active()
        ):
            return False
        day_exit = ticket.day_exit
        with db.db:
            if ticket.quantity != order["quantity"]:
                db.write(
                    "UPDATE trades SET requested=? WHERE id=?",
                    (ticket.quantity, order["trade"]),
                )
                db.write(
                    "UPDATE orders SET quantity=? WHERE id=?",
                    (ticket.quantity, ticket.correlation),
                )
            db.write(
                "UPDATE orders SET status='SENDING',price=?,note='',sent_at=?,day_exit=? WHERE id=?",
                (
                    str(ticket.price),
                    datetime.now(UTC).isoformat(),
                    day_exit,
                    ticket.correlation,
                ),
            )
            if day_exit:
                tick = self.instruments.by_id[ticket.security_id].tick
                floor = max(
                    tick, ticket.price - (URGENT_EXIT_MAX_SLIPPAGE_TICKS - 1) * tick
                )
                db.write(
                    "UPDATE trades SET exit_floor=COALESCE(exit_floor,?) WHERE id=?",
                    (str(floor), order["trade"]),
                )
        sent = perf_counter_ns()
        key = ticket.correlation
        self.sent[key] = sent
        lifecycle(
            "order_dispatch",
            correlation=key,
            trade=order["trade"],
            mode=order["mode"],
            side=ticket.side,
            quantity=ticket.quantity,
            limit=ticket.price,
            trigger=ticket.trigger,
            security=ticket.security_id,
            validity="IOC" if ticket.ioc else "DAY",
            quote_age_ms=elapsed_ms(book.received_ns, sent)
            if (book := self.quotes.get(ticket.security_id))
            else None,
            bid_depth=book.bid_qty if book else None,
            ask_depth=book.ask_qty if book else None,
            observed_ns=sent,
            admission_to_dispatch_ms=(
                elapsed_ms(self.intents[key], sent)
                if ticket.side == Side.BUY and key in self.intents
                else None
            ),
        )
        return True

    def record_dispatch(self, order: sqlite3.Row, ticket: Ticket) -> None:
        db = self.ledger
        key = ticket.correlation
        sent = self.sent.get(key)
        if sent is None:
            return
        with db.db:
            if key in self.intents:
                db.latency(
                    "intent_to_dispatch",
                    order["mode"],
                    elapsed_ms(self.intents[key], sent),
                )
            if key in self.receipts and ticket.side == Side.BUY:
                db.latency(
                    "local_receipt_to_dispatch",
                    order["mode"],
                    elapsed_ms(self.receipts[key], sent),
                )
            if ticket.side == Side.SELL and order["trade"] in self.exit_receipts:
                db.latency(
                    "exit_trigger_to_dispatch",
                    order["mode"],
                    elapsed_ms(self.exit_receipts[order["trade"]], sent),
                )

    async def submit(self, order: sqlite3.Row, ticket: Ticket) -> None:
        db = self.ledger
        key = ticket.correlation
        if order["mode"] == Mode.SHADOW:
            quote = self.quotes.for_shadow(ticket.security_id)
            if quote and self.mark_dispatch(order, ticket):
                self.ack(order)
                self.record_dispatch(order, ticket)
                snapshot = Shadow.fill(ticket, quote, db.trade(order["trade"])["lot"])
                self.apply_snapshot(order, snapshot)
                if snapshot.fills:
                    self.quotes.simulate_consumption(
                        ticket.security_id, ticket.side, snapshot.fills[0].quantity
                    )
                    if ticket.side == Side.BUY:
                        self.check_option_exit(ticket.security_id, perf_counter_ns())
            return
        if not self.broker:
            return
        try:
            trade = db.trade(order["trade"])
            if (
                self.native
                and self.protection
                and ticket.side == Side.BUY
                and not self.normal_native
                and trade["option_sl"] is not None
            ):
                quote = self.quotes.get(ticket.security_id)
                buffer = self.settings.shadow.entry_buffer_inr
                if quote is None or buffer is None:
                    return
                try:
                    body = payload(
                        ticket,
                        self.instruments.by_id[ticket.security_id],
                        quote,
                        Decimal(trade["option_sl"]),
                        Decimal(trade["option_t1"]),
                        buffer,
                        self.settings.quote_age,
                        lots=trade["requested"] // trade["lot"],
                    )
                except ValueError as exc:
                    db.status("native_protection", str(exc))
                    return

                def before_native() -> bool:
                    if not self.mark_dispatch(order, ticket):
                        return False
                    if not self.protection or not self.protection.begin(key):
                        raise BrokerError(
                            "Native entry already has a recorded submission attempt"
                        )
                    return True

                remote = await self.native.submit(body, before_native)
            else:
                remote = await self.broker.submit(
                    ticket, lambda: self.mark_dispatch(order, ticket)
                )
        except BrokerError as exc:
            lifecycle(
                "submission_uncertain",
                logging.WARNING,
                correlation=key,
                error=type(exc).__name__,
            )
            with db.db:
                db.write(
                    "UPDATE orders SET status='UNCERTAIN',note=? WHERE id=? AND status='SENDING'",
                    (str(exc), key),
                )
            self.ready_ns = 0
        else:
            if remote:
                self.ack(order)
                # Reconcile again before any further LIVE mutation against the account.
                self.ready_ns = 0
                with db.db:
                    db.write(
                        "UPDATE orders SET status='OPEN',broker_id=? WHERE id=?",
                        (remote, key),
                    )
        finally:
            self.record_dispatch(order, ticket)
            self.reconcile_wakeup.set()

    def ack(self, order: sqlite3.Row) -> None:
        key = order["id"]
        if key in self.sent:
            now = perf_counter_ns()
            self.acks[key] = now
            with self.ledger.db:
                self.ledger.latency(
                    "dispatch_to_ack", order["mode"], elapsed_ms(self.sent[key], now)
                )

    def apply_snapshot(self, order: sqlite3.Row, snapshot: Snapshot) -> None:
        db = self.ledger
        key, trade, mode = order["id"], order["trade"], order["mode"]
        incoming = {fill.id: (fill.quantity, fill.price) for fill in snapshot.fills}
        known = db.all("SELECT * FROM fills WHERE order_id=?", (key,))
        if any(
            incoming.get(item["fill_id"]) != (item["quantity"], Decimal(item["price"]))
            for item in known
        ):
            raise BrokerError("Dhan fills missing or changed during reconciliation")
        now = snapshot.observed_ns or perf_counter_ns()
        status = snapshot.status if snapshot.status in TERMINAL else "OPEN"
        with db.db:
            for fill in snapshot.fills:
                db.write(
                    "INSERT INTO fills VALUES (?,?,?,?,?) ON CONFLICT(order_id,fill_id) DO NOTHING",
                    (
                        key,
                        fill.id,
                        fill.quantity,
                        str(fill.price),
                        datetime.now(UTC).isoformat(),
                    ),
                )
            db.write(
                """UPDATE orders SET status=?,broker_status=?,broker_id=?,
                   note=CASE WHEN cancel_sent>0 AND ?='OPEN'
                       THEN 'order cancel awaiting terminal broker status'
                       WHEN ?<>'' THEN ?
                       WHEN ? IN ('CANCELLED','EXPIRED') AND ?=0 THEN 'broker ended order without a fill'
                       ELSE '' END WHERE id=?""",
                (
                    status,
                    snapshot.status,
                    snapshot.order_id,
                    status,
                    snapshot.note,
                    snapshot.note,
                    status,
                    len(snapshot.fills),
                    key,
                ),
            )
            total = sum(fill.quantity for fill in snapshot.fills)
            if status in TERMINAL and total and order["side"] == Side.BUY:
                row = db.trade(trade)
                if row["option_t2"] is not None and row["t1_quantity"] is None:
                    whole_lots = total // row["lot"]
                    t1_quantity = (
                        (whole_lots // 2) * row["lot"] if whole_lots >= 2 else total
                    )
                    db.write(
                        "UPDATE trades SET t1_quantity=? WHERE id=?",
                        (t1_quantity, trade),
                    )
            if order["t1_tranche"] and status in TERMINAL:
                row = db.trade(trade)
                if not row["close_all"]:
                    runner_stop = None
                    if row["sold"] == row["t1_quantity"] and row["remaining"]:
                        entries = db.all(
                            """SELECT f.price,f.quantity FROM fills f JOIN orders o ON o.id=f.order_id
                               WHERE o.trade=? AND o.side='BUY'""",
                            (trade,),
                        )
                        weighted = sum(
                            Decimal(f["price"]) * f["quantity"] for f in entries
                        )
                        tick = Decimal(row["tick"])
                        stop = (weighted / row["bought"] / tick).to_integral_value(
                            rounding=ROUND_CEILING
                        ) * tick
                        runner_stop = str(stop)
                    db.write(
                        """UPDATE trades SET exit_target=0,runner_stop=?,exit_block=?,t1_attempts=?,
                           note=? WHERE id=?""",
                        (
                            runner_stop,
                            int(status == "REJECTED"),
                            0 if total else row["t1_attempts"],
                            "" if total else "T1 unfilled; restoring protection",
                            trade,
                        ),
                    )
                    if runner_stop:
                        lifecycle(
                            "t1_confirmed",
                            trade=trade,
                            booked=row["sold"],
                            remaining=row["remaining"],
                            runner_stop=runner_stop,
                        )
                    if row["remaining"]:
                        self.exit_receipts.pop(trade, None)
                    else:
                        db.write(
                            "UPDATE trades SET exit_trigger='option T1' WHERE id=?",
                            (trade,),
                        )
            if order["trigger_price"] is not None and total:
                db.write(
                    """UPDATE trades SET exit_trigger=CASE
                       WHEN (SELECT remaining FROM ownership WHERE id=trades.id)=0 THEN 'option SL'
                       ELSE COALESCE(exit_trigger,'option SL') END WHERE id=?""",
                    (trade,),
                )
            if (
                order["side"] == Side.SELL
                and order["trigger_price"] is None
                and not order["t1_tranche"]
                and status in TERMINAL
                and total < order["quantity"]
                and not (
                    self.settings.shadow.independent_exit
                    and mode == "SHADOW"
                    and status == "CANCELLED"
                    and total
                )
            ):
                owned = db.trade(trade)
                retry_at = (
                    (
                        datetime.now(UTC)
                        + timedelta(seconds=max(3, self.settings.quote_age))
                    ).isoformat()
                    if owned["normal_order"]
                    and owned["close_all"]
                    and status in {"CANCELLED", "EXPIRED"}
                    and owned["exit_retries"] < MAX_EXIT_RETRIES
                    else None
                )
                db.write(
                    "UPDATE trades SET exit_block=1,exit_retry_at=?,note=? WHERE id=?",
                    (
                        retry_at,
                        "exit incomplete; restoring protection before retry"
                        if retry_at
                        else "exit incomplete; operator action required",
                        trade,
                    ),
                )
            db.finalize(trade)
            if (
                order["trigger_price"] is not None
                and status in TERMINAL
                and (row := db.trade(trade))["remaining"] > 0
                and not row["close_all"]
                and (
                    total
                    or not (
                        status == "CANCELLED"
                        and order["cancel_sent"]
                        and row["exit_target"] > row["sold"]
                    )
                )
            ):
                self.request_close(trade, "broker stop ended with residual exposure")
            for phase, reached in (
                ("first_fill", bool(snapshot.fills and not known)),
                ("full_fill", status == "TRADED"),
            ):
                if reached and key in self.acks:
                    db.latency(
                        f"ack_to_{phase}_observed",
                        mode,
                        elapsed_ms(self.acks[key], now),
                    )
                if reached and key in self.receipts:
                    db.latency(
                        f"message_to_{phase}_observed",
                        mode,
                        elapsed_ms(self.receipts[key], now),
                    )
            owned = db.trade(trade)
            if owned["state"] == "CLOSED" and trade in self.exit_receipts:
                db.latency(
                    "exit_to_flat_observed",
                    mode,
                    elapsed_ms(self.exit_receipts.pop(trade), now),
                )
        previous_fill_ids = {row["fill_id"] for row in known}
        if snapshot.status != order["broker_status"] or len(incoming) > len(known):
            lifecycle(
                "broker_snapshot",
                correlation=key,
                order=snapshot.order_id,
                trade=trade,
                status=snapshot.status,
                side=order["side"],
                quantity=order["quantity"],
                trigger=order["trigger_price"],
                t1_tranche=bool(order["t1_tranche"]),
                residual=owned["remaining"],
                observed_ns=now,
                fills=[
                    {"id": fill.id, "units": fill.quantity, "price": fill.price}
                    for fill in snapshot.fills
                    if fill.id not in previous_fill_ids
                ],
                filled=sum(fill.quantity for fill in snapshot.fills),
            )
        if status in TERMINAL:
            self.forget(key)
            self.subscriptions_changed.set()

    def forget(self, key: str) -> None:
        for timings in (self.acks, self.receipts, self.intents, self.sent):
            timings.pop(key, None)

    def prepare_normal_stops(self) -> None:
        if not self.normal_native or not self.account_fresh():
            return
        db = self.ledger
        with db.db:
            rows = db.all(
                f"""SELECT t.* FROM ownership t WHERE t.normal_order=1
                    AND t.remaining>0 AND t.day=?
                    AND ((t.close_all=0 AND t.exit_target<=t.sold) OR t.exit_block=1)
                    AND NOT EXISTS (
                        SELECT 1 FROM orders o WHERE o.trade=t.id AND o.status IN {PENDING})
                    AND NOT EXISTS (
                        SELECT 1 FROM orders o WHERE o.trade=t.id
                        AND o.id=(SELECT x.id FROM orders x WHERE x.trade=t.id ORDER BY x.rowid DESC LIMIT 1)
                        AND o.trigger_price IS NOT NULL
                        AND NOT (o.status='CANCELLED' AND o.cancel_sent>0 AND t.exit_block=0))""",
                (datetime.now(IST).date().isoformat(),),
            )
            for row in rows:
                db.intent(
                    row["id"],
                    Side.SELL,
                    row["remaining"],
                    row["runner_stop"] or row["option_sl"],
                )

    def resume_normal_exits(self) -> None:
        """Resume a terminal IOC residual after a fresh, scoped account check."""
        if not self.normal_native or not self.account_fresh():
            return
        now = datetime.now(IST)
        policy = self.settings.live
        if (
            not policy
            or policy.session_start is None
            or not policy.session_start <= now.time() < clock_time(15, 30)
        ):
            return
        db = self.ledger
        with db.db:
            rows = db.all(
                """SELECT * FROM ownership WHERE normal_order=1 AND parity=0 AND day=? AND close_all=1
                   AND exit_block=1 AND remaining>0 AND exit_retry_at<=?
                   AND EXISTS (SELECT 1 FROM orders o WHERE o.trade=ownership.id
                      AND o.status='OPEN' AND o.broker_status='PENDING'
                      AND o.trigger_price=COALESCE(ownership.runner_stop,ownership.option_sl)
                      AND o.cancel_sent=0 AND o.quantity=ownership.remaining)""",
                (now.date().isoformat(), now.astimezone(UTC).isoformat()),
            )
            for row in rows:
                quote = self.quotes.get(row["security"])
                floor = (
                    row["option_t2"]
                    if row["exit_trigger"] == "option T2"
                    else row["exit_floor"]
                )
                if (
                    quote is not None
                    and quote.bid_qty > 0
                    and (floor is None or quote.bid >= Decimal(floor))
                ):
                    db.write(
                        """UPDATE trades SET exit_block=0,exit_retry_at=NULL,
                           exit_retries=exit_retries+1,note='retrying reconciled exit residual' WHERE id=?""",
                        (row["id"],),
                    )
                    self.reconcile_wakeup.set()

    async def dispatch_once(self) -> None:
        queued = perf_counter_ns()
        async with self.native_cycle:
            wait_ms = elapsed_ms(queued)
            if self.native and wait_ms >= 5:
                lifecycle("native_dispatch_lock", lock_wait_ms=round(wait_ms, 3))
            await self.dispatch_owned()

    async def dispatch_owned(self) -> None:
        if self.talos:
            await self.advance_talos(self.account_fresh())
        if not self.talos:
            self.resume_normal_exits()
            self.prepare_normal_stops()
        self.prepare_exits()
        db = self.ledger
        for order in db.active():
            if order["status"] != "PREPARED":
                continue
            if self.talos and order["normal_order"]:
                continue
            ticket, reason = self.gate(order)
            if ticket is None:
                retired = reason.startswith("entry retired:") or reason in {
                    "stop breached before protection was sent",
                    OUTSIDE_ENTRY_BRACKET,
                    ENTRY_LIMIT_AT_TARGET,
                    "invalid native stop price",
                    "closure superseded unsent protection",
                    "T1 book lost before tranche dispatch",
                    T2_BOOK_LOST,
                    URGENT_EXIT_FLOOR,
                    URGENT_EXIT_NO_BOOK,
                }
                if (
                    self.native
                    and order["mode"] == Mode.LIVE
                    and order["side"] == Side.BUY
                    and (retired or reason != order["note"])
                ):
                    intent_ns = self.intents.get(order["id"])
                    now = perf_counter_ns()
                    lifecycle(
                        "entry_dispatch_wait",
                        correlation=order["id"],
                        trade=order["trade"],
                        blocker=reason,
                        retired=retired,
                        observed_ns=now,
                        admission_to_observation_ms=elapsed_ms(intent_ns, now)
                        if intent_ns is not None
                        else None,
                    )
                with db.db:
                    if retired:
                        db.write(
                            "UPDATE orders SET status='SKIPPED',note=? WHERE id=?",
                            (reason, order["id"]),
                        )
                        if reason == "stop breached before protection was sent":
                            self.request_close(order["trade"], "option SL")
                            self.wakeup.set()
                        if reason == "T1 book lost before tranche dispatch":
                            db.write(
                                "UPDATE trades SET exit_target=0,note=? WHERE id=?",
                                (reason, order["trade"]),
                            )
                            self.exit_receipts.pop(order["trade"], None)
                            self.wakeup.set()
                        if reason == T2_BOOK_LOST:
                            db.write(
                                "UPDATE trades SET close_all=0,exit_trigger=NULL WHERE id=? AND exit_trigger='option T2'",
                                (order["trade"],),
                            )
                        if reason in {URGENT_EXIT_FLOOR, URGENT_EXIT_NO_BOOK}:
                            db.write(
                                "UPDATE trades SET exit_block=1,exit_retry_at=NULL,note=? WHERE id=?",
                                (
                                    reason
                                    + "; restoring protection for operator review",
                                    order["trade"],
                                ),
                            )
                            self.wakeup.set()
                        db.finalize(order["trade"])
                        self.forget(order["id"])
                        self.subscriptions_changed.set()
                    else:
                        db.write(
                            "UPDATE orders SET note=? WHERE id=? AND note<>?",
                            (reason, order["id"], reason),
                        )
                continue
            await self.submit(order, ticket)
            self.wakeup.set()
            break

    def native_exit_confirmed(self, trade: sqlite3.Row) -> bool:
        if not self.protection:
            return False
        attempt = self.ledger.one(
            """SELECT a.entry FROM super_order_attempts a JOIN orders o ON o.id=a.entry
               WHERE o.trade=?""",
            (trade["id"],),
        )
        if not attempt or not self.protection.terminal(attempt["entry"]):
            return False
        _, native_owned = self.protection.protection(attempt["entry"])
        return trade["close_all"] and 0 < trade["remaining"] <= native_owned

    def apply_native_snapshot(
        self, order: sqlite3.Row, snapshot: NativeSnapshot
    ) -> None:
        db = self.ledger
        entry = next(leg for leg in snapshot.legs if leg.name == "ENTRY_LEG")
        for leg in snapshot.legs:
            if leg.name == "ENTRY_LEG":
                continue
            key = f"{order['id']}/{leg.name}"
            incoming = {f.id: (f.quantity, f.price) for f in snapshot.fills[leg.name]}
            if any(
                incoming.get(r["fill_id"]) != (r["quantity"], Decimal(r["price"]))
                for r in db.all("SELECT * FROM fills WHERE order_id=?", (key,))
            ):
                raise BrokerError("Confirmed native exit fills changed")
        self.apply_snapshot(
            order, Snapshot(entry.broker_id, entry.status, snapshot.fills["ENTRY_LEG"])
        )
        with db.db:
            for leg in snapshot.legs:
                if leg.name == "ENTRY_LEG" or not leg.filled:
                    continue
                key = f"{order['id']}/{leg.name}"
                db.write(
                    """INSERT INTO orders(id,trade,side,quantity,status,broker_status,created_at)
                       VALUES (?,?,'SELL',?,'TRADED',?,?) ON CONFLICT(id) DO UPDATE SET
                       quantity=excluded.quantity,broker_status=excluded.broker_status""",
                    (
                        key,
                        order["trade"],
                        leg.filled,
                        leg.status,
                        datetime.now(UTC).isoformat(),
                    ),
                )
                for fill in snapshot.fills[leg.name]:
                    db.write(
                        "INSERT OR IGNORE INTO fills VALUES (?,?,?,?,?)",
                        (
                            key,
                            fill.id,
                            fill.quantity,
                            str(fill.price),
                            datetime.now(UTC).isoformat(),
                        ),
                    )
                trigger = "option T1" if leg.name == "TARGET_LEG" else "option SL"
                db.write(
                    "UPDATE trades SET exit_trigger=? WHERE id=?",
                    (trigger, order["trade"]),
                )
            db.finalize(order["trade"])
            if (
                db.trade(order["trade"])["state"] == "CLOSED"
                and order["trade"] in self.exit_receipts
            ):
                db.latency(
                    "exit_to_flat_observed",
                    Mode.LIVE,
                    elapsed_ms(
                        self.exit_receipts.pop(order["trade"]), perf_counter_ns()
                    ),
                )

    async def reconcile_native(
        self,
    ) -> tuple[set[str], set[str], list[tuple[Ticket, str, LegName]], str]:
        if not self.native or not self.protection:
            return set(), set(), [], ""
        db = self.ledger
        linked: set[str] = set()
        owned_parents: set[str] = set()
        cancellations: list[tuple[Ticket, str, LegName]] = []
        problem = ""
        exit_waiting = False
        stale_entry = False
        prior_exposure = False
        local = datetime.now(IST)
        today = local.date().isoformat()
        policy = self.settings.live
        for order in db.all("""SELECT o.*,t.mode,t.security,t.product,t.option_sl,t.option_t1,t.day,t.opened_at
            FROM orders o JOIN trades t ON t.id=o.trade
            WHERE t.mode='LIVE' AND t.normal_order=0 AND t.option_sl IS NOT NULL AND o.side='BUY'
            AND (o.status IN ('OPEN','UNCERTAIN') OR EXISTS (
                SELECT 1 FROM super_order_attempts a WHERE a.entry=o.id
                AND (t.state IN ('ENTRY','OPEN','EXIT') OR 3<>(SELECT count(*) FROM super_order_legs l
                WHERE l.entry=o.id AND l.status IN ('TRADED','CANCELLED','REJECTED','EXPIRED')))))"""):
            if not db.one(
                "SELECT 1 FROM super_order_attempts WHERE entry=?", (order["id"],)
            ):
                problem = "native submission journal missing; operator reconciliation required"
                continue
            ticket = Ticket(
                order["id"],
                order["security"],
                Side.BUY,
                order["quantity"],
                Decimal(order["price"]),
                order["product"],
            )
            try:
                snapshot = await self.native.snapshot(ticket, order["broker_id"])
                if (snapshot.target_price, snapshot.stop_price) != (
                    Decimal(order["option_t1"]),
                    Decimal(order["option_sl"]),
                ):
                    raise BrokerError(
                        "Native target or stop differs from the owned policy"
                    )
                self.protection.reconcile(ticket.correlation, snapshot.legs)
                self.apply_native_snapshot(order, snapshot)
            except (BrokerError, ValueError, sqlite3.IntegrityError):
                problem = "native Super Order or fills unresolved"
                continue
            entry, target, stop = snapshot.legs
            working = {
                leg.broker_id for leg in snapshot.legs if leg.status not in TERMINAL
            }
            if working:
                linked.update(working)
                owned_parents.add(entry.broker_id)
            status, remaining = self.protection.protection(ticket.correlation)
            trade = db.trade(order["trade"])
            entry_pending = (
                entry.status not in TERMINAL and entry.filled < entry.quantity
            )
            age = (local - datetime.fromisoformat(order["opened_at"])).total_seconds()
            if entry_pending and (
                trade["close_all"]
                or age > self.settings.max_age
                or (
                    policy
                    and policy.entry_cutoff
                    and local.time() >= policy.entry_cutoff
                )
            ):
                # Dhan's ENTRY_LEG cancellation can cancel protection on a racing fill.
                stale_entry = True
            if order["day"] < today and (working or remaining):
                prior_exposure = True
            if remaining and status != "protected" and not trade["close_all"]:
                problem = "native protection is not verified"
            if (
                trade["close_all"]
                and working
                and (remaining or entry.status not in TERMINAL)
            ):
                exit_waiting = True
            if entry.filled > 0 and not remaining and order["day"] == today:
                next_leg = next(
                    (
                        leg
                        for leg in (entry, target, stop)
                        if leg.status not in TERMINAL
                    ),
                    None,
                )
                if (
                    next_leg
                    and next_leg.name != "ENTRY_LEG"
                    and next_leg.status in {"PENDING", "PART_TRADED", "OPEN"}
                ):
                    cancellations.append((ticket, entry.broker_id, next_leg.name))
        if prior_exposure:
            problem = "Prior-session native exposure or pending orders require broker ownership review"
        elif stale_entry:
            problem = "Native entry remainder still working after closure or expiry; review the owned Super Order in Dhan"
        db.status(
            "native_protection",
            problem
            or (
                NATIVE_EXIT_BLOCKED
                if exit_waiting
                else "owned native leg evidence reconciled"
            ),
        )
        return linked, owned_parents, cancellations, problem

    def observe_native_protection(self) -> None:
        if not self.normal_native:
            return
        db = self.ledger
        now = datetime.now(UTC)
        unprotected = 0
        rows = db.all(
            """SELECT t.id,t.remaining,t.unprotected_since,EXISTS (
                SELECT 1 FROM orders o WHERE o.trade=t.id AND o.trigger_price IS NOT NULL
                  AND o.status='OPEN' AND o.broker_status IN ('PENDING','OPEN','PART_TRADED')
                  AND o.cancel_sent=0 AND o.pending_quantity IS NULL AND o.quantity-COALESCE(
                      (SELECT sum(f.quantity) FROM fills f WHERE f.order_id=o.id),0)=t.remaining
                ) AS protected FROM ownership t
                WHERE t.normal_order=1 AND (t.remaining>0 OR t.unprotected_since IS NOT NULL)"""
        )
        with db.db:
            for row in rows:
                gap = row["remaining"] > 0 and not row["protected"]
                unprotected += int(gap)
                started = row["unprotected_since"]
                if gap and not started:
                    db.write(
                        "UPDATE trades SET unprotected_since=? WHERE id=?",
                        (now.isoformat(), row["id"]),
                    )
                    lifecycle(
                        "protection_unconfirmed",
                        logging.WARNING,
                        trade=row["id"],
                        remaining=row["remaining"],
                    )
                elif not gap and started:
                    db.write(
                        "UPDATE trades SET unprotected_since=NULL WHERE id=?",
                        (row["id"],),
                    )
                    lifecycle(
                        "protection_gap_ended",
                        trade=row["id"],
                        flat=row["remaining"] == 0,
                        observed_seconds=round(
                            (now - datetime.fromisoformat(started)).total_seconds(), 3
                        ),
                    )
        db.status("unprotected_positions", str(unprotected))

    async def advance_talos(
        self, verified: bool, scope: ExitScope | None = None
    ) -> None:
        if not self.talos:
            return
        rows = self.ledger.all(
            f"SELECT * FROM ownership WHERE parity=1 AND state IN {ACTIVE} "
            "ORDER BY remaining=0, close_all DESC, opened_at"
        )
        self.talos.report_session_recovery(rows)
        for row in rows:
            await self.talos.advance(
                row,
                verified and self.account_fresh(),
                scope if len(rows) == 1 else None,
            )

    def pending_cancelled_full_exit(self) -> sqlite3.Row | None:
        # A single consumer, no active competing orders and a durable owned cancel.
        rows = self.ledger.all(
            f"SELECT * FROM ownership WHERE mode='LIVE' AND state IN {ACTIVE} LIMIT 2"
        )
        if len(rows) != 1:
            return None
        row = rows[0]
        if (
            not row["parity"]
            or row["exit_kind"] not in {"FULL", "T1_FULL"}
            or row["remaining"] <= 0
            or row["exit_units"] < row["remaining"]
            or row["exit_attempt"]
            or row["exit_block"]
            or self.ledger.active()
        ):
            return None
        cancelled = self.ledger.one(
            """SELECT status,broker_status,cancel_sent,broker_id FROM orders
               WHERE trade=? AND trigger_price IS NOT NULL ORDER BY rowid DESC LIMIT 1""",
            (row["id"],),
        )
        if (
            cancelled
            and cancelled["status"] == cancelled["broker_status"] == "CANCELLED"
            and cancelled["cancel_sent"]
            and cancelled["broker_id"]
        ):
            return row
        return None

    async def reconcile_once(self) -> float:
        queued = perf_counter_ns()
        async with self.native_cycle:
            wait_ms = elapsed_ms(queued)
            await self.reconcile_owned()
        return wait_ms

    def owned_native_scope(self) -> tuple[dict[tuple[str, str], int], set[str]]:
        db = self.ledger
        net = {
            (row["security"], row["product"]): row["quantity"]
            for row in db.all(
                """SELECT security,product,sum(remaining) quantity FROM ownership
                   WHERE mode='LIVE' GROUP BY security,product HAVING sum(remaining)<>0"""
            )
        }
        orders = {
            row["broker_id"]
            for row in db.all(
                """SELECT o.broker_id FROM orders o JOIN trades t ON t.id=o.trade
                   WHERE t.mode='LIVE' AND o.status='OPEN' AND o.broker_id IS NOT NULL"""
            )
        }
        return net, orders

    async def reconcile_owned(self) -> None:
        if not self.broker:
            return
        db = self.ledger
        started_ns = perf_counter_ns()
        previous = db.setting("reconciliation")
        if self.native and (
            not self.talos
            or db.one(
                f"SELECT 1 FROM ownership WHERE mode='LIVE' AND (remaining<>0 OR state IN {ACTIVE}) LIMIT 1"
            )
        ):
            self.ready_ns = 0
        # A flat TALOS account keeps its last verified result until it expires or
        # a read fails. Dispatch still waits for this cycle under native_cycle.
        linked, owned_parents, cancellations, problem = await self.reconcile_native()
        normal_cancels: list[tuple[Ticket, str]] = []
        deferred_stops: list[sqlite3.Row] = []
        for order in db.active():
            if order["mode"] != Mode.LIVE or order["status"] not in {
                "OPEN",
                "UNCERTAIN",
            }:
                continue
            if (
                self.native
                and order["side"] == Side.BUY
                and not order["normal_order"]
                and db.trade(order["trade"])["option_sl"] is not None
            ):
                continue
            if self.talos and order["normal_order"]:
                if db.trade(order["trade"])["parity"]:
                    if (
                        self.native
                        and self.native.intraday_only
                        and self.talos.can_defer_stop(order)
                    ):
                        deferred_stops.append(order)
                        continue
                    try:
                        await self.talos.snapshot(order)
                    except (BrokerError, sqlite3.IntegrityError):
                        problem = "tracked TALOS order unresolved"
                else:
                    problem = "legacy native exposure requires operator reconciliation"
                continue
            ticket = Ticket(
                order["id"],
                order["security"],
                Side(order["side"]),
                order["quantity"],
                Decimal(order["price"]),
                order["product"],
                Decimal(order["trigger_price"]) if order["trigger_price"] else None,
                bool(
                    order["normal_order"]
                    and order["side"] == Side.SELL
                    and not order["trigger_price"]
                    and not order["day_exit"]
                ),
                bool(order["day_exit"]),
            )
            try:
                snapshot = await self.broker.snapshot(ticket, order["broker_id"])
                self.apply_snapshot(order, snapshot)
                if order["normal_order"]:
                    row = db.trade(order["trade"])
                    local = datetime.now(IST)
                    policy = self.settings.live
                    age = (
                        local - datetime.fromisoformat(row["opened_at"])
                    ).total_seconds()
                    quote = self.quotes.get(ticket.security_id)
                    cancel_at = order["cancel_requested_at"]
                    eligible_cancel = order["cancel_sent"] < MAX_CANCEL_ATTEMPTS and (
                        not cancel_at
                        or (local - datetime.fromisoformat(cancel_at)).total_seconds()
                        >= CANCEL_RETRY_SECONDS
                    )
                    if (
                        snapshot.status not in TERMINAL
                        and eligible_cancel
                        and row["day"] == local.date().isoformat()
                        and (
                            (
                                ticket.side == Side.BUY
                                and (
                                    bool(snapshot.fills)
                                    or row["close_all"]
                                    or age > self.settings.max_age
                                    or self.mode != Mode.LIVE
                                    or self.paused
                                    or (
                                        policy
                                        and policy.entry_cutoff
                                        and local.time() >= policy.entry_cutoff
                                    )
                                )
                            )
                            or (
                                order["day_exit"]
                                and order["sent_at"]
                                and (
                                    local - datetime.fromisoformat(order["sent_at"])
                                ).total_seconds()
                                >= URGENT_EXIT_WORKING_SECONDS
                            )
                            or (
                                ticket.trigger is not None
                                and (
                                    row["close_all"]
                                    or (
                                        row["exit_target"] > row["sold"]
                                        and quote is not None
                                        and quote.bid >= Decimal(row["option_t1"])
                                    )
                                )
                                and not row["exit_block"]
                                and policy is not None
                                and policy.session_start is not None
                                and policy.session_start
                                <= local.time()
                                < clock_time(15, 30)
                                and quote is not None
                                and quote.bid_qty > 0
                            )
                        )
                    ):
                        normal_cancels.append((ticket, snapshot.order_id))
                    if (
                        snapshot.status not in TERMINAL
                        and order["cancel_sent"] >= MAX_CANCEL_ATTEMPTS
                    ):
                        with db.db:
                            db.write(
                                "UPDATE orders SET note='cancel attempts exhausted; broker order still working' WHERE id=?",
                                (order["id"],),
                            )
                elif (
                    snapshot.status not in TERMINAL
                    and order["side"] == Side.BUY
                    and db.trade(order["trade"])["close_all"]
                    and not order["cancel_sent"]
                ):
                    # Cancelling is permitted only after verifying the broker's view of the ID.
                    with db.db:
                        db.write(
                            "UPDATE orders SET cancel_sent=1 WHERE id=?", (order["id"],)
                        )
                    self.ready_ns = 0
                    try:
                        await self.broker.cancel(snapshot.order_id)
                    except BrokerError:
                        with db.db:
                            db.write(
                                "UPDATE orders SET note='cancel uncertain; verify order status' WHERE id=?",
                                (order["id"],),
                            )
                    self.reconcile_wakeup.set()
            except (BrokerError, sqlite3.IntegrityError) as exc:
                problem = "tracked LIVE order unresolved"
                with db.db:
                    db.write(
                        "UPDATE orders SET status='UNCERTAIN',note=? WHERE id=?",
                        (
                            str(exc) if isinstance(exc, BrokerError) else problem,
                            order["id"],
                        ),
                    )
        exit_scope = None
        working_book = None
        try:
            if self.native and self.native.intraday_only:
                dhan = self.native.dhan
                exit_row = (
                    self.pending_cancelled_full_exit()
                    if self.talos
                    and not problem
                    and not normal_cancels
                    and not cancellations
                    else None
                )
                # Positions, regular orders and linked orders gate the next
                # protection or recovery mutation just like owned order details.
                recovery = bool(
                    self.talos
                    and db.one(
                        """SELECT 1 FROM ownership t
                           WHERE t.mode='LIVE' AND t.parity=1 AND (t.remaining<>0 OR EXISTS (
                               SELECT 1 FROM orders o WHERE o.trade=t.id
                               AND o.status IN ('SENDING','OPEN','UNCERTAIN')
                           )) LIMIT 1"""
                    )
                )
                if exit_row is not None:
                    broker_orders = await dhan.account_orders(
                        intraday_only=True, recovery=True
                    )
                    parents = await self.native.active_parents(recovery=True)
                    broker_net = await dhan.account_positions(
                        intraday_only=True, recovery=True
                    )
                    exit_scope = ExitScope(
                        exit_row["id"],
                        exit_row["remaining"],
                        broker_net,
                        perf_counter_ns(),
                    )
                elif deferred_stops:
                    broker_net = await dhan.account_positions(
                        intraday_only=True, recovery=True
                    )
                    working_book = await dhan.working_order_book(
                        intraday_only=True, recovery=True
                    )
                    broker_orders = set(working_book)
                    parents = await self.native.active_parents(recovery=True)
                elif (
                    recovery
                    and not problem
                    and db.one(
                        """SELECT 1 FROM ownership t WHERE t.mode='LIVE' AND t.parity=1
                       AND t.remaining>0 AND NOT EXISTS (
                           SELECT 1 FROM orders o JOIN trades tr ON tr.id=o.trade
                           WHERE tr.mode='LIVE' AND o.status IN ('SENDING','OPEN','UNCERTAIN')
                       ) LIMIT 1"""
                    )
                ):
                    # A filled position without working orders needs urgent protection.
                    # Keep the native lock, pacing and all three ownership checks.
                    try:
                        async with asyncio.TaskGroup() as scope_reads:
                            positions = scope_reads.create_task(
                                dhan.account_positions(
                                    intraday_only=True, recovery=True
                                )
                            )
                            orders = scope_reads.create_task(
                                dhan.account_orders(intraday_only=True, recovery=True)
                            )
                            linked_parents = scope_reads.create_task(
                                self.native.active_parents(recovery=True)
                            )
                    except* BrokerError as errors:
                        raise BrokerError(
                            "urgent protection scope unavailable"
                        ) from errors
                    broker_net = positions.result()
                    broker_orders = orders.result()
                    parents = linked_parents.result()
                else:
                    broker_net, broker_orders = await dhan.account(
                        intraday_only=True, recovery=recovery
                    )
                    parents = await self.native.active_parents(recovery=recovery)
                if not parents <= owned_parents:
                    problem = "unowned INTRADAY Super Order or linked leg is active"
            else:
                broker_net, broker_orders = await self.broker.account()
        except BrokerError:
            if self.talos:
                self.talos.invalidate_stop_details()
            self.ready_ns = 0
            db.status("broker", "account read failed")
            db.status("reconciliation", "broker account unavailable")
        else:
            db.status("broker", "connected (account read)")
            own, known_orders = self.owned_native_scope()
            order_scope_ok = (
                known_orders - linked <= broker_orders <= known_orders | linked
            )
            if self.talos and deferred_stops:
                scope_unchanged = not problem and order_scope_ok and broker_net == own
                rechecked = False
                for stop in deferred_stops:
                    if (
                        scope_unchanged
                        and working_book is not None
                        and self.talos.defer_stop_if_unchanged(stop, working_book)
                    ):
                        continue
                    rechecked = True
                    try:
                        await self.talos.snapshot(stop)
                    except (BrokerError, sqlite3.IntegrityError):
                        problem = "tracked TALOS order unresolved"
                        scope_unchanged = False
                if rechecked:
                    own, known_orders = self.owned_native_scope()
                    order_scope_ok = (
                        known_orders - linked <= broker_orders <= known_orders | linked
                    )

            if (
                self.talos
                and not problem
                and order_scope_ok
                and broker_net != own
                and not db.one(
                    """SELECT 1 FROM orders o JOIN trades t ON t.id=o.trade
                       WHERE t.mode='LIVE' AND o.status IN ('SENDING','UNCERTAIN') LIMIT 1"""
                )
            ):
                for (security, product), quantity in own.items():
                    observed = broker_net.get((security, product), 0)
                    if 0 <= observed < quantity:
                        await self.talos.reconcile_external_reduction(
                            security, product, observed
                        )
            if broker_net != own or not order_scope_ok:
                problem = "broker exposure or pending orders differ from tracked LIVE ownership"
            if db.one(
                """SELECT 1 FROM orders o JOIN trades t ON t.id=o.trade
                   WHERE t.mode='LIVE' AND o.status IN ('SENDING','UNCERTAIN') LIMIT 1"""
            ):
                problem = "tracked LIVE submission unresolved"
            self.ready_ns = 0 if problem else perf_counter_ns()
            db.status("reconciliation", problem or "verified")
            if not problem:
                db.status("reconciliation_verified_at", utc())
                self.observe_native_protection()
            if (
                not problem
                and normal_cancels
                and self.native_authorized
                and self.native_order_access
            ):
                ticket, remote = normal_cancels[0]
                assert self.native

                def before_cancel_normal() -> bool:
                    if ticket.trigger is not None:
                        quote = self.quotes.get(ticket.security_id)
                        owned = db.one(
                            "SELECT trade FROM orders WHERE id=?", (ticket.correlation,)
                        )
                        if not owned or not quote or quote.bid_qty <= 0:
                            return False
                        if quote.bid <= ticket.trigger:
                            with db.db:
                                db.write(
                                    "UPDATE trades SET note='bid through active stop; waiting for broker stop evidence' WHERE id=?",
                                    (owned["trade"],),
                                )
                            return False
                        trade = db.trade(owned["trade"])
                        floor = (
                            trade["option_t2"]
                            if trade["exit_trigger"] == "option T2"
                            else trade["exit_floor"]
                            if trade["close_all"]
                            else trade["option_t1"]
                        )
                        if trade["exit_block"] or (
                            floor is not None and quote.bid < Decimal(floor)
                        ):
                            return False
                    with db.db:
                        db.write(
                            """UPDATE orders SET cancel_sent=cancel_sent+1,cancel_requested_at=?
                               WHERE id=?""",
                            (datetime.now(UTC).isoformat(), ticket.correlation),
                        )
                    lifecycle(
                        "cancel_requested", correlation=ticket.correlation, order=remote
                    )
                    return True

                self.ready_ns = 0
                try:
                    await self.native.dhan.cancel(remote, before=before_cancel_normal)
                except BrokerError as exc:
                    lifecycle(
                        "cancel_uncertain",
                        logging.WARNING,
                        correlation=ticket.correlation,
                        order=remote,
                        error=type(exc).__name__,
                    )
                    db.status(
                        "native_protection",
                        "Owned order cancellation uncertain; awaiting terminal state",
                    )
            elif not problem and self.native and self.protection and cancellations:
                self.ready_ns = 0
                ticket, parent, name = cancellations[0]

                def before_cancel(remaining: int) -> bool:
                    if remaining:
                        return False
                    if not self.protection or not self.protection.record_cancel_attempt(
                        ticket.correlation, name
                    ):
                        return False
                    self.ready_ns = 0
                    return True

                try:
                    await self.native.cancel(ticket, parent, name, before_cancel)
                except BrokerError:
                    db.status(
                        "native_protection",
                        "Native cancel uncertain; read-only reconciliation pending",
                    )
        current = db.setting("reconciliation")
        self.record_buy_recovery(started_ns, current)
        await self.advance_talos(current == "verified", exit_scope)
        if current != previous:
            lifecycle(
                "reconciliation",
                logging.INFO if current == "verified" else logging.WARNING,
                status=current,
            )
        self.wakeup.set()
