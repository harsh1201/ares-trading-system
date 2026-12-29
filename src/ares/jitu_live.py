"""Jitu NSE-only entry policy. TALOS owns all broker I/O and recovery."""

import re
import sqlite3
from contextlib import ExitStack
from datetime import datetime
from decimal import ROUND_CEILING, Decimal
from time import perf_counter_ns
from typing import TYPE_CHECKING

from ares import models
from ares.ledger import ACTIVE, PENDING
from ares.locks import exclusive
from ares.models import IST, Mode, Quote, Side
from ares.providers import JITU, PRICE
from ares.talos import round_tick

if TYPE_CHECKING:
    from ares.execution import Engine


class JituLive:
    """The registry pins Jitu to SHADOW. Only mocks opt into this route."""

    def __init__(self, engine: "Engine"):
        self.engine = engine
        self.db = engine.ledger

    def enabled(self) -> bool:
        provider = self.engine.providers.get(JITU)
        return bool(
            models.JITU_LIVE_AUTHORIZED and provider and not provider.shadow_only
        )

    def permitted(self) -> bool:
        e = self.engine
        return bool(
            self.enabled()
            and e.talos
            and not e.capture_only
            and not e.paused
            and e.mode == Mode.LIVE
            and not e.startup_live_pending
            and not e.research.delivery_pending
            and self.db.setting("jitu_health") == "connected"
            and self.db.setting("jitu_enabled", "on") == "on"
            and (
                self.db.setting("jitu_style") == "capital"
                or self.db.setting("jitu_fixed", str(e.providers[JITU].lots)) == "1"
            )
        )

    def admit(self, r: sqlite3.Row, q: Quote, stop: Decimal, now: datetime) -> None:
        """Called inside the research transaction only after a fresh qualified entry."""
        e, db = self.engine, self.db
        local = now.astimezone(IST)
        policy = e.settings.live
        contract = e.instruments.by_id.get(r["security"])
        root = r["root"]
        key = f"{JITU}/{root}"

        def block(reason: str) -> None:
            db.write(
                "UPDATE simulations SET state='BLOCKED',reason=? WHERE source=? AND root=?",
                (reason, JITU, root),
            )

        if not (
            self.permitted()
            and policy
            and policy.exclusive_intraday
            and policy.product == "INTRADAY"
            and policy.entry_cutoff
            and local.time() < policy.entry_cutoff
            and contract
            and contract.expiry == policy.expiry
            and contract.expiry.isoformat() == r["expiry"]
            and contract.lot == r["lot"]
            and contract.tick < stop < q.bid
            and q.ask_qty >= contract.lot
            and q.ltp
            and q.ltp > stop
            and not q.ask % contract.tick
            and r["segment"] == "NSE_FNO"
            and r["label"] == f"NIFTY {contract.strike.normalize():f} {contract.option}"
            and r["account"] == e.settings.native_live_account
        ):
            block("Jitu LIVE gate or contract mismatch")
            return
        with ExitStack() as fence:
            if e.master_path:
                try:
                    fence.enter_context(exclusive(e.master_path.with_suffix(".lock")))
                except (RuntimeError, OSError):
                    block("master refresh")
                    return
            if not e.live_ready(now):
                block("LIVE readiness unavailable")
                return
            if db.one(
                f"""SELECT 1 FROM trades t WHERE id=? OR (mode='LIVE' AND
                 (security=? OR source=?) AND (state IN {ACTIVE} OR EXISTS
                  (SELECT 1 FROM orders o WHERE o.trade=t.id AND o.status IN {PENDING})))""",
                (key, r["security"], JITU),
            ):
                block("provider ownership conflict")
                return
            if db.one(
                f"SELECT 1 FROM trades WHERE state IN {ACTIVE} LIMIT 1 OFFSET ?",
                (min(e.settings.max_active, e.settings.quote_batch) - 1,),
            ):
                block("active capacity reached")
                return
            db.write(
                """INSERT INTO trades(id,source,message,signal,strategy,bias,day,security,expiry,lot,tick,mode,
                product,requested,buffer_ticks,fee,opened_at,normal_order,parity,account_scope,entry_anchor,
                option_sl,option_t1,protection_mode)
                VALUES(?,?,?,?,'Jitu Model C',?,?,?,?,?,?,'LIVE','INTRADAY',?,?,?,?,1,1,?,?,?,?,?)""",
                (
                    key,
                    JITU,
                    root,
                    str(root),
                    contract.option,
                    local.date().isoformat(),
                    r["security"],
                    r["expiry"],
                    contract.lot,
                    r["tick"],
                    contract.lot,
                    policy.buffer_ticks,
                    str(policy.estimated_fee),
                    now.isoformat(),
                    r["account"],
                    str(q.ask),
                    str(stop),
                    r["target"],
                    "JITU_RELATIVE"
                    if r["reason"] in {"green", "alternative"} and r["stop"]
                    else "JITU_ABSOLUTE",
                ),
            )
            if db.setting("jitu_style") == "capital":
                db.write(
                    "UPDATE trades SET sizing=? WHERE id=?",
                    (db.setting("jitu_capital", "0"), key),
                )
            oid = db.intent(key, Side.BUY, contract.lot)
            db.write(
                "UPDATE simulations SET state='ROUTED' WHERE source=? AND root=?",
                (JITU, root),
            )
            db.write(
                "UPDATE messages SET trade=? WHERE source=? AND message=? AND operation='new'",
                (key, JITU, root),
            )
            e.receipts[oid] = q.received_ns
            e.intents[oid] = perf_counter_ns()
            e.subscriptions_changed.set()
            e.reconcile_wakeup.set()
            e.wakeup.set()

    def filled(self, key: str) -> None:
        row = self.db.trade(key)
        if row["protection_mode"] == "JITU_RELATIVE":
            plan = self.db.one(
                "SELECT stop FROM simulations WHERE source=? AND root=?",
                (JITU, row["message"]),
            )
            assert plan
            stop = round_tick(
                Decimal(str(row["avg_buy"])) - Decimal(plan["stop"]),
                Decimal(row["tick"]),
            )
            self.db.write("UPDATE trades SET option_sl=? WHERE id=?", (str(stop), key))
            if stop <= Decimal(row["tick"]):
                self.engine.request_close(key, "invalid fill-relative SL")

    def tighten(self, row: sqlite3.Row, floor: Decimal) -> str:
        tick = Decimal(row["tick"])
        floor = (floor / tick).to_integral_value(rounding=ROUND_CEILING) * tick
        floor = max(
            floor,
            Decimal(row["option_sl"]),
            Decimal(row["manual_stop"] or 0),
            Decimal(row["stop_target"] or 0),
        )
        self.db.write(
            "UPDATE trades SET manual_stop=? WHERE id=?", (str(floor), row["id"])
        )
        q = self.engine.quotes.get(row["security"])
        if q and (q.bid <= floor or (q.ltp and q.ltp <= floor)):
            self.engine.request_close(row["id"], "Jitu stop crossed")
        self.engine.reconcile_wakeup.set()
        return "Jitu stop requested"

    def manage(self, root: int, kind: str, text: str) -> str:
        row = self.db.trade(f"{JITU}/{root}")
        if row["state"] not in {"OPEN", "ENTRY"}:
            return "no active Jitu trade"
        if kind == "exit" or (
            kind in {"cancel", "breakeven", "stop"} and not row["bought"]
        ):
            self.engine.request_close(row["id"], "Jitu " + kind)
            self.engine.reconcile_wakeup.set()
            return "full exit requested"
        if row["remaining"]:
            if kind == "breakeven":
                return self.tighten(row, Decimal(str(row["avg_buy"])))
            change = re.fullmatch(rf"(?:TRAIL |MOVE )?SL (?:TO )?{PRICE}", text)
            if change and Decimal(change[1]) % Decimal(row["tick"]) == 0:
                return self.tighten(row, Decimal(change[1]))
        return "audit only"

    def on_quote(self, r: sqlite3.Row, q: Quote, now: datetime, stamp: int) -> None:
        row = self.db.trade(f"{JITU}/{r['root']}")
        if row["state"] not in {"ENTRY", "OPEN", "EXIT"}:
            self.db.write(
                "UPDATE simulations SET state='ARCHIVED' WHERE source=? AND root=?",
                (JITU, r["root"]),
            )
            return
        if not row["remaining"] or row["close_all"]:
            return
        if (
            row["manual_stop"]
            and Decimal(row["manual_stop"])
            > Decimal(row["stop_target"] or row["option_sl"])
            and q.bid <= Decimal(row["manual_stop"])
        ):
            self.engine.request_close(row["id"], "Jitu stop crossed")
            self.engine.reconcile_wakeup.set()
            return
        if row["option_t1"]:
            if q.bid >= Decimal(row["option_t1"]):
                self.engine.request_close(row["id"], "Jitu target")
                self.engine.reconcile_wakeup.set()
            return
        if q.ltp and q.ltp.is_finite() and q.ltp > 0:
            bar = self.engine.research.completed(
                r["root"],
                datetime.fromisoformat(row["opened_at"]).replace(
                    second=0, microsecond=0
                ),
                now,
                stamp,
                q.ltp,
                None,
                entry=False,
            )
            if bar:
                entry = Decimal(str(row["avg_buy"]))
                risk = entry - Decimal(row["option_sl"])
                candidate = bar.model_c(entry, risk)
                if candidate is not None and candidate > Decimal(
                    row["manual_stop"] or 0
                ):
                    self.tighten(row, candidate)
