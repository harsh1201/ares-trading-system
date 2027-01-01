"""Provider identity and isolated, journal-only Jitu simulation. No broker interface."""

import json
import re
import tomllib
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING

from ares import models
from ares.config import (
    DEFAULT_JITU_LOTS,
    ROOT,
    Settings,
    valid_span_capital,
)
from ares.instruments import Instruments
from ares.ledger import MAX_ORDER_UNITS, Ledger
from ares.market_data import Quotes
from ares.models import (
    DHAN_FUTURE_SKEW_SECONDS,
    IST,
    TELEGRAM_FUTURE_SKEW_SECONDS,
    Event,
    Kind,
    Message,
    Quote,
)
from ares.models import JITU as JITU
from ares.talos import order_lots
from ares.trading_calendar import eligible_expiry, trading_open

if TYPE_CHECKING:
    from ares.jitu_live import JituLive
    from ares.market_recorder import MarketRecorder


@dataclass(frozen=True)
class Provider:
    name: str
    parser: str
    shadow_only: bool
    lots: int


def registry(cfg: Settings) -> dict[int, Provider]:
    result = {
        s: Provider(models.SPAN_NAME, p, False, cfg.fixed_lots)
        for s, p in cfg.sources.items()
        if s != JITU
    }
    try:
        row = tomllib.loads((ROOT / "providers.toml").read_text(encoding="utf8"))[
            "jitu"
        ]
        if (
            row["source"] == JITU
            and row["enabled"] is True
            and row["title"] == models.JITU_NAME
            and type(row["lots"]) is int
            and 1 <= row["lots"] <= 100
        ):
            result[JITU] = Provider(
                row["title"], "jitu", not models.JITU_LIVE_AUTHORIZED, row["lots"]
            )
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return result


def classify(text: str) -> str:
    if re.match(r"AAJ (?:NIFTY|SENSEX) KI EXPIRY\b", text) and not re.search(
        r"\b(VIP|JOIN|ACCOUNT OPEN|HTTPS?)\b", text
    ):
        return "context"
    if re.search(r"\b(VIP|JOIN|ACCOUNT OPEN|HTTPS?)\b", text):
        return "information"
    if re.search(r"\bINACTIVE\b|\bCANCEL(?:LED|ED)?\b", text):
        return "cancel"
    if re.search(r"\bBUY\b.*\b(CE|PE|CALL|PUT)\b", text):
        return (
            "conditional" if re.search("REJECTION|CANDLE|WAIT|ABOVE", text) else "entry"
        )
    if text == "SL IN THIS":
        return "stop_report"
    if re.fullmatch(
        r"(?:\d+(?:\.\d+)?[^\w]*)?(?:(?:MAKE IT )?RISK[ -]?FREE|(?:MOVE )?SL (?:TO )?BREAK[ -]?EVEN|RISKY? FREE KAR LENA)[.!]*",
        text,
    ):
        return "breakeven"
    if re.search(r"\d+ (CALL|PUT)\b|CANDLE", text):
        return "conditional"
    if re.match(r"ACTIV(E|ATE)\b", text):
        return "activate"
    if "PARTIAL" in text:
        return "partial"
    if re.match(r"(?:TRAIL |MOVE )?(SL|STOP LOSS)\b|RISKY? FREE", text):
        return "stop"
    if text in {"EXIT", "EXIT FULL", "CLOSE FULL"}:
        return "exit"
    return "information"


def offline_shutdown_flat(path: Path, profile: str) -> bool:
    """Require installed launcher evidence before editing sizing with no collector."""
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    return (
        isinstance(record, dict)
        and record.get("Profile") == profile
        and record.get("Phase") == "shutdown"
        and record.get("NativeFlat") is True
        and record.get("ShadowFlat") is True
        and isinstance(record.get("FlatStamp"), str)
        and bool(record["FlatStamp"])
    )


PRICE = r"(\d{1,6}(?:\.\d{1,2})?)"
PLAN = re.compile(
    rf"(?:F&O INTRADAY )?BUY (?:(NIFTY|SENSEX) )?(CE|PE) (\d{{4,6}})(?: EXPIRY:? (\d{{4}}-\d{{2}}-\d{{2}}))?(?: ENTRY:? {PRICE})?(?: TARGET:? {PRICE})?(?: (?:STOP LOSS|SL):? {PRICE})?( (?:RATIONALE: )?REJECTION| WAIT)?"
)


TIMED = re.compile(
    rf"(?:(NIFTY|SENSEX) )?(\d{{4,6}}) (CALL|PUT) ME (?:READY RAHNA )?"
    rf"(\d{{1,2}}):([0-5]\d) KI CANDLE CLOSE (?:HONE )?KE BAAD GREEN CANDLE BANNE PAR"
    rf"(?: (CALL|PUT) SIDE ENTRY)?(?: WITH {PRICE} POINTS? SL)?( OR SAME GREEN CANDLE LOW)?(?: THODI RISKY HAI ENTRY)?"
)


@dataclass
class Minute:
    start: int
    first: int
    last: int
    opening: Decimal
    low: Decimal
    close: Decimal
    continuous: bool = True

    def model_c(self, entry: Decimal, risk: Decimal) -> Decimal | None:
        distance = 2 * risk
        if risk > 0 and self.close >= entry + distance:
            return self.close - distance
        return None

    def confirmed(self, level: Decimal | None, *, entry: bool) -> bool:
        return (
            self.continuous
            and self.first - self.start <= (0 if entry else 5)
            and self.last - self.start >= 55
            and (not entry or self.close > self.opening)
            and (level is None or level < self.close)
        )


def normalize(text: str) -> str:
    return " ".join(re.sub(r"[📊⚡🟢💰🎯🛑📝₹️|]", " ", text).upper().split())


def configure(db: Ledger, action: str) -> str:
    parts = action.split(":")
    if len(parts) != 5:
        return "invalid provider settings"
    _, key, state, style, value = parts
    if (
        key not in {"span", "jitu"}
        or state not in {"on", "off"}
        or style not in {"fixed", "capital"}
        or not value.isascii()
        or not value.isdecimal()
        or len(value) > 9
    ):
        return "invalid provider settings"
    if style == "fixed" and not 1 <= int(value) <= 100:
        return "invalid provider size"
    if key == "span" and style == "capital" and not valid_span_capital(value):
        return "Spanquant dedicated funds must be between ₹25,000 and ₹2,00,000"
    if key == "jitu" and style == "capital" and not 1 <= int(value) <= 999999999:
        return "invalid provider size"
    with db.db:
        if key == "span":
            db.write(
                "DELETE FROM status WHERE key IN ('lots_override_LIVE','lots_override_SHADOW')"
            )
        if key == "jitu" and state == "off":
            db.write(
                "UPDATE simulations SET state='BLOCKED',reason='provider paused' WHERE state IN ('WAIT','ARMED')"
            )
        for suffix, v in (("enabled", state), ("style", style), (style, value)):
            db.write(
                "INSERT OR REPLACE INTO status VALUES (?,?)", (key + "_" + suffix, v)
            )
    return "applied"


class Research:
    def __init__(
        self, db: Ledger, cfg: Settings, nifty: Instruments, master: Path | None
    ):
        self.db, self.cfg, self.nifty = db, cfg, nifty
        self.sensex: Instruments | None = None
        self.minutes: dict[int, Minute] = {}
        self.pending_closes: dict[int, Minute] = {}
        self.live: JituLive | None = None
        self.recorder: MarketRecorder | None = None
        self.delivery_pending = False
        self.cutoff = (cfg.live or cfg.shadow).square_off or time(15, 10)
        self.books = Quotes(cfg.quote_age, 128)
        self.wanted: set[tuple[str, str]] = set()
        self.default = (
            registry(cfg).get(JITU, Provider("", "", True, DEFAULT_JITU_LOTS)).lots
        )
        if master:
            try:
                self.sensex = Instruments.load(master, sensex=True)
            except (OSError, ValueError, ArithmeticError):
                pass
        with db.db:
            db.write(
                "UPDATE simulations SET state='BLOCKED',reason='restart before fill' WHERE state='ARMED' OR (state='WAIT' AND reason IN ('green','alternative','above'))"
            )
        self.refresh()

    def expire(self, now: datetime, paused: bool) -> None:
        """Expire unanswered limits without assuming a fill or an exit."""
        local = now.astimezone(IST)
        with self.db.db:
            self.db.write(
                """UPDATE simulations SET state='BLOCKED',reason=CASE
              WHEN ? THEN 'admissions paused' WHEN state='WAIT' THEN 'confirmation window ended'
              ELSE 'no executable book before deadline' END
              WHERE state IN ('WAIT','ARMED') AND (? OR substr(stamp,1,10)<>? OR ? OR
              (state='ARMED' AND julianday(stamp)<julianday(?)-?/86400.0))""",
                (
                    paused,
                    paused,
                    local.date().isoformat(),
                    local.time() >= self.cutoff,
                    now.isoformat(),
                    self.cfg.max_age,
                ),
            )
        self.refresh()

    def refresh(self) -> None:
        if self.minutes:
            waiting = {
                r["root"]
                for r in self.db.all(
                    "SELECT root FROM simulations WHERE state IN ('WAIT','ROUTED') OR (state='OPEN' AND target IS NULL)"
                )
            }
            for root in self.minutes.keys() - waiting:
                self.minutes.pop(root)
                self.pending_closes.pop(root, None)
        self.pending = bool(
            self.db.one(
                "SELECT 1 FROM simulations WHERE state IN ('WAIT','ARMED') LIMIT 1"
            )
        )
        self.wanted = {
            (r["segment"], r["security"])
            for r in self.db.all(
                """SELECT segment,security FROM simulations WHERE state IN ('ARMED','OPEN','EXIT','ROUTED')
                OR (state='WAIT' AND reason IN ('green','alternative','above'))"""
            )
        }

    def ingest(self, msg: Message, paused: bool, now: datetime) -> str:
        db = self.db
        text = normalize(msg.text) if not msg.content_protected else ""
        kind = classify(text) if msg.operation != "delete" else "delete"
        mid = msg.message_id
        parent = msg.reply_to
        with db.db:
            record = db.message(msg, Event(Kind.IGNORED, kind))
            if record is None:
                return "duplicate revision"
            if kind != "delete":
                db.write(
                    "INSERT OR IGNORE INTO provider_threads VALUES (?,?,?,?,?)",
                    (JITU, mid, parent, mid if not parent else None, kind),
                )
                db.write(
                    """WITH RECURSIVE chain(id,root) AS (
                 SELECT message,root FROM provider_threads WHERE source=? AND (message=? OR message=?) AND root IS NOT NULL
                 UNION SELECT t.message,c.root FROM provider_threads t JOIN chain c ON t.parent=c.id WHERE t.source=? AND t.root IS NULL)
                 UPDATE provider_threads SET root=(SELECT root FROM chain WHERE id=message)
                 WHERE source=? AND root IS NULL AND message IN (SELECT id FROM chain)""",
                    (JITU, mid, parent, JITU, JITU),
                )
            thread = db.one(
                "SELECT root FROM provider_threads WHERE source=? AND message=?",
                (JITU, mid),
            )
            root = thread["root"] if thread else None
            local = now.astimezone(IST)
            age = (now - msg.sent_at).total_seconds()
            if kind == "delete":
                reason = "deletion recorded"
            elif msg.content_protected or msg.sender != JITU:
                reason = "protected or untrusted"
            elif not root:
                reason = "unresolved reply parent"
            elif msg.operation == "new" and db.one(
                "SELECT 1 FROM messages WHERE source=? AND message=? AND id<>?",
                (JITU, mid, record),
            ):
                reason = "prior revision; audit only"
            elif (
                msg.operation != "new"
                or msg.historical
                or msg.recovered
                or not -TELEGRAM_FUTURE_SKEW_SECONDS <= age <= self.cfg.max_age
            ):
                reason = "revision or stale history; audit only"
                previous = (
                    db.one(
                        "SELECT raw FROM messages WHERE source=? AND message=? AND id<? AND operation IN ('new','edit') ORDER BY id DESC LIMIT 1",
                        (JITU, mid, record),
                    )
                    if msg.operation == "edit"
                    else None
                )
                if previous and previous["raw"] == msg.text:
                    reason = "identical edit; audit only"
                elif msg.operation == "edit":
                    if (
                        self.live
                        and root == mid
                        and db.one(
                            "SELECT 1 FROM simulations WHERE source=? AND root=? AND state='ROUTED'",
                            (JITU, root),
                        )
                    ):
                        self.live.manage(root, "cancel", text)
                    db.write(
                        "UPDATE simulations SET state='BLOCKED',reason='edited plan' WHERE source=? AND root=? AND state IN ('WAIT','ARMED')",
                        (JITU, mid),
                    )
            else:
                reason = self.apply(root, mid, text, kind, local, paused)
            db.write(
                "UPDATE messages SET outcome=? WHERE id=?",
                (kind + ": " + reason, record),
            )
        self.refresh()
        return reason

    def context(self, now: datetime, mid: int) -> tuple[str, str] | None:
        """Use only prior same-day, authenticated Jitu index calls or expiry notices."""
        evidence: dict[str, str] = {}
        since = max(
            now - timedelta(minutes=90),
            now.replace(hour=0, minute=0, second=0, microsecond=0),
        )
        for r in self.db.all(
            """SELECT message,raw FROM messages WHERE source=? AND sender=? AND message<?
          AND operation='new' AND julianday(sent_at) BETWEEN julianday(?) AND julianday(?)
          AND outcome NOT LIKE '%audit only%' AND outcome NOT LIKE '%untrusted%' ORDER BY message""",
            (JITU, JITU, mid, since.isoformat(), now.isoformat()),
        ):
            text = normalize(r["raw"])
            if not (
                PLAN.fullmatch(text)
                or TIMED.fullmatch(text)
                or re.match(r"AAJ (?:NIFTY|SENSEX) KI EXPIRY\b", text)
            ):
                continue
            for symbol in re.findall(r"\b(?:NIFTY|SENSEX)\b", text):
                evidence[symbol] = str(r["message"])
        return next(iter(evidence.items())) if len(evidence) == 1 else None

    def completed(
        self,
        root: int,
        earliest: datetime,
        now: datetime,
        stamp: int,
        ltp: Decimal,
        level: Decimal | None,
        *,
        entry: bool = True,
    ) -> Minute | None:
        start = stamp - stamp % 60
        if (
            start < earliest.timestamp()
            or stamp > now.timestamp() + DHAN_FUTURE_SKEW_SECONDS
            or now.timestamp() - stamp > self.cfg.market_trade_age
        ):
            return None
        bar = self.minutes.get(root)
        if bar and stamp < bar.last:
            return None
        if bar and start == bar.start:
            bar.continuous &= stamp - bar.last <= self.cfg.market_trade_age
            bar.last = stamp
            bar.close = ltp
            bar.low = min(bar.low, ltp)
        else:
            self.pending_closes.pop(root, None)
            self.minutes[root] = Minute(start, stamp, stamp, ltp, ltp, ltp)
            if bar and bar.start + 60 == start:
                self.pending_closes[root] = bar
        # Accept skewed samples but wait for both clocks to cross the boundary.
        if now.timestamp() >= start:
            closed = self.pending_closes.pop(root, None)
            if closed:
                accepted = (
                    now.timestamp() - start <= self.cfg.max_age
                    and closed.confirmed(level, entry=entry)
                )
                if self.recorder:
                    self.recorder.jitu_bar(
                        root,
                        now,
                        closed.start,
                        closed.first,
                        closed.last,
                        closed.opening,
                        closed.low,
                        closed.close,
                        closed.continuous,
                        entry,
                        accepted,
                    )
                if accepted:
                    return closed
        return None

    def allocation(self, entry: str, stop: str, lot: int) -> int:
        return size(
            self.db,
            "jitu",
            self.cfg,
            Decimal(entry),
            Decimal(stop),
            lot,
            int(self.db.setting("jitu_fixed", str(self.default))),
        )

    def apply(
        self, root: int, mid: int, text: str, kind: str, now: datetime, paused: bool
    ) -> str:
        db = self.db
        key = (JITU, root)
        if kind == "context":
            return "index context only"
        row = db.one("SELECT * FROM simulations WHERE source=? AND root=?", key)
        if (
            row
            and kind == "cancel"
            and text
            in {
                "INACTIVE THIS",
                "INACTIVE",
                "CANCEL",
                "CANCEL THIS",
                "CANCEL ENTRY",
                "CANCELLED",
                "CANCELED",
            }
        ):
            if row["state"] in {"WAIT", "ARMED"}:
                db.write(
                    "UPDATE simulations SET state='CANCELLED',reason='cancelled' WHERE source=? AND root=?",
                    key,
                )
                return "cancelled"
            if row["state"] == "ROUTED" and self.live:
                return self.live.manage(root, kind, text)
            return "not a pending entry"
        if (
            row
            and row["state"] in {"WAIT", "ARMED"}
            and (
                kind in {"stop", "cancel", "exit", "entry"}
                or (row["state"] == "ARMED" and kind in {"conditional", "activate"})
            )
        ):
            db.write(
                "UPDATE simulations SET state='BLOCKED',reason='pending instructions changed' WHERE source=? AND root=?",
                key,
            )
            return "pending instructions changed"
        if row and row["state"] == "ROUTED" and self.live:
            return (
                self.live.manage(root, kind, text)
                if kind != "cancel"
                else "ambiguous cancellation"
            )
        if row and row["state"] == "OPEN":
            if kind == "breakeven":
                floor = max(Decimal(row["stop"]), Decimal(row["buy"]))
                db.write(
                    "UPDATE simulations SET stop=? WHERE source=? AND root=?",
                    (str(floor), *key),
                )
                book = self.books.get(row["segment"] + ":" + row["security"])
                if book and book.bid <= floor:
                    db.write(
                        "UPDATE simulations SET state='EXIT',reason='breakeven crossed' WHERE source=? AND root=?",
                        key,
                    )
                    if book.bid_qty >= row["units"]:
                        db.write(
                            "UPDATE simulations SET state='CLOSED',sell=?,closed=? WHERE source=? AND root=?",
                            (str(book.bid), now.astimezone(UTC).isoformat(), *key),
                        )
                    return "breakeven crossed"
                return "breakeven applied"
            if kind == "partial" and row["units"] == row["lot"]:
                return "one lot; no partial booking"
            if kind == "exit":
                db.write(
                    "UPDATE simulations SET state='EXIT',reason='explicit exit' WHERE source=? AND root=?",
                    key,
                )
                return "exit requested"
            change = re.fullmatch(rf"(?:TRAIL |MOVE )?SL (?:TO )?{PRICE}", text)
            if (
                change
                and not Decimal(change[1]) % Decimal(row["tick"])
                and Decimal(row["stop"]) < Decimal(change[1])
                and (not row["target"] or Decimal(change[1]) < Decimal(row["target"]))
            ):
                db.write(
                    "UPDATE simulations SET stop=? WHERE source=? AND root=?",
                    (change[1], *key),
                )
                return "stop tightened"
        if kind not in {"entry", "conditional", "activate"}:
            return (
                "unspecified allocation or instruction"
                if kind in {"partial", "stop"}
                else "audit only"
            )
        if paused or db.setting("jitu_enabled", "on") != "on":
            return "admissions paused"
        if not in_session(now):
            return "outside entry session"
        if row:
            if kind != "activate" or row["state"] != "WAIT":
                return "no pending confirmation"
            if not row["stamp"].startswith(now.date().isoformat()):
                return "expired plan"
            if row["reason"] in {"green", "alternative"}:
                return "waiting for green candle"
            if text not in {"ACTIVATE", "ACTIVE", f"ACTIVE IT {row['entry']}"}:
                db.write(
                    "UPDATE simulations SET state='BLOCKED',reason='ambiguous or revised entry' WHERE source=? AND root=?",
                    key,
                )
                return "ambiguous or revised entry"
            if row["reason"] == "above":
                return "waiting for green candle"
            db.write(
                "UPDATE simulations SET state='ARMED',units=?,stamp=?,reason='awaiting book' WHERE source=? AND root=?",
                (
                    self.allocation(row["entry"], row["stop"], row["lot"]),
                    now.isoformat(),
                    *key,
                ),
            )
            return "awaiting book"
        if root != mid:
            return "no eligible root plan"
        plan = PLAN.fullmatch(text)
        timed = TIMED.fullmatch(text)
        assumptions = []
        earliest = now
        if timed:
            symbol, strike, direction, hour, minute, repeat, stop, alternative = (
                timed.groups()
            )
            if repeat and direction != repeat:
                assumptions.append(
                    f"assumed strike {direction} overrides {repeat} side wording"
                )
            if not 9 <= int(hour) <= 15:
                return "invalid candle time"
            after = now.replace(
                hour=int(hour), minute=int(minute), second=0, microsecond=0
            ) + timedelta(minutes=1)
            earliest = max(now, after)
            if earliest.time() >= self.cutoff:
                return "outside confirmation window"
            side = "CE" if direction == "CALL" else "PE"
            expiry = entry = target = None
            conditional = "GREEN"
            rule = "alternative" if alternative and stop else "green"
            assumptions.append(
                f"first full green 1m option LTP from {earliest:%H:%M:%S} IST"
            )
            if stop:
                assumptions.append(
                    f"SL fill minus {stop}"
                    + (
                        "; explicit SL takes priority over candle low"
                        if alternative
                        else ""
                    )
                )
        elif plan:
            symbol, side, strike, expiry, entry, target, stop, conditional = (
                plan.groups()
            )
            rule = "awaiting confirmation" if conditional else "awaiting book"
            if not entry or not stop or (conditional and "REJECTION" in conditional):
                conditional = "GREEN"
                rule = "above"
                assumptions.append(
                    "1m option LTP green close" + (f" above {entry}" if entry else "")
                )
        else:
            return "unsupported or ambiguous plan"
        if not stop:
            assumptions.append("assumed SL at confirmation low")
        if not target:
            assumptions.append("Model C: trail completed 1m closes by 2R from +2R")
        try:
            explicit = date.fromisoformat(expiry) if expiry else None
        except ValueError:
            return "invalid expiry"
        assumed = explicit is None
        if not symbol:
            matches = []
            for name, chain in (("NIFTY", self.nifty), ("SENSEX", self.sensex)):
                if chain:
                    front = explicit or eligible_expiry(chain, now.date(), now=now)
                    if front and chain.resolve(
                        front, Decimal(strike), side, now.date()
                    ):
                        matches.append(name)
            context = self.context(now, mid)
            if context and context[0] in matches:
                symbol, source = context
                assumptions.append(f"assumed {symbol} from #{source} and master")
            elif len(matches) == 1:
                symbol = matches[0]
                assumptions.append(f"assumed {symbol} from strike and master")
            else:
                return (
                    "ambiguous underlying"
                    if matches
                    else "contract absent from verified master"
                )
        index = self.nifty if symbol == "NIFTY" else self.sensex
        day = explicit or (
            eligible_expiry(index, now.date(), now=now) if index else None
        )
        if day is None:
            return "no eligible expiry in verified master"
        contract = (
            index.resolve(day, Decimal(strike), side, now.date()) if index else None
        )
        if not contract:
            return "contract absent from verified master"
        if (
            (stop and Decimal(stop) <= 0)
            or (entry and stop and Decimal(stop) >= Decimal(entry))
            or (entry and target and Decimal(entry) >= Decimal(target))
            or any(Decimal(v) % contract.tick for v in (stop, entry, target) if v)
        ):
            return "invalid stop, entry or target"
        state = "WAIT" if conditional else "ARMED"
        reason = "awaiting confirmation" if conditional else "awaiting book"
        db.write(
            """INSERT INTO simulations(source,root,account,label,segment,security,lot,entry,stop,target,state,reason,stamp,expiry,tick,units)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                *key,
                self.cfg.native_live_account,
                f"{symbol} {strike} {side}",
                "NSE_FNO" if symbol == "NIFTY" else "BSE_FNO",
                contract.security_id,
                contract.lot,
                entry,
                stop,
                target,
                state,
                rule,
                earliest.isoformat(),
                day.isoformat(),
                str(contract.tick),
                self.allocation(entry, stop, contract.lot)
                if entry and stop and not conditional
                else None,
            ),
        )
        # Keep provenance on the original message after the simulation changes state.
        if assumed:
            assumptions.insert(0, f"assumed nearest {symbol} expiry {day.isoformat()}")
        return reason + (" (" + "; ".join(assumptions) + ")" if assumptions else "")

    def tick(
        self,
        segment: str,
        security: str,
        q: Quote,
        now: datetime,
        paused: bool,
        trade_time: int | None = None,
    ) -> None:
        key = segment + ":" + security
        now = now.astimezone(UTC)
        self.books.put(key, q)
        if self.recorder:
            self.recorder.jitu_quote(
                segment, security, now, q, trade_time, self.books.get(key) is q
            )
        if not self.books.get(key):
            return
        local = now.astimezone(IST)
        db = self.db
        stamp = trade_time if trade_time is not None else int(now.timestamp())
        ask, bid = q.ask_qty, q.bid_qty
        with db.db:
            for r in db.all(
                "SELECT * FROM simulations WHERE segment=? AND security=? AND (state IN ('ARMED','OPEN','EXIT','ROUTED') OR (state='WAIT' AND reason IN ('green','alternative','above'))) ORDER BY root",
                (segment, security),
            ):
                root = r["root"]
                if r["state"] == "ROUTED" and self.live:
                    self.live.on_quote(r, q, now, stamp)
                    continue
                if r["stamp"][:10] != local.date().isoformat():
                    db.write(
                        "UPDATE simulations SET state='UNRESOLVED',reason='session ended without exit evidence' WHERE root=?",
                        (root,),
                    )
                    continue
                stop = Decimal(r["stop"] or 0)
                if r["state"] in {"WAIT", "ARMED"}:
                    if self.delivery_pending:
                        continue
                    candle = r["state"] == "WAIT"
                    since = datetime.fromisoformat(r["stamp"])
                    if candle:
                        if not q.ltp or not q.ltp.is_finite() or q.ltp <= 0:
                            continue
                        bar = self.completed(
                            root,
                            since,
                            now,
                            stamp,
                            q.ltp,
                            Decimal(r["entry"]) if r["entry"] else None,
                        )
                        if bar is None:
                            continue
                        evidence = f" | confirmed {datetime.fromtimestamp(bar.start, IST):%H:%M} IST O={bar.opening} L={bar.low} C={bar.close} ask={q.ask}"
                        db.write(
                            "UPDATE messages SET outcome=outcome||? WHERE source=? AND message=? AND operation='new'",
                            (evidence, JITU, root),
                        )
                        if not r["stop"]:
                            stop = bar.low
                        elif r["reason"] in {"green", "alternative"}:
                            stop = q.ask - stop
                        db.write(
                            "UPDATE simulations SET entry=? WHERE source=? AND root=?",
                            (str(bar.close), JITU, root),
                        )
                    if (
                        paused
                        or db.setting("jitu_enabled", "on") != "on"
                        or not in_session(local)
                        or local.time() >= self.cutoff
                        or (
                            not candle
                            and (now - since).total_seconds() > self.cfg.max_age
                        )
                    ):
                        db.write(
                            "UPDATE simulations SET state='BLOCKED',reason='expired or paused' WHERE root=?",
                            (root,),
                        )
                        continue
                    if stop <= 0 or q.bid <= stop or stop % Decimal(r["tick"]):
                        db.write(
                            "UPDATE simulations SET state='BLOCKED',reason='stop crossed' WHERE root=?",
                            (root,),
                        )
                        continue
                    if not candle and q.ask > Decimal(r["entry"]):
                        continue
                    if (
                        r["target"] and q.ask >= Decimal(r["target"])
                    ) or q.ask % Decimal(r["tick"]):
                        db.write(
                            "UPDATE simulations SET state='BLOCKED',reason='invalid ask or target already reached' WHERE root=?",
                            (root,),
                        )
                        continue
                    # Fixed instructions retain the quantity captured at admission.
                    # Funded entries compete for the remaining allocation at fill time.
                    units = (
                        self.allocation(str(q.ask), str(stop), r["lot"])
                        if candle or db.setting("jitu_style") == "capital"
                        else r["units"]
                    )
                    if (
                        segment == "NSE_FNO"
                        and self.live
                        and self.live.enabled()
                        and db.setting("jitu_style") == "capital"
                    ):
                        # LIVE account allocation is checked in TALOS with real available funds.
                        units = r["lot"]
                    if not 0 < units <= MAX_ORDER_UNITS or ask < units:
                        db.write(
                            "UPDATE simulations SET state=?,reason='insufficient capital or ask depth' WHERE root=?",
                            ("BLOCKED" if candle else "ARMED", root),
                        )
                        continue
                    if (
                        not candle
                        and not r["target"]
                        and q.ltp
                        and q.ltp.is_finite()
                        and q.ltp > 0
                    ):
                        self.completed(
                            root,
                            now.replace(second=0, microsecond=0),
                            now,
                            stamp,
                            q.ltp,
                            None,
                            entry=False,
                        )
                    if segment == "NSE_FNO" and self.live and self.live.enabled():
                        self.live.admit(r, q, stop, now)
                        continue
                    ask -= units
                    db.write(
                        "UPDATE simulations SET state='OPEN',units=?,buy=?,opened=?,stop=?,reason=? WHERE root=?",
                        (
                            units,
                            str(q.ask),
                            now.isoformat(),
                            str(stop),
                            "" if r["target"] else f"Trail by {q.ask - stop}",
                            root,
                        ),
                    )
                else:
                    if (
                        r["state"] == "OPEN"
                        and not r["target"]
                        and r["reason"].startswith("Trail by ")
                        and q.ltp
                        and q.ltp.is_finite()
                        and q.ltp > 0
                    ):
                        risk = Decimal(r["reason"].removeprefix("Trail by "))
                        bar = self.completed(
                            root,
                            datetime.fromisoformat(r["opened"]).replace(
                                second=0, microsecond=0
                            ),
                            now,
                            stamp,
                            q.ltp,
                            None,
                            entry=False,
                        )
                        candidate = (
                            bar.model_c(Decimal(r["buy"]), risk) if bar else None
                        )
                        if candidate is not None:
                            if candidate > stop and not candidate % Decimal(r["tick"]):
                                stop = candidate
                                db.write(
                                    "UPDATE simulations SET stop=? WHERE source=? AND root=?",
                                    (str(stop), JITU, root),
                                )
                    reason = (
                        r["reason"]
                        if r["state"] == "EXIT"
                        else (
                            "intraday square-off"
                            if local.time() >= self.cutoff
                            else "SL"
                            if q.bid <= stop
                            else "Target"
                            if r["target"] and q.bid >= Decimal(r["target"])
                            else ""
                        )
                    )
                    if not reason:
                        continue
                    if bid < r["units"]:
                        db.write(
                            "UPDATE simulations SET state='EXIT',reason=? WHERE root=?",
                            (reason, root),
                        )
                        continue
                    bid -= r["units"]
                    db.write(
                        "UPDATE simulations SET state='CLOSED',reason=?,sell=?,closed=? WHERE root=?",
                        (reason, str(q.bid), now.isoformat(), root),
                    )
        self.refresh()


def in_session(now: datetime) -> bool:
    start = trading_open(now.date(), now=now)
    return bool(start and start <= now.time() < time(15, 10))


def size(
    db: Ledger,
    key: str,
    cfg: Settings,
    price: Decimal,
    stop: Decimal,
    lot: int,
    fixed: int,
    exclude: str = "",
) -> int:
    if db.setting(key + "_style") != "capital":
        return fixed * lot
    lots, _ = order_lots(
        db.available_allocation(key, "SHADOW", exclude) - cfg.shadow.estimated_fee,
        price,
        stop,
        lot,
        fixed,
        cfg,
        dynamic=True,
    )
    return lots * lot
