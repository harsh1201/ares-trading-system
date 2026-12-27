"""Provider identity and isolated, journal-only Jitu simulation. No broker interface."""

import re
import tomllib
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from decimal import Decimal
from pathlib import Path

from ares.config import ROOT, Settings
from ares.instruments import Instruments
from ares.ledger import MAX_ORDER_UNITS, Ledger
from ares.market_data import Quotes
from ares.models import IST, TELEGRAM_FUTURE_SKEW_SECONDS, Event, Kind, Message, Quote
from ares.talos import order_lots
from ares.trading_calendar import eligible_expiry, trading_open

JITU = -1003833055686


@dataclass(frozen=True)
class Provider:
    name: str
    parser: str
    shadow_only: bool
    lots: int


def registry(cfg: Settings) -> dict[int, Provider]:
    result = {
        s: Provider("Spanquant", p, False, cfg.fixed_lots)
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
            and row["title"] == "Trade With Jitu"
            and type(row["lots"]) is int
            and 1 <= row["lots"] <= 100
        ):
            result[JITU] = Provider(row["title"], "jitu", True, row["lots"])
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return result


def classify(text: str) -> str:
    if re.search(r"\b(VIP|JOIN|ACCOUNT OPEN|HTTPS?)\b", text):
        return "information"
    if re.search(r"\bINACTIVE\b|\bCANCEL\b", text):
        return "cancel"
    if re.search(r"\bBUY\b.*\b(CE|PE|CALL|PUT)\b", text):
        return (
            "conditional" if re.search("REJECTION|CANDLE|WAIT|ABOVE", text) else "entry"
        )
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


PRICE = r"(\d{1,6}(?:\.\d{1,2})?)"
PLAN = re.compile(
    rf"(?:F&O INTRADAY )?BUY (NIFTY|SENSEX) (CE|PE) (\d{{4,6}})(?: EXPIRY:? (\d{{4}}-\d{{2}}-\d{{2}}))? ENTRY:? {PRICE} TARGET:? {PRICE} (?:STOP LOSS|SL):? {PRICE}( (?:RATIONALE: )?REJECTION| WAIT)?"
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
    if not 1 <= int(value) <= (100 if style == "fixed" else 999999999):
        return "invalid provider size"
    with db.db:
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
        self.books = Quotes(cfg.quote_age, 128)
        self.wanted: set[tuple[str, str]] = set()
        self.default = registry(cfg).get(JITU, Provider("", "", True, 1)).lots
        if master:
            try:
                self.sensex = Instruments.load(master, sensex=True)
            except (OSError, ValueError, ArithmeticError):
                pass
        with db.db:
            db.write(
                "UPDATE simulations SET state='BLOCKED',reason='restart before fill' WHERE state='ARMED'"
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
                    local.time() >= time(15, 10),
                    now.isoformat(),
                    self.cfg.max_age,
                ),
            )
        self.refresh()

    def refresh(self) -> None:
        self.pending = bool(
            self.db.one(
                "SELECT 1 FROM simulations WHERE state IN ('WAIT','ARMED') LIMIT 1"
            )
        )
        self.wanted = {
            (r["segment"], r["security"])
            for r in self.db.all(
                "SELECT segment,security FROM simulations WHERE state IN ('ARMED','OPEN','EXIT')"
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
                if msg.operation == "edit":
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
        row = db.one("SELECT * FROM simulations WHERE source=? AND root=?", key)
        if (
            row
            and kind == "cancel"
            and text in {"INACTIVE THIS", "CANCEL", "CANCEL ENTRY"}
        ):
            if row["state"] in {"WAIT", "ARMED"}:
                db.write(
                    "UPDATE simulations SET state='CANCELLED',reason='cancelled' WHERE source=? AND root=?",
                    key,
                )
                return "cancelled"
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
        if row and row["state"] == "OPEN":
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
                and Decimal(row["stop"]) < Decimal(change[1]) < Decimal(row["target"])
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
            if text not in {"ACTIVATE", "ACTIVE", f"ACTIVE IT {row['entry']}"}:
                db.write(
                    "UPDATE simulations SET state='BLOCKED',reason='ambiguous or revised entry' WHERE source=? AND root=?",
                    key,
                )
                return "ambiguous or revised entry"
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
        if not plan:
            missing = [
                label
                for label, pattern in (
                    ("underlying", "NIFTY|SENSEX"),
                    ("expiry", r"EXPIRY:? \d{4}-\d{2}-\d{2}"),
                    ("entry", r"ENTRY:? \d"),
                    ("target", r"TARGET:? \d"),
                    ("absolute SL", r"(SL|STOP LOSS):? \d"),
                    ("candle timeframe", r"\d+ MIN"),
                )
                if not re.search(pattern, text)
                and (label != "candle timeframe" or "CANDLE" in text)
            ]
            return (
                "missing " + ", ".join(missing)
                if missing
                else "unsupported or ambiguous plan"
            )
        symbol, side, strike, expiry, entry, target, stop, conditional = plan.groups()
        index = self.nifty if symbol == "NIFTY" else self.sensex
        assumed = expiry is None
        if assumed:
            nearest = eligible_expiry(index, now.date(), now=now) if index else None
            if nearest is None:
                return "no eligible expiry in verified master"
            day = nearest
        else:
            try:
                day = date.fromisoformat(expiry)
            except ValueError:
                return "invalid expiry"
        contract = (
            index.resolve(day, Decimal(strike), side, now.date()) if index else None
        )
        if not contract:
            return "contract absent from verified master"
        if not Decimal(0) < Decimal(stop) < Decimal(entry) < Decimal(target) or any(
            Decimal(v) % contract.tick for v in (stop, entry, target)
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
                reason,
                now.isoformat(),
                day.isoformat(),
                str(contract.tick),
                self.allocation(entry, stop, contract.lot) if not conditional else None,
            ),
        )
        # Keep provenance on the original message after the simulation changes state.
        if assumed:
            return f"{reason} (assumed nearest {symbol} expiry {day.isoformat()})"
        return reason

    def tick(
        self, segment: str, security: str, q: Quote, now: datetime, paused: bool
    ) -> None:
        key = segment + ":" + security
        now = now.astimezone(UTC)
        self.books.put(key, q)
        if not self.books.get(key):
            return
        local = now.astimezone(IST)
        db = self.db
        ask, bid = q.ask_qty, q.bid_qty
        with db.db:
            for r in db.all(
                "SELECT * FROM simulations WHERE segment=? AND security=? AND state IN ('ARMED','OPEN','EXIT') ORDER BY root",
                (segment, security),
            ):
                root = r["root"]
                if r["stamp"][:10] != local.date().isoformat():
                    db.write(
                        "UPDATE simulations SET state='UNRESOLVED',reason='session ended without exit evidence' WHERE root=?",
                        (root,),
                    )
                    continue
                stop = Decimal(r["stop"])
                if r["state"] == "ARMED":
                    if (
                        paused
                        or db.setting("jitu_enabled", "on") != "on"
                        or not in_session(local)
                        or (now - datetime.fromisoformat(r["stamp"])).total_seconds()
                        > self.cfg.max_age
                    ):
                        db.write(
                            "UPDATE simulations SET state='BLOCKED',reason='expired or paused' WHERE root=?",
                            (root,),
                        )
                        continue
                    if q.bid <= stop:
                        db.write(
                            "UPDATE simulations SET state='BLOCKED',reason='stop crossed' WHERE root=?",
                            (root,),
                        )
                        continue
                    if q.ask > Decimal(r["entry"]):
                        continue
                    units = r["units"]
                    if not 0 < units <= MAX_ORDER_UNITS or ask < units:
                        db.write(
                            "UPDATE simulations SET reason='insufficient capital or ask depth' WHERE root=?",
                            (root,),
                        )
                        continue
                    ask -= units
                    db.write(
                        "UPDATE simulations SET state='OPEN',units=?,buy=?,opened=?,reason='' WHERE root=?",
                        (units, str(q.ask), now.isoformat(), root),
                    )
                else:
                    reason = r["reason"] or (
                        "SL"
                        if q.bid <= stop
                        else "Target"
                        if q.bid >= Decimal(r["target"])
                        else ""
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
) -> int:
    if db.setting(key + "_style") != "capital":
        return fixed * lot
    lots, _ = order_lots(
        Decimal(db.setting(key + "_capital", "0")),
        price,
        stop,
        lot,
        fixed,
        cfg,
        dynamic=True,
    )
    return lots * lot
