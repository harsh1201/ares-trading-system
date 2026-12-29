"""SQLite ownership, immutable ingress, order intents, and operator commands."""

import hashlib
import hmac
import json
import sqlite3
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from time import time
from uuid import uuid4

from ares import models
from ares.models import Event, Message, Quote, Side, elapsed_ms

SCHEMA = """
CREATE TABLE IF NOT EXISTS provider_threads(
 source INTEGER, message INTEGER, parent INTEGER, root INTEGER, category TEXT NOT NULL,
 PRIMARY KEY(source,message)
);
CREATE TABLE IF NOT EXISTS simulations(
 source INTEGER, root INTEGER, account TEXT NOT NULL, label TEXT, segment TEXT, security TEXT,
 lot INTEGER, entry TEXT, stop TEXT, target TEXT, state TEXT, reason TEXT,
 stamp TEXT, units INTEGER, tick TEXT, buy TEXT, sell TEXT, opened TEXT, closed TEXT, expiry TEXT,
 PRIMARY KEY(source,root)
);
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY, source INTEGER NOT NULL, message INTEGER NOT NULL,
    revision TEXT NOT NULL, operation TEXT NOT NULL, sender INTEGER, raw TEXT NOT NULL,
    sent_at TEXT NOT NULL, observed_at TEXT NOT NULL, event TEXT NOT NULL,
    outcome TEXT NOT NULL, trade TEXT REFERENCES trades(id),
    UNIQUE(source, message, revision)
);
CREATE TABLE IF NOT EXISTS trades (
    id TEXT PRIMARY KEY, source INTEGER NOT NULL, message INTEGER NOT NULL,
    signal TEXT, strategy TEXT NOT NULL, bias TEXT NOT NULL, day TEXT NOT NULL,
    security TEXT NOT NULL, expiry TEXT NOT NULL, lot INTEGER NOT NULL, tick TEXT NOT NULL,
    mode TEXT NOT NULL, product TEXT NOT NULL, requested INTEGER NOT NULL,
    buffer_ticks INTEGER NOT NULL, fee TEXT NOT NULL, opened_at TEXT NOT NULL,
    close_all INTEGER NOT NULL DEFAULT 0, exit_target INTEGER NOT NULL DEFAULT 0,
    exit_block INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'ENTRY',
    note TEXT NOT NULL DEFAULT '', last_stop TEXT,
    option_sl TEXT, option_t1 TEXT, exit_trigger TEXT,
    normal_order INTEGER NOT NULL DEFAULT 0,
    option_t2 TEXT, t1_quantity INTEGER, runner_stop TEXT,
    exit_retry_at TEXT, exit_retries INTEGER NOT NULL DEFAULT 0, unprotected_since TEXT,
    t1_attempts INTEGER NOT NULL DEFAULT 0, exit_floor TEXT,
    UNIQUE(source, message), UNIQUE(source, signal, day)
);
CREATE INDEX IF NOT EXISTS trades_state ON trades(state);
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY, trade TEXT NOT NULL REFERENCES trades(id), side TEXT NOT NULL,
    quantity INTEGER NOT NULL, price TEXT, status TEXT NOT NULL DEFAULT 'PREPARED',
    broker_id TEXT UNIQUE, broker_status TEXT, cancel_sent INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', trigger_price TEXT,
    t1_tranche INTEGER NOT NULL DEFAULT 0, cancel_requested_at TEXT,
    sent_at TEXT, day_exit INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS orders_trade_side ON orders(trade, side);
CREATE TABLE IF NOT EXISTS fills (
    order_id TEXT NOT NULL REFERENCES orders(id), fill_id TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK(quantity > 0), price TEXT NOT NULL, observed_at TEXT NOT NULL,
    PRIMARY KEY(order_id, fill_id)
);
CREATE TABLE IF NOT EXISTS fill_exchange_times (
    order_id TEXT NOT NULL, fill_id TEXT NOT NULL, exchange_at TEXT NOT NULL,
    PRIMARY KEY(order_id, fill_id),
    FOREIGN KEY(order_id, fill_id) REFERENCES fills(order_id, fill_id)
);
CREATE TABLE IF NOT EXISTS status (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS commands (
    id TEXT PRIMARY KEY, action TEXT NOT NULL, created REAL NOT NULL,
    proof TEXT NOT NULL, result TEXT
);
CREATE TABLE IF NOT EXISTS latency (
    id INTEGER PRIMARY KEY, stage TEXT NOT NULL, mode TEXT NOT NULL, ms REAL NOT NULL,
    observed_at TEXT
);
CREATE INDEX IF NOT EXISTS latency_stage ON latency(stage, mode, id);
CREATE TABLE IF NOT EXISTS market_marks (
    security TEXT PRIMARY KEY, bid TEXT NOT NULL, observed_at TEXT NOT NULL
);
CREATE VIEW IF NOT EXISTS ownership AS
SELECT t.*,
    COALESCE(b.qty, 0) AS bought, COALESCE(s.qty, 0) AS sold,
    COALESCE(b.qty, 0) - COALESCE(s.qty, 0) AS remaining,
    b.average AS avg_buy, s.average AS avg_sell,
    COALESCE(b.fees, 0) + COALESCE(s.fees, 0) AS estimated_fees
FROM trades t
LEFT JOIN (
    SELECT o.trade, sum(f.quantity) qty,
        sum(f.quantity * CAST(f.price AS REAL)) / sum(f.quantity) average,
        count(DISTINCT o.id) * CAST(t.fee AS REAL) fees
    FROM orders o JOIN fills f ON f.order_id = o.id JOIN trades t ON t.id = o.trade
    WHERE o.side = 'BUY' GROUP BY o.trade
) b ON b.trade = t.id
LEFT JOIN (
    SELECT o.trade, sum(f.quantity) qty,
        sum(f.quantity * CAST(f.price AS REAL)) / sum(f.quantity) average,
        count(DISTINCT o.id) * CAST(t.fee AS REAL) fees
    FROM orders o JOIN fills f ON f.order_id = o.id JOIN trades t ON t.id = o.trade
    WHERE o.side = 'SELL' GROUP BY o.trade
) s ON s.trade = t.id;
"""

PENDING = "('PREPARED','SENDING','OPEN','UNCERTAIN')"
ACTIVE = "('ENTRY','OPEN','EXIT')"
# Keep runtime lot requests within a signed integer bound after quantity conversion.
MAX_ORDER_UNITS = 2**31 - 1


def lot_override(value: str, fallback: int) -> int:
    if len(value) <= 10 and value.isascii() and value.isdecimal():
        lots = int(value)
        if 1 <= lots <= MAX_ORDER_UNITS:
            return lots
    return fallback


def utc() -> str:
    return datetime.now(UTC).isoformat()


def connect_db(path: Path, *, read_only: bool = False) -> sqlite3.Connection:
    if read_only:
        db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(path, timeout=0.1)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA secure_delete=ON")
    db.row_factory = sqlite3.Row
    return db


class Ledger:
    def __init__(self, path: Path, *, retain_revisions: bool = False):
        self.retain_revisions = retain_revisions
        self.db = connect_db(path)
        self.db.executescript(SCHEMA)
        if "erase_at" not in {
            row["name"] for row in self.all("PRAGMA table_info(messages)")
        }:
            self.write("ALTER TABLE messages ADD COLUMN erase_at TEXT")
        self.write(
            "CREATE INDEX IF NOT EXISTS message_expiry ON messages(erase_at) WHERE erase_at IS NOT NULL"
        )
        if "observed_at" not in {
            row["name"] for row in self.all("PRAGMA table_info(latency)")
        }:
            self.write("ALTER TABLE latency ADD COLUMN observed_at TEXT")
        trade_columns = {row["name"] for row in self.all("PRAGMA table_info(trades)")}
        for column in ("account_scope", "sizing", "runner_peak", "trail_floor"):
            if column not in trade_columns:
                self.write(
                    f"ALTER TABLE trades ADD COLUMN {column} TEXT NOT NULL DEFAULT ''"
                )
        guard = f"NEW.source={models.JITU}"
        if models.JITU_LIVE_AUTHORIZED:
            guard += " AND (NEW.requested<>NEW.lot OR NEW.product<>'INTRADAY' OR NEW.account_scope='' OR NEW.normal_order<>1 OR NEW.parity<>1)"
        trigger = f"""
          CREATE TRIGGER cross_provider BEFORE INSERT ON trades
          WHEN NEW.mode='LIVE' AND ({guard} OR EXISTS(
            SELECT 1 FROM trades t WHERE t.mode='LIVE' AND t.security=NEW.security
            AND t.product=NEW.product AND t.source<>NEW.source
            AND (t.account_scope=NEW.account_scope OR t.account_scope='' OR NEW.account_scope='')
            AND (t.state IN ('ENTRY','OPEN','EXIT') OR EXISTS(
             SELECT 1 FROM orders o WHERE o.trade=t.id AND o.status IN ('PREPARED','SENDING','OPEN','UNCERTAIN')
            )))) BEGIN SELECT RAISE(ABORT,'provider ownership conflict'); END""".strip()
        previous = self.one(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='cross_provider'"
        )
        if not previous or previous["sql"] != trigger:
            with self.db:
                self.write("BEGIN IMMEDIATE")
                self.write("DROP TRIGGER IF EXISTS cross_provider")
                self.write(trigger)
        for column in (
            "option_sl",
            "option_t1",
            "exit_trigger",
            "option_t2",
            "runner_stop",
            "exit_retry_at",
            "exit_floor",
            "unprotected_since",
        ):
            if column not in trade_columns:
                self.write(f"ALTER TABLE trades ADD COLUMN {column} TEXT")
        if "normal_order" not in trade_columns:
            self.write(
                "ALTER TABLE trades ADD COLUMN normal_order INTEGER NOT NULL DEFAULT 0"
            )
        if "t1_quantity" not in trade_columns:
            self.write("ALTER TABLE trades ADD COLUMN t1_quantity INTEGER")
        if "exit_retries" not in trade_columns:
            self.write(
                "ALTER TABLE trades ADD COLUMN exit_retries INTEGER NOT NULL DEFAULT 0"
            )
        if "t1_attempts" not in trade_columns:
            self.write(
                "ALTER TABLE trades ADD COLUMN t1_attempts INTEGER NOT NULL DEFAULT 0"
            )
        order_columns = {row["name"] for row in self.all("PRAGMA table_info(orders)")}
        if "cancel_requested_at" not in order_columns:
            self.write("ALTER TABLE orders ADD COLUMN cancel_requested_at TEXT")
        if "sent_at" not in order_columns:
            self.write("ALTER TABLE orders ADD COLUMN sent_at TEXT")
        if "day_exit" not in order_columns:
            self.write(
                "ALTER TABLE orders ADD COLUMN day_exit INTEGER NOT NULL DEFAULT 0"
            )
        if "trigger_price" not in order_columns:
            self.write("ALTER TABLE orders ADD COLUMN trigger_price TEXT")
        if "t1_tranche" not in order_columns:
            self.write(
                "ALTER TABLE orders ADD COLUMN t1_tranche INTEGER NOT NULL DEFAULT 0"
            )
        self.write("CREATE INDEX IF NOT EXISTS latency_session ON latency(observed_at)")
        self.migrate_parity()

    def migrate_parity(self) -> None:
        """Install the two order slots and durable native execution state."""
        columns = {
            "trades": {
                "parity": "INTEGER NOT NULL DEFAULT 0",
                "entry_anchor": "TEXT",
                "entry_ceiling": "TEXT",
                "initial_lots": "INTEGER",
                "t1_handled": "INTEGER NOT NULL DEFAULT 0",
                "highest_milestone": "INTEGER NOT NULL DEFAULT 0",
                "atr_active": "INTEGER NOT NULL DEFAULT 0",
                "locked_option_sl": "TEXT",
                "protection_mode": "TEXT",
                "milestone_at": "TEXT",
                "atr_at": "TEXT",
                "stop_target": "TEXT",
                "hold_t1": "INTEGER NOT NULL DEFAULT 0",
                "exit_units": "INTEGER NOT NULL DEFAULT 0",
                "exit_kind": "TEXT",
                "exit_started": "TEXT",
                "exit_attempt": "INTEGER NOT NULL DEFAULT 0",
                "exit_price": "TEXT",
                "sl_failures": "INTEGER NOT NULL DEFAULT 0",
                "manual_stop": "TEXT",
            },
            "orders": {
                "pending_quantity": "INTEGER",
                "pending_price": "TEXT",
                "pending_trigger": "TEXT",
                "modify_count": "INTEGER NOT NULL DEFAULT 0",
                "first_stop_price": "TEXT",
                "rejected_quantity": "INTEGER",
                "rejected_trigger": "TEXT",
                "rejected_retry_at": "TEXT",
                "rejected_retry_used": "INTEGER NOT NULL DEFAULT 0",
            },
        }
        with self.db:
            self.write("BEGIN IMMEDIATE")
            for table, additions in columns.items():
                present = {
                    row["name"] for row in self.all(f"PRAGMA table_info({table})")
                }
                for name, definition in additions.items():
                    if name not in present:
                        self.write(
                            f"ALTER TABLE {table} ADD COLUMN {name} {definition}"
                        )
            for name, test in (("regular", "IS NULL"), ("stop", "IS NOT NULL")):
                self.write(
                    f"CREATE UNIQUE INDEX IF NOT EXISTS one_pending_{name}_order "
                    f"ON orders(trade) WHERE status IN {PENDING} AND trigger_price {test}"
                )
            self.write("DROP INDEX IF EXISTS one_pending_order")

    def write(self, statement: str, values: tuple = ()) -> sqlite3.Cursor:
        return self.db.execute(statement, values)

    def one(self, statement: str, values: tuple = ()) -> sqlite3.Row | None:
        return self.write(statement, values).fetchone()

    def all(self, statement: str, values: tuple = ()) -> list[sqlite3.Row]:
        return self.write(statement, values).fetchall()

    def status(self, key: str, value: str) -> None:
        with self.db:
            self.write(
                "INSERT INTO status VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )

    def available_allocation(self, key: str, mode: str, exclude: str = "") -> Decimal:
        """Provider premium budget, net of open cost and reserved unfilled BUYs."""
        free = Decimal(self.setting(key + "_capital", "0"))
        if key == "jitu" and mode == "SHADOW":
            for r in self.all(
                "SELECT units,buy FROM simulations WHERE source=? AND state IN ('OPEN','EXIT','UNRESOLVED')",
                (models.JITU,),
            ):
                if not r["buy"]:
                    return Decimal(0)
                free -= r["units"] * Decimal(r["buy"])
            return max(Decimal(0), free)
        for r in self.all(
            f"""SELECT t.id,t.remaining,t.avg_buy,t.entry_ceiling,t.requested,t.bought,t.fee,
            o.id AS pending,o.price,o.quantity,
            (SELECT coalesce(sum(quantity),0) FROM fills WHERE order_id=o.id) filled
            FROM ownership t LEFT JOIN orders o ON o.trade=t.id AND o.side='BUY' AND o.status IN {PENDING}
            WHERE t.mode=? AND (t.source=?)=? AND t.id<>? AND (t.remaining>0 OR o.id IS NOT NULL)""",
            (mode, models.JITU, int(key == "jitu"), exclude),
        ):
            free -= r["remaining"] * Decimal(str(r["avg_buy"] or 0)) + Decimal(r["fee"])
            if r["pending"]:
                bound = r["entry_ceiling"] or r["price"]
                if not bound:
                    # Unsized PREPARED intents have no permission to dispatch yet.
                    continue
                free -= max(
                    0,
                    (r["requested"] - r["bought"])
                    if r["entry_ceiling"]
                    else r["quantity"] - r["filled"],
                ) * Decimal(bound)
        return max(Decimal(0), free)

    def setting(self, key: str, default: str = "") -> str:
        row = self.one("SELECT value FROM status WHERE key=?", (key,))
        return row["value"] if row else default

    def message(self, msg: Message, parsed: Event) -> int | None:
        cursor = self.write(
            """INSERT INTO messages(source,message,revision,operation,sender,raw,sent_at,observed_at,
                   event,outcome,erase_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(source,message,revision) DO NOTHING""",
            (
                msg.source,
                msg.message_id,
                msg.revision,
                msg.operation,
                msg.sender,
                "" if msg.content_protected else msg.text,
                msg.sent_at.isoformat(),
                msg.observed_at.isoformat(),
                json.dumps(asdict(parsed), default=str, ensure_ascii=False),
                parsed.kind,
                msg.erase_at.isoformat()
                if msg.erase_at and not self.retain_revisions
                else None,
            ),
        )
        return cursor.lastrowid if cursor.rowcount else None

    def redact_message(self, source: int, message: int) -> None:
        if self.retain_revisions:
            return
        with self.db:
            self.write(
                "UPDATE messages SET raw='',event='{}',erase_at=NULL WHERE source=? AND message=?",
                (source, message),
            )

    def redact_expired(self) -> None:
        if self.retain_revisions:
            return
        with self.db:
            self.write(
                "UPDATE messages SET raw='',event='{}',erase_at=NULL WHERE erase_at<=?",
                (utc(),),
            )

    def intent(
        self,
        trade: str,
        side: Side,
        quantity: int,
        trigger: str | None = None,
        *,
        t1_tranche: bool = False,
    ) -> str:
        key = "ares" + uuid4().hex[:20]
        self.write(
            "INSERT INTO orders(id,trade,side,quantity,created_at,trigger_price,t1_tranche) VALUES (?,?,?,?,?,?,?)",
            (key, trade, side, quantity, utc(), trigger, int(t1_tranche)),
        )
        return key

    def latency(self, stage: str, mode: str, ms: float) -> None:
        if ms >= 0:
            self.write(
                "INSERT INTO latency(stage,mode,ms,observed_at) VALUES (?,?,?,?)",
                (stage, mode, ms, utc()),
            )

    def replace_market_marks(self, quotes: dict[str, Quote]) -> None:
        now = datetime.now(UTC)
        with self.db:
            self.write("DELETE FROM market_marks")
            self.db.executemany(
                "INSERT INTO market_marks(security,bid,observed_at) VALUES (?,?,?)",
                (
                    (
                        security,
                        str(quote.bid),
                        (
                            now
                            - timedelta(
                                milliseconds=max(0, elapsed_ms(quote.received_ns))
                            )
                        ).isoformat(),
                    )
                    for security, quote in quotes.items()
                ),
            )

    def active(self) -> list[sqlite3.Row]:
        return self.all(
            f"""SELECT o.*, tr.mode, tr.security, tr.product, tr.close_all, tr.normal_order
                FROM orders o JOIN trades tr ON tr.id=o.trade WHERE o.status IN {PENDING}
                ORDER BY (o.side='BUY' AND tr.close_all=0), o.rowid"""
        )

    def trade(self, key: str) -> sqlite3.Row:
        row = self.one(
            """WITH totals AS (
                   SELECT o.side, sum(f.quantity) AS qty,
                          sum(f.quantity * CAST(f.price AS REAL)) / sum(f.quantity) AS average
                   FROM orders o JOIN fills f ON f.order_id=o.id WHERE o.trade=? GROUP BY o.side
               )
               SELECT t.*, COALESCE(b.qty,0) AS bought, COALESCE(s.qty,0) AS sold,
                      COALESCE(b.qty,0)-COALESCE(s.qty,0) AS remaining,
                      b.average AS avg_buy, s.average AS avg_sell
               FROM trades t LEFT JOIN totals b ON b.side='BUY'
               LEFT JOIN totals s ON s.side='SELL' WHERE t.id=?""",
            (key, key),
        )
        if row is None:
            raise LookupError("trade missing from ledger")
        return row

    def finalize(self, key: str) -> None:
        row = self.trade(key)
        active = self.one(
            f"SELECT 1 FROM orders WHERE trade=? AND status IN {PENDING}", (key,)
        )
        if active or row["state"] not in {"ENTRY", "OPEN", "EXIT"}:
            return
        if row["remaining"]:
            state = (
                "EXIT"
                if row["close_all"] or row["exit_target"] > row["sold"]
                else "OPEN"
            )
        else:
            state = "CLOSED" if row["bought"] or row["close_all"] else "NO_FILL"
        self.write("UPDATE trades SET state=? WHERE id=?", (state, key))


def command_proof(key: str, action: str, created: float, secret: str) -> str:
    return hmac.new(
        secret.encode(), f"{key}|{action}|{created:.6f}".encode(), hashlib.sha256
    ).hexdigest()


def enqueue_command(path: Path, action: str, secret: str = "") -> None:
    key, created = uuid4().hex, time()
    db = connect_db(path)
    try:
        with db:
            db.execute(
                "INSERT INTO commands VALUES (?,?,?,?,NULL)",
                (key, action, created, command_proof(key, action, created, secret)),
            )
    finally:
        db.close()
