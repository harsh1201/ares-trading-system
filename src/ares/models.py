"""Domain values shared across execution and adapters."""

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
from time import perf_counter_ns
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
# Conservative local envelope for NIFTY option prices and INR buffers.
TELEGRAM_FUTURE_SKEW_SECONDS = 6
DHAN_FUTURE_SKEW_SECONDS = 5
SPAN_NAME = "Spanquant"
JITU_NAME = "Trade With Jitu"
JITU = -1003833055686
# No configuration, Telegram, or dashboard action can grant this authorization.
JITU_LIVE_AUTHORIZED = False
MAX_OPTION_PRICE_INR = Decimal("1000000")


class Kind(StrEnum):
    ENTRY = "entry"
    INFO = "info"
    STOP = "stop_update"
    EXIT = "exit"
    PARTIAL = "partial_exit"
    IGNORED = "ignored"
    UNSUPPORTED = "unsupported"


class Mode(StrEnum):
    SHADOW = "SHADOW"
    LIVE = "LIVE"


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"


@dataclass(frozen=True)
class Message:
    source: int
    message_id: int
    revision: str
    operation: str
    text: str
    sent_at: datetime
    observed_at: datetime
    received_ns: int
    historical: bool = False
    sender: int | None = None
    erase_at: datetime | None = None
    content_protected: bool = False
    recovered: bool = False
    reply_to: int | None = None


@dataclass(frozen=True)
class Event:
    kind: Kind
    reason: str = ""
    signal: str | None = None
    strategy: str | None = None
    bias: str | None = None
    strike: Decimal | None = None
    option: str | None = None
    expiry: date | None = None
    entry: tuple[Decimal, Decimal] | None = None
    stop: Decimal | None = None
    targets: tuple[Decimal, Decimal] | None = None
    status: str | None = None
    units: int | None = None
    provider_at: datetime | None = None
    spot: Decimal | None = None
    option_entry: Decimal | None = None
    option_ltp: Decimal | None = None
    option_stop: Decimal | None = None
    option_targets: tuple[Decimal, Decimal] | None = None
    active_option_stop: Decimal | None = None
    protection_mode: str | None = None
    action: str | None = None
    trigger_source: str | None = None
    provider_status: str | None = None
    model_booked_pct: int | None = None
    model_runner_pct: int | None = None
    estimated_option_exit: Decimal | None = None
    estimated_pnl_per_lot: Decimal | None = None
    estimated_trade_pnl: Decimal | None = None
    estimated_reference_lots: int | None = None


@dataclass(frozen=True)
class Contract:
    security_id: str
    expiry: date
    strike: Decimal
    option: str
    lot: int
    tick: Decimal


@dataclass(frozen=True)
class Quote:
    bid: Decimal
    ask: Decimal
    bid_qty: int
    ask_qty: int
    received_ns: int
    ltp: Decimal | None = None


@dataclass(frozen=True)
class Ticket:
    correlation: str
    security_id: str
    side: Side
    quantity: int
    price: Decimal
    product: str
    trigger: Decimal | None = None
    ioc: bool = False
    day_exit: bool = False
    parity: bool = False


@dataclass(frozen=True)
class Fill:
    id: str
    quantity: int
    price: Decimal
    exchange_at: datetime | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Snapshot:
    order_id: str
    status: str
    fills: tuple[Fill, ...] = ()
    observed_ns: int = 0
    note: str = ""
    terms: tuple[int, Decimal, Decimal] | None = None


def elapsed_ms(start: int, end: int | None = None) -> float:
    return ((perf_counter_ns() if end is None else end) - start) / 1_000_000
