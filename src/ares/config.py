"""Project-local TOML settings and secret loading."""

import math
import os
import tomllib
from dataclasses import dataclass, field
from datetime import date, datetime
from datetime import time as clock
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from ares.models import IST, MAX_OPTION_PRICE_INR
from ares.parsers import PARSERS

DEFAULT_FIXED_LOTS = 1
DEFAULT_JITU_LOTS = 1
ROOT = Path(__file__).resolve().parents[2]
PRIVATE = ROOT / "data/private"
MIN_SPAN_CAPITAL = Decimal("25000")
MAX_SPAN_CAPITAL = Decimal("200000")


def valid_span_capital(value: str | int | Decimal) -> bool:
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return False
    return amount.is_finite() and MIN_SPAN_CAPITAL <= amount <= MAX_SPAN_CAPITAL


@dataclass(frozen=True)
class Policy:
    lots: int
    expiry: date | None
    buffer_ticks: int
    product: str
    estimated_fee: Decimal
    entry: str = "immediate"
    pricing: str = "marketable_limit"
    eod: str = "provider_only"
    confirmed: bool = False
    session_day: date | None = None
    session_start: clock | None = None
    session_end: clock | None = None
    dedicated_account: bool = False
    entry_buffer_inr: Decimal | None = None
    independent_exit: bool = False
    entry_cutoff: clock | None = None
    square_off: clock | None = None
    exclusive_intraday: bool = False

    def __post_init__(self) -> None:
        if type(self.independent_exit) is not bool:
            raise ValueError("independent_exit must be a TOML boolean")
        if self.independent_exit and (
            self.product != "INTRADAY"
            or self.entry_cutoff is None
            or self.square_off is None
            or self.entry_cutoff.tzinfo is not None
            or self.square_off.tzinfo is not None
            or not self.entry_cutoff < self.square_off < clock(15, 18)
        ):
            raise ValueError(
                "independent exits require INTRADAY and IST cutoff < square_off < 15:18"
            )
        if self.entry_buffer_inr is not None and (
            not self.entry_buffer_inr.is_finite()
            or not 0 <= self.entry_buffer_inr <= MAX_OPTION_PRICE_INR
        ):
            raise ValueError(
                f"entry_buffer_inr must be finite and between 0 and {MAX_OPTION_PRICE_INR} INR"
            )
        if (
            type(self.confirmed) is not bool
            or type(self.dedicated_account) is not bool
            or type(self.exclusive_intraday) is not bool
            or (
                self.exclusive_intraday
                and (
                    self.dedicated_account
                    or not self.confirmed
                    or not self.independent_exit
                )
            )
            or type(self.lots) is not int
            or self.lots <= 0
            or type(self.buffer_ticks) is not int
            or self.buffer_ticks < 0
            or self.product not in {"INTRADAY", "MARGIN"}
            or not self.estimated_fee.is_finite()
            or self.estimated_fee < 0
            or self.entry != "immediate"
            or self.pricing != "marketable_limit"
            or self.eod != "provider_only"
        ):
            raise ValueError("invalid execution policy")
        if self.confirmed and (
            self.session_start is None
            or self.session_end is None
            or self.session_start.tzinfo is not None
            or self.session_end.tzinfo is not None
            or self.session_start >= self.session_end
            or not (self.dedicated_account or self.exclusive_intraday)
        ):
            raise ValueError(
                "confirmed LIVE needs IST session hours and an exclusive account or INTRADAY scope"
            )

    def in_session(self, now: datetime) -> bool:
        local = now.astimezone(IST)
        return (
            self.session_day == local.date()
            and self.session_start is not None
            and self.session_end is not None
            and self.session_start <= local.time() < self.session_end
        )


@dataclass(frozen=True)
class Settings:
    sources: dict[int, str]
    shadow: Policy
    live: Policy | None = None
    max_age: float = 8.0
    quote_age: float = 3.0
    market_trade_age: float = 30.0
    quote_interval: float = 1.1
    reconcile_interval: float = 2.0
    control_interval: float = 0.25
    order_rps: float = 2.0
    max_active: int = 24
    quote_batch: int = 100
    startup_history: int = 100
    warm_strikes: tuple[int, ...] = ()
    trusted_senders: dict[int, frozenset[int]] = field(default_factory=dict)
    provider_format_confirmed: bool = False
    shadow_provider_max_age: int | None = None
    native_live_account: str = ""
    native_live_verified: bool = False
    normal_live_verified: bool = False
    normal_live_validation_day: date | None = None
    native_startup_live: bool = False
    native_auto_resume_day: date | None = None
    native_unattended: bool = False
    native_provider_max_age: int | None = None
    sl_limit_gap_pts: Decimal = Decimal("2.00")
    one_lot_hold_t1: bool = False
    dynamic_sizing_enabled: bool = False
    fixed_lots: int = DEFAULT_FIXED_LOTS
    risk_per_trade_pct: Decimal = Decimal("4.0")
    max_lots_cap: int | None = None
    entry_watchdog_sec: float = 1.5
    entry_slippage_pts: Decimal = Decimal("1.50")
    entry_chase_step_pts: Decimal = Decimal("1.00")
    entry_max_retries: int = 2
    entry_max_chase_pts: Decimal = Decimal("3.00")
    entry_max_chase_pct: Decimal = Decimal("5.0")
    entry_max_sl_inflation_pct: Decimal = Decimal("15.0")
    exit_watchdog_sec: float = 3.0
    exit_max_retries: int = 2
    exit_chase_step_pts: Decimal = Decimal("1.50")
    talos_broker_verified: bool = False

    def __post_init__(self) -> None:
        if (
            any(
                type(value) is not bool
                for value in (
                    self.one_lot_hold_t1,
                    self.dynamic_sizing_enabled,
                    self.talos_broker_verified,
                    self.native_unattended,
                )
            )
            or type(self.fixed_lots) is not int
            or self.fixed_lots < 1
            or (
                self.max_lots_cap is not None
                and (type(self.max_lots_cap) is not int or self.max_lots_cap < 1)
            )
            or any(
                type(value) is not int or value < 0
                for value in (self.entry_max_retries, self.exit_max_retries)
            )
            or any(
                type(value) not in (int, float)
                or not math.isfinite(value)
                or value <= 0
                for value in (self.entry_watchdog_sec, self.exit_watchdog_sec)
            )
            or any(
                not value.is_finite() or value <= 0
                for value in (
                    self.sl_limit_gap_pts,
                    self.risk_per_trade_pct,
                    self.entry_slippage_pts,
                    self.entry_chase_step_pts,
                    self.entry_max_chase_pts,
                    self.entry_max_chase_pct,
                    self.entry_max_sl_inflation_pct,
                    self.exit_chase_step_pts,
                )
            )
            or self.risk_per_trade_pct > 100
        ):
            raise ValueError("invalid TALOS execution settings")
        if type(self.provider_format_confirmed) is not bool:
            raise ValueError("provider_format_confirmed must be a TOML boolean")
        if self.shadow_provider_max_age is not None and (
            type(self.shadow_provider_max_age) is not int
            or self.shadow_provider_max_age <= 0
            or not self.shadow.independent_exit
        ):
            raise ValueError(
                "shadow_provider_max_age requires managed SHADOW and positive integer seconds"
            )
        if self.live and self.live.entry_buffer_inr is not None:
            raise ValueError("entry_buffer_inr is available only in SHADOW")
        if (
            type(self.native_live_verified) is not bool
            or type(self.normal_live_verified) is not bool
            or type(self.native_startup_live) is not bool
            or not isinstance(self.native_live_account, str)
            or (self.native_live_account and not self.native_live_account.isascii())
            or (self.native_live_account and not self.native_live_account.isdecimal())
        ):
            raise ValueError("invalid native LIVE account approval settings")
        if (
            self.live
            and (self.live.independent_exit or self.shadow.independent_exit)
            and not (
                self.native_live_account
                and self.live.independent_exit
                and self.shadow.independent_exit
                and self.live.confirmed
                and (self.live.dedicated_account or self.live.exclusive_intraday)
                and (self.live.expiry is not None or self.native_unattended)
                and self.shadow.entry_buffer_inr is not None
            )
        ):
            raise ValueError(
                "managed LIVE requires a scoped native Dhan account and a dated policy"
            )
        if self.native_unattended:
            if not (
                self.normal_live_verified
                and self.native_startup_live
                and self.live
                and self.live.exclusive_intraday
                and self.live.lots == self.fixed_lots
                and not self.dynamic_sizing_enabled
                and not self.one_lot_hold_t1
                and self.normal_live_validation_day is None
                and self.native_auto_resume_day is None
            ):
                raise ValueError(
                    "unattended LIVE requires persistent approval and exclusive fixed-lot INTRADAY"
                )
        elif self.live and self.live.confirmed and self.live.session_day is None:
            raise ValueError("confirmed LIVE requires a dated policy unless unattended")
        if (
            self.native_live_verified
            or self.normal_live_verified
            or self.normal_live_validation_day is not None
            or self.native_startup_live
        ) and not (
            self.native_live_account and self.live and self.live.independent_exit
        ):
            raise ValueError(
                "native LIVE verification or startup intent requires a managed native account policy"
            )
        if self.normal_live_validation_day is not None and (
            type(self.normal_live_validation_day) is not date
            or self.live is None
            or self.normal_live_validation_day != self.live.session_day
        ):
            raise ValueError(
                "normal LIVE validation requires the exact configured session date"
            )
        if self.native_auto_resume_day is not None and not (
            type(self.native_auto_resume_day) is date
            and self.native_auto_resume_day == self.normal_live_validation_day
            and self.native_startup_live
            and self.live
            and self.live.exclusive_intraday
            and self.live.product == "INTRADAY"
            and self.fixed_lots == self.live.lots
            and not self.dynamic_sizing_enabled
            and not self.one_lot_hold_t1
        ):
            raise ValueError(
                "automatic LIVE startup requires dated, exclusive INTRADAY authorization and matching fixed lots"
            )
        if self.native_provider_max_age is not None and not (
            type(self.native_provider_max_age) is int
            and 0 < self.native_provider_max_age <= 180
            and self.native_live_account
            and self.live
            and self.live.independent_exit
        ):
            raise ValueError(
                "native provider tolerance requires managed LIVE and 1–180 seconds"
            )
        if any(
            not math.isfinite(x) or x <= 0
            for x in (
                self.max_age,
                self.quote_age,
                self.market_trade_age,
                self.quote_interval,
                self.reconcile_interval,
                self.control_interval,
                self.order_rps,
            )
        ):
            raise ValueError("intervals and rates must be finite and positive")
        if any(
            type(n) is not int or n <= 0
            for n in (self.max_active, self.quote_batch, self.startup_history)
        ):
            raise ValueError("invalid capacity")
        if self.quote_interval >= self.quote_age or self.quote_batch < self.max_active:
            raise ValueError("quote refresh must fit freshness and active capacity")
        if any(type(strike) is not int or strike <= 0 for strike in self.warm_strikes):
            raise ValueError("invalid warm strike")
        if any(
            not key or parser not in PARSERS for key, parser in self.sources.items()
        ):
            raise ValueError("invalid source or parser")
        if any(
            key not in self.sources
            or any(type(sender) is not int or not sender for sender in senders)
            for key, senders in self.trusted_senders.items()
        ):
            raise ValueError("invalid trusted sender configuration")

    @property
    def normal_live_authorized(self) -> bool:
        return self.normal_live_verified or self.normal_live_validation_day is not None


@dataclass(frozen=True)
class Secrets:
    telegram_id: int | None = None
    telegram_hash: str = field(default="", repr=False)
    dhan_id: str = field(default="", repr=False)
    dhan_token: str = field(default="", repr=False)
    control: str = field(default="", repr=False)


def policy_from(raw: dict[str, Any]) -> Policy:
    values = dict(raw)
    values.setdefault("expiry", None)
    values["estimated_fee"] = Decimal(str(values["estimated_fee"]))
    if "entry_buffer_inr" in values:
        try:
            values["entry_buffer_inr"] = Decimal(str(values["entry_buffer_inr"]))
        except InvalidOperation:
            raise ValueError(
                "entry_buffer_inr must be a decimal amount in INR"
            ) from None
    for name, cls in (
        ("expiry", date),
        ("session_day", date),
        ("session_start", clock),
        ("session_end", clock),
        ("entry_cutoff", clock),
        ("square_off", clock),
    ):
        value = values.get(name)
        if value is not None:
            values[name] = cls.fromisoformat(str(value))
    return Policy(**values)


def load_settings(*, native: bool = False) -> Settings:
    path = ROOT / "config/local.toml"
    if not path.is_file():
        path = ROOT / "config/example.toml"
    try:
        with path.open("rb") as stream:
            raw = tomllib.load(stream)
        if native:
            path = PRIVATE / "native.toml"
            with path.open("rb") as stream:
                native_raw = tomllib.load(stream)
            if set(native_raw) != {"live", "runtime"}:
                raise ValueError("native configuration needs live and runtime tables")
            raw["live"] = native_raw["live"]
            raw["runtime"] = raw.get("runtime", {}) | native_raw["runtime"]
        sources: dict[int, str] = {}
        trusted_senders: dict[int, frozenset[int]] = {}
        for source in raw.get("sources", []):
            chat = source["chat_id"]
            if type(chat) is not int or chat in sources:
                raise ValueError("chat_id must be an integer and unique")
            sources[chat] = source["parser"]
            trusted_senders[chat] = frozenset(source.get("trusted_senders", []))
        runtime = dict(raw.get("runtime", {}))
        # Older profiles may specify a fallback. Only the master can supply lot size.
        runtime.pop("default_nifty_lot_size", None)
        if runtime.get("native_unattended") is True and (
            not native
            or any(key in raw.get("live", {}) for key in ("session_day", "expiry"))
        ):
            raise ValueError(
                "unattended native expiry and session date are resolved at startup"
            )
        for key in (
            "sl_limit_gap_pts",
            "risk_per_trade_pct",
            "entry_slippage_pts",
            "entry_chase_step_pts",
            "entry_max_chase_pts",
            "entry_max_chase_pct",
            "entry_max_sl_inflation_pct",
            "exit_chase_step_pts",
        ):
            if key in runtime:
                runtime[key] = Decimal(str(runtime[key]))
        return Settings(
            sources=sources,
            trusted_senders=trusted_senders,
            shadow=policy_from(raw["shadow"]),
            live=policy_from(raw["live"]) if "live" in raw else None,
            **runtime,
        )
    except (OSError, KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise ValueError(f"invalid configuration in {path.name}: {exc}") from None


def dotenv(*paths: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for path in paths:
        if not path.is_file():
            continue
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            if line.strip() and not line.lstrip().startswith("#"):
                key, sep, value = line.partition("=")
                if not sep:
                    raise ValueError("invalid .env line")
                values[key.strip()] = value.strip()
    return values


def load_secrets(*, native: bool = False) -> Secrets:
    values = dotenv(ROOT / ".env", PRIVATE / ".env")
    native_values = dotenv(PRIVATE / ".env.native") if native else {}

    def get(key: str) -> str:
        return os.environ.get(key, values.get(key, ""))

    def dhan(key: str) -> str:
        return native_values.get(key, "") if native else get(key)

    api_id = get("ARES_TELEGRAM_API_ID")
    try:
        telegram_id = int(api_id) if api_id else None
    except ValueError:
        raise ValueError("invalid Telegram API ID") from None
    return Secrets(
        telegram_id,
        get("ARES_TELEGRAM_API_HASH"),
        dhan("ARES_DHAN_CLIENT_ID"),
        dhan("ARES_DHAN_ACCESS_TOKEN"),
        get("ARES_CONTROL_SECRET"),
    )
