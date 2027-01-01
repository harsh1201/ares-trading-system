"""Read-only Streamlit terminal over the ARES ledger."""

import json
import os
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from html import escape
from pathlib import Path
from typing import Any

import streamlit as st

from ares import models
from ares.config import (
    DEFAULT_FIXED_LOTS,
    DEFAULT_JITU_LOTS,
    MAX_SPAN_CAPITAL,
    MIN_SPAN_CAPITAL,
    ROOT,
    Policy,
    Settings,
    load_secrets,
    load_settings,
    valid_span_capital,
)
from ares.instruments import Instruments
from ares.ledger import (
    PENDING,
    Ledger,
    connect_db,
    enqueue_command,
    lot_override,
)
from ares.models import IST, JITU, JITU_NAME, SPAN_NAME, Contract
from ares.providers import configure, offline_shutdown_flat
from ares.statistics import distribution
from ares.talos import round_tick, runner_lock

DEMO = os.environ.get("ARES_DASHBOARD_DEMO") == "1"
CONNECTED = os.environ.get("ARES_CONNECTED_SHADOW") == "1"
SHADOW_PATH = ROOT / "data/ares.sqlite3"
NATIVE_PATH = ROOT / "data/ares-native.sqlite3"
TABS = ("Overview", "Analytics")
UNCONFIRMED_STOP = ("Unconfirmed", "num loss")
DISPATCH = "local_receipt_to_dispatch"
STAGES = (
    (
        "dispatch_to_fill",
        "Dispatch to first observed fill",
        "Dispatch to simulated fill",
    ),
    (
        "buy_fill_to_full_stop",
        "Observed entry fill to full protection",
        "Entry to protection",
    ),
    (DISPATCH, "Telegram receipt → dispatch", "Telegram receipt → dispatch"),
    ("dispatch_to_ack", "Broker acknowledgement", "Simulated acknowledgement"),
    ("ack_to_first_fill_observed", "Ack → first fill", "Simulated ack → first fill"),
    (
        "message_to_full_fill_observed",
        "Receipt → full fill",
        "Receipt → simulated full fill",
    ),
    ("exit_to_flat_observed", "Exit → flat", "Exit → simulated flat"),
    (
        "exit_trigger_to_dispatch",
        "Exit trigger → dispatch",
        "Exit trigger → simulated dispatch",
    ),
)


def read(db: sqlite3.Connection, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    return [dict(row) for row in db.execute(sql, params)]


def timestamp(value: str | None) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(value or "")
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def fresh(value: str | None, now: datetime, seconds: float) -> bool:
    parsed = timestamp(value)
    return parsed is not None and 0 <= (now - parsed).total_seconds() <= seconds


def collector_online(status: dict[str, str], now: datetime) -> bool:
    return fresh(status.get("heartbeat"), now, 5) and status.get("runtime") in {
        "running",
        "fixture replay",
    }


def clock(value: str | None, pattern: str = "%d %b %H:%M:%S") -> str:
    parsed = timestamp(value)
    return parsed.astimezone(IST).strftime(pattern) if parsed else "—"


def money(value: float | None, *, signed: bool = False) -> str:
    if value is None:
        return "—"
    sign = "−" if value < 0 else "+" if signed and value > 0 else ""
    rounded = Decimal(str(abs(value))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return f"{sign}₹{rounded:,.2f}"


def pnl_class(value: float | None) -> str:
    return (
        "gain"
        if value is not None and value > 0
        else "loss"
        if value is not None and value < 0
        else ""
    )


def session_window(now: datetime) -> tuple[str, str]:
    day = now.astimezone(IST).date()
    return date_window(day, day)


def date_window(start: date, end: date) -> tuple[str, str]:
    return (
        datetime.combine(start, time.min, tzinfo=IST).astimezone(UTC).isoformat(),
        datetime.combine(end + timedelta(days=1), time.min, tzinfo=IST)
        .astimezone(UTC)
        .isoformat(),
    )


def admission(
    status: dict[str, str], online: bool, now: datetime, policy: Policy | None
) -> tuple[str, str]:
    plan = status.get("shadow_plan", "")
    if not online:
        return (
            "Unavailable",
            "A fresh collector heartbeat is required for trading controls.",
        )
    if status.get("paused") == "true":
        return "Paused", "New entries are paused."
    if status.get("startup_live_pending") == "yes":
        return "Waiting for LIVE", status.get(
            "native_order_access", "Waiting for broker, market data and reconciliation."
        )
    if plan.startswith("capture only"):
        return "Capture only", plan.removeprefix("capture only: ").capitalize()
    local = now.astimezone(IST)
    if (
        policy
        and policy.entry_cutoff
        and (
            local.weekday() >= 5
            or not time(9, 15) <= local.time() < policy.entry_cutoff
        )
    ):
        return (
            "Session closed",
            f"Entry window 09:15–{policy.entry_cutoff:%H:%M} IST on weekdays.",
        )
    if status.get("mode") == "LIVE" and status.get("live_ready") != "yes":
        return "Blocked", "LIVE readiness or reconciliation is incomplete."
    if status.get("mode") not in {"SHADOW", "LIVE"}:
        return "Waiting", "Execution state has not been published."
    return (
        "Enabled",
        "Entry admission is enabled. Each order still requires a fresh quote.",
    )


@dataclass(frozen=True)
class Exposure:
    positions: int
    units: int
    pending_orders: int
    working_legs: int
    unresolved_parents: int
    contracts: frozenset[str]

    @property
    def outstanding(self) -> bool:
        return bool(
            self.positions
            or self.pending_orders
            or self.working_legs
            or self.unresolved_parents
        )


def has_native_journal(db: sqlite3.Connection) -> bool:
    return (
        db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='super_order_attempts'"
        ).fetchone()
        is not None
    )


def account_exposure(db: sqlite3.Connection) -> Exposure:
    trades = read(
        db,
        f"""WITH pending AS (
             SELECT trade, count(*) AS orders FROM orders WHERE status IN {PENDING}
             GROUP BY trade
           )
           SELECT security,remaining,coalesce(orders,0) AS pending
           FROM ownership LEFT JOIN pending ON pending.trade=ownership.id
           WHERE remaining<>0 OR orders>0""",
    )
    working_legs = unresolved = 0
    if has_native_journal(db):
        terminal = "('TRADED','CANCELLED','REJECTED','EXPIRED')"
        working_legs, unresolved = db.execute(
            f"""WITH legs AS (
                 SELECT entry,count(*) AS known,count(*) FILTER (
                     WHERE name<>'ENTRY_LEG' AND status NOT IN {terminal}) AS working
                 FROM super_order_legs GROUP BY entry
               )
               SELECT coalesce(sum(working),0),
                      count(*) FILTER (WHERE a.parent_id IS NULL OR coalesce(known,0)<>3)
               FROM super_order_attempts a LEFT JOIN legs USING(entry)"""
        ).fetchone()
    return Exposure(
        positions=sum(row["remaining"] != 0 for row in trades),
        units=sum(abs(row["remaining"]) for row in trades),
        pending_orders=sum(row["pending"] for row in trades),
        working_legs=working_legs,
        unresolved_parents=unresolved,
        contracts=frozenset(row["security"] for row in trades),
    )


def health_rows(
    status: dict[str, str],
    online: bool,
    required: frozenset[str],
    fresh_quotes: frozenset[str],
    entry_state: tuple[str, str],
) -> list[tuple[str, str, str]]:
    telegram = status.get("telegram", "")
    broker = status.get("broker", "")
    quotes = status.get("quotes", "")
    data = status.get("data_access", "")
    master = status.get("instrument_master", "")
    reconciliation = status.get("reconciliation", "")

    if telegram == "connected":
        telegram_state = "Connected"
        telegram_detail = (
            "Protected channel. An approved delivery method is required for signal text."
            if status.get("capture_permissions") == "metadata only"
            else "Configured signal channel connected."
        )
    elif "interrupted" in telegram:
        telegram_state, telegram_detail = "Failed", telegram
    elif telegram == "fixture replay":
        telegram_state, telegram_detail = "Fixture", "Local Telegram replay."
    else:
        telegram_state, telegram_detail = (
            "Waiting",
            telegram or "Waiting for Telegram authentication.",
        )

    if any(code in f"{broker} {quotes} {data}" for code in ("HTTP 401", "HTTP 403")):
        broker_state, broker_detail = (
            "Failed",
            "Dhan denied access. Check the token and data entitlement.",
        )
    elif "failed" in broker:
        broker_state, broker_detail = "Failed", broker
    elif broker.startswith(("authenticated", "connected")):
        broker_state, broker_detail = "Verified", broker
    else:
        broker_state, broker_detail = (
            "Waiting",
            broker or "Waiting for a Dhan profile check.",
        )

    if not online:
        quote_state, quote_detail = "Offline", "Current quote coverage is unavailable."
    elif quotes == "fresh fixture depth":
        quote_state, quote_detail = "Fixture", "Synthetic order book."
    elif required:
        covered = len(required & fresh_quotes)
        quote_state = "Verified" if covered == len(required) else "Stale"
        quote_detail = (
            f"{covered}/{len(required)} required contracts have fresh quotes."
        )
        if covered < len(required) and (
            "disconnected" in quotes or "disconnected" in data
        ):
            quote_detail += " Feed reconnecting."
    elif "failed" in data or quotes.startswith(("Dhan", "HTTP")):
        quote_state, quote_detail = "Failed", data if "failed" in data else quotes
    else:
        quote_state, quote_detail = (
            "Idle",
            "No owned positions or pending orders need quotes.",
        )
        if "disconnected" in quotes or "disconnected" in data:
            quote_detail += " Feed reconnecting."

    master_state = (
        "Verified"
        if master.endswith("options indexed")
        else ("Failed" if master.startswith("unavailable") else "Waiting")
    )
    reconcile_state = (
        "Verified"
        if reconciliation == "verified"
        else "Disabled"
        if reconciliation.startswith("LIVE disabled")
        else "Blocked"
        if reconciliation and "awaiting" not in reconciliation
        else "Waiting"
    )
    current, reason = entry_state
    ready = "Waiting"
    if current != "Enabled":
        ready = "Blocked"
    elif telegram_state in {"Connected", "Fixture"} and quote_state in {
        "Verified",
        "Fixture",
    }:
        ready = "Verified"
    if ready == "Waiting":
        reason = (
            "No active contract to verify. Each new entry needs its own fresh book."
            if quote_state == "Idle" and telegram_state == "Connected"
            else "Waiting for source connectivity or fresh quotes for required contracts."
        )
    rows = [
        ("Telegram", telegram_state, telegram_detail),
        ("Dhan", broker_state, broker_detail),
        ("Market data", quote_state, quote_detail),
        (
            "Instrument master",
            master_state,
            master or "Waiting for a verified instrument index.",
        ),
        (
            "Reconciliation",
            reconcile_state,
            reconciliation or "Waiting for reconciliation status.",
        ),
    ]
    if recovery := status.get("recovery"):
        rows.append(
            (
                "Recovery",
                "Verified"
                if recovery == "SHADOW local management ready"
                else "Waiting",
                recovery,
            )
        )
    rows.append(("Execution readiness", ready, reason))
    if not online:
        return [
            (label, "Offline", "Collector offline. Connection status is unavailable.")
            if label in {"Telegram", "Dhan", "Market data"}
            else (label, "Stale" if state == "Verified" else state, detail)
            for label, state, detail in rows
        ]
    return rows


def session_metrics(
    db: sqlite3.Connection,
    mode: str,
    window: tuple[str, str],
) -> dict[str, Any]:
    return read(
        db,
        """WITH exits AS (
             SELECT t.id,t.state,(t.avg_sell-t.avg_buy)*t.sold AS trade_gross,
                    SUM(f.quantity * (CAST(f.price AS REAL)-t.avg_buy)) AS session_gross
             FROM fills f JOIN orders o ON o.id=f.order_id JOIN ownership t ON t.id=o.trade
             WHERE t.mode=? AND o.side='SELL' AND f.observed_at>=? AND f.observed_at<?
             GROUP BY t.id
           )
           SELECT sum(session_gross) AS gross, count(*) FILTER (WHERE state='CLOSED') AS closed,
                  count(*) FILTER (WHERE state='CLOSED' AND round(trade_gross,2)>0) AS wins,
                  count(*) FILTER (WHERE state='CLOSED' AND round(trade_gross,2)<0) AS losses
           FROM exits""",
        (mode, *window),
    )[0]


def signal_metrics(db: sqlite3.Connection, window: tuple[str, str]) -> dict[str, Any]:
    return read(
        db,
        f"""WITH revisions AS (
               SELECT m.*, json_extract(m.event,'$.kind') AS kind,
                      m.outcome NOT IN ('historical; audit only','sample or replay signal; audit only') AS session,
                      EXISTS(SELECT 1 FROM orders o JOIN fills f ON f.order_id=o.id
                             WHERE o.trade=m.trade AND o.side='BUY') AS executed,
                      EXISTS(SELECT 1 FROM orders o WHERE o.trade=m.trade AND o.side='BUY'
                             AND o.status IN {PENDING}) AS pending
               FROM messages m
               WHERE m.observed_at>=? AND m.observed_at<?
           ), messages_by_id AS (
               SELECT max(session) AS session,
                      max(CASE WHEN session AND kind='entry' THEN 1 ELSE 0 END) AS entry_signal,
                      max(CASE WHEN session AND kind IN ('info','stop_update','exit','partial_exit')
                               THEN 1 ELSE 0 END) AS lifecycle,
                      max(CASE WHEN session AND kind='unsupported' THEN 1 ELSE 0 END) AS parse_failure,
                      max(CASE WHEN session AND kind='entry' THEN executed ELSE 0 END) AS executed,
                      max(CASE WHEN session AND kind='entry' THEN pending ELSE 0 END) AS pending
               FROM revisions GROUP BY source,message
           )
           SELECT count(*) FILTER (WHERE session) AS messages,
                  count(*) FILTER (WHERE NOT session) AS audit,
                  count(*) FILTER (WHERE entry_signal) AS entries,
                  count(*) FILTER (WHERE entry_signal AND executed) AS executed,
                  count(*) FILTER (WHERE entry_signal AND NOT executed AND pending) AS pending,
                  count(*) FILTER (WHERE entry_signal AND NOT executed AND NOT pending) AS rejected,
                  count(*) FILTER (WHERE lifecycle AND NOT entry_signal) AS lifecycle,
                  count(*) FILTER (WHERE parse_failure AND NOT entry_signal AND NOT lifecycle) AS parse_failures,
                  count(*) FILTER (WHERE session AND NOT entry_signal AND NOT lifecycle
                                    AND NOT parse_failure) AS other
           FROM messages_by_id""",
        window,
    )[0]


def session_latency(
    db: sqlite3.Connection,
    mode: str,
    window: tuple[str, str],
) -> dict[str, dict[str, float | int]]:
    if "observed_at" not in {
        row[1] for row in db.execute("PRAGMA table_info(latency)")
    }:
        return {}
    stages: dict[str, list[float]] = {}
    keys = tuple(stage for stage, _, _ in STAGES)
    placeholders = ",".join("?" for _ in keys)
    for row in db.execute(
        f"""SELECT stage,ms FROM latency
           WHERE mode=? AND observed_at>=? AND observed_at<?
               AND stage IN ({placeholders})""",
        (mode, *window, *keys),
    ):
        stages.setdefault(row["stage"], []).append(row["ms"])
    return {key: distribution(samples) for key, samples in stages.items()}


@st.cache_resource(show_spinner=False)
def instrument_index(path: Path, modified_ns: int) -> Instruments | None:
    try:
        return Instruments.load(path)
    except (OSError, ValueError, InvalidOperation):
        return None


def load_index() -> Instruments | None:
    path = ROOT / "data/instruments.csv"
    try:
        changed = path.stat().st_mtime_ns
    except OSError:
        return None
    return instrument_index(path, changed)


def source_name(source: int, status: dict[str, str]) -> str:
    if source == JITU:
        return JITU_NAME
    channel = status.get("channel", "")
    return channel.split(" (", 1)[0] if f"({source})" in channel else str(source)


def effective_fixed_lots(
    policy: Policy, settings: Settings | None, mode: str, status: dict[str, str]
) -> int:
    configured = (
        settings.fixed_lots
        if mode == "LIVE" and settings and settings.fixed_lots != DEFAULT_FIXED_LOTS
        else policy.lots
    )
    return lot_override(
        status.get("span_fixed") or status.get(f"lots_override_{mode}", ""), configured
    )


def config_rows(
    settings: Settings | None,
    mode: str,
    index: Instruments | None,
    status: dict[str, str],
    db: sqlite3.Connection,
    now: datetime,
) -> list[tuple[str, str]]:
    policy: Policy | None = None
    if settings is not None:
        policy = settings.live if mode == "LIVE" else settings.shadow
    if DEMO:
        fixture = db.execute(
            "SELECT expiry,lot,requested FROM trades ORDER BY opened_at DESC LIMIT 1"
        ).fetchone()
        expiry = fixture["expiry"] if fixture else "—"
        quantity = (
            f"{fixture['requested'] // fixture['lot']} lot · {fixture['requested']} units"
            if fixture
            else "—"
        )
        return [
            ("Instrument", "NIFTY options"),
            ("Expiry", expiry),
            ("Quantity", quantity),
            ("Entry pricing", "Marketable limit"),
            ("Entry buffer", "0 ticks"),
            ("Signal source", "Fixture replay"),
            ("Exit policy", "Provider instructions only"),
        ]
    expiry = policy.expiry if policy else None
    lot_sizes = (
        {c.lot for c in index.by_id.values() if c.expiry == expiry}
        if index is not None and expiry is not None
        else set()
    )
    quantity = "—"
    expiry_note = ""
    if policy:
        lots = effective_fixed_lots(policy, settings, mode, status)
        quantity = f"{lots} lot{'s' if lots != 1 else ''}"
        if mode == "LIVE" and settings and settings.native_unattended:
            online = collector_online(status, now)
            expiry = None
            if (
                online
                and status.get("runtime_session")
                == now.astimezone(IST).date().isoformat()
                and status.get("runtime_live_inputs_verified") == "yes"
            ):
                try:
                    expiry = date.fromisoformat(status.get("runtime_live_expiry", ""))
                except ValueError:
                    pass
            if expiry:
                size = lot_override(status.get("runtime_live_lot_size", ""), 0)
                quantity += (
                    f" · {size * lots:,} units"
                    if size
                    else " · units resolve by contract"
                )
            else:
                expiry_note = (
                    "Awaiting runtime verification"
                    if online
                    else "Unavailable while offline"
                )
                quantity += " configured · units unverified"
        else:
            quantity += (
                f" · {next(iter(lot_sizes)) * lots:,} units"
                if len(lot_sizes) == 1
                else " · units resolve by contract"
            )
    if mode == "LIVE" and settings and settings.dynamic_sizing_enabled:
        quantity = f"Dynamic · {settings.risk_per_trade_pct:g}% risk per entry"
    if status.get("span_style") == "capital":
        quantity = f"Dedicated funds · ₹{int(status['span_capital']):,}"
    buffer = "—"
    if mode == "LIVE" and settings and policy and policy.independent_exit:
        buffer = f"{money(float(settings.entry_slippage_pts))} above fresh LTP · bounded chase"
    elif policy:
        price_buffer = (
            settings.shadow.entry_buffer_inr
            if settings and mode == "LIVE" and policy.independent_exit
            else policy.entry_buffer_inr
        )
        buffer = (
            f"{money(float(price_buffer))} above ask"
            if price_buffer is not None
            else f"{policy.buffer_ticks} ticks above ask"
        )
    sources = (
        ", ".join(source_name(key, status) for key in settings.sources)
        if settings
        else ""
    )
    exit_policy = "Provider instructions only" if policy else "—"
    timing = "—"
    if policy and policy.independent_exit and policy.entry_cutoff and policy.square_off:
        exit_policy = (
            "T1 half booking · fixed 50% profit lock · full exit at T2"
            if mode == "LIVE"
            else "Full exit at option T1 or SL"
        )
        timing = (
            f"Entries close {policy.entry_cutoff:%H:%M} · "
            f"square-off{' request' if mode == 'LIVE' else ''} {policy.square_off:%H:%M} IST"
        )
    provider_age = (
        settings.native_provider_max_age
        if settings and mode == "LIVE"
        else settings.shadow_provider_max_age
        if settings
        else None
    )
    return [
        ("Instrument", "NIFTY options"),
        (
            "Order mechanism",
            (
                "Dhan normal orders · broker SL-LIMIT"
                if mode == "LIVE" and policy.independent_exit
                else "Dhan order"
                if mode == "LIVE"
                else "Simulated orders"
            )
            if policy
            else "—",
        ),
        ("Product", policy.product if policy else "—"),
        ("Expiry", expiry.strftime("%d %b %Y") if expiry else expiry_note or "—"),
        ("Quantity", quantity),
        ("Entry pricing", "Immediate · marketable limit" if policy else "—"),
        ("Entry buffer", buffer),
        ("Signal source", sources or "—"),
        ("Exit policy", exit_policy),
        ("Session timing", timing),
        (
            "Signal freshness",
            f"Telegram {settings.max_age:g}s · provider {provider_age or settings.max_age:g}s"
            if policy and settings
            else "—",
        ),
    ]


def pill(label: str, kind: str | None = None) -> str:
    state = kind or label.lower()
    return f'<span class="ares-pill {escape(state)}"><i></i>{escape(label)}</span>'


def market_is_open(now: datetime) -> bool:
    local = now.astimezone(IST)
    return local.weekday() < 5 and time(9, 15) <= local.time() < time(15, 30)


def header(
    mode: str,
    online: bool,
    health: list[tuple[str, str, str]] | None = None,
    market_open: bool = False,
) -> None:
    status = pill(
        "Online" if online else "Offline", "connected" if online else "offline"
    )
    mode_badge = (
        f'<span class="ares-mode {escape(mode.lower())}">{escape(mode)}</span>'
        if online and mode in {"SHADOW", "LIVE"}
        else ""
    )
    st.html(
        f'<section class="ares-runtime" aria-label="Runtime status">{status}{mode_badge}</section>'
    )

    connections = "".join(
        f'<span title="{escape(state)}">{pill(label, state.lower())}</span>'
        for label, state, _ in health or []
        if label in {"Telegram", "Dhan"}
    )
    market = pill(
        "Market open" if market_open else "Market closed",
        "connected" if market_open else "offline",
    )
    st.html(
        f'<section class="ares-connections" aria-label="System health">{connections}{market}</section>'
    )


def realized_fills(
    db: sqlite3.Connection, mode: str, window: tuple[str, str]
) -> list[dict[str, Any]]:
    return read(
        db,
        """SELECT t.source,f.observed_at,
           f.quantity*(CAST(f.price AS REAL)-t.avg_buy) AS gross
           FROM fills f JOIN orders o ON o.id=f.order_id JOIN ownership t ON t.id=o.trade
           WHERE t.mode=? AND o.side='SELL' AND f.observed_at>=? AND f.observed_at<?
           ORDER BY f.observed_at,f.rowid""",
        (mode, *window),
    )


def daily_summary(
    db: sqlite3.Connection,
    mode: str,
    window: tuple[str, str],
    positions: list[list[tuple[str, str]]],
) -> None:
    session = session_metrics(db, mode, window)
    if mode == "SHADOW":
        paper = simulation_rows(db, window)
        session["closed"] += len(paper)
        session["wins"] += sum(r["gross"] > 0 for r in paper)
        session["gross"] = (session["gross"] or 0) + sum(r["gross"] for r in paper)
    pnl = session["gross"] or 0
    label = "Simulated gross" if mode == "SHADOW" else "Realized gross"
    closed = session["closed"]
    open_count = sum(row[16][0] == mode for row in positions)
    win_rate = f"{session['wins'] / closed:.1%}" if closed else "—"
    with st.container(key="pnl_surface"):
        st.html(
            f"""<section class="ares-session"><div class="ares-pnl" title="{label} profit and loss"><span>{mode} &nbsp; / &nbsp; Daily P&amp;L</span>
            <strong class="{pnl_class(pnl)}">{money(pnl, signed=True)}</strong><small>{label} &middot; {datetime.now(IST):%d %b %Y}</small></div>
            <section class="ares-summary" aria-label="Session overview">
            <div><span>Open · {mode}</span><strong>{open_count}</strong></div>
            <div><span>Closed trades · {mode}</span><strong>{closed}</strong></div>
            <div><span>Win rate</span><strong>{win_rate}</strong></div>
            </section></section>"""
        )


def overview(
    positions: list[list[tuple[str, str]]], closed_trades: list[list[tuple[str, str]]]
) -> None:
    with st.container(key="positions_surface"):
        if positions:
            st.subheader("Open positions")
        else:
            st.html(
                '<section class="flat-line"><b>Open positions</b><span>None</span></section>'
            )
        if any(row[8] == UNCONFIRMED_STOP for row in positions):
            st.error("Full stop-loss coverage unconfirmed.")
        table(
            (
                "Provider",
                "Contract",
                "Units",
                "Entry",
                "Best bid",
                "SL",
                "Next target",
                "Unrealized P&L",
                "Mode",
            ),
            [[row[i] for i in (1, 2, 5, 6, 7, 8, 9, 11, 16)] for row in positions],
            "",
        )
    with st.container(key="closed_surface"):
        st.html(
            '<section class="history-title"><b>Today’s trades</b><span>LIVE &amp; SHADOW (simulated)</span></section>'
        )
        table(
            (
                "Provider",
                "Contract",
                "Units",
                "Entry",
                "Entry (IST)",
                "Exit",
                "Exit (IST)",
                "Exit reason",
                "Mode",
                "Gross P&L",
            ),
            [
                [row[i] for i in (1, 2, 4, 6, 14, 10, 15, 13, 16, 11)]
                for row in closed_trades
            ],
            "No completed trades",
            show_headers=True,
        )


def health_panel(title: str, rows: list[tuple[str, str, str]]) -> None:
    operational = "".join(
        f'<div class="ares-health-row"><div><b>{escape(label)}</b><small>{escape(detail)}</small></div>{pill(state)}</div>'
        for label, state, detail in rows
    )
    st.html(
        f'<section class="ares-panel"><h2>{escape(title)}</h2>{operational}</section>'
    )


def display_exposure(exposure: Exposure) -> None:
    text = (
        f"Account exposure · {exposure.positions} owned positions · {exposure.units:,} units · "
        f"{exposure.pending_orders} pending orders"
    )
    if exposure.working_legs or exposure.unresolved_parents:
        text += (
            f" · {exposure.working_legs} working protective legs · "
            f"{exposure.unresolved_parents} unresolved Super Orders"
        )
    st.caption(text)


def table(
    headers: tuple[str, ...],
    rows: list[list[tuple[str, str]]],
    empty: str,
    *,
    show_headers: bool = False,
) -> None:
    if not rows and show_headers:
        headings = "".join(f'<th scope="col">{escape(label)}</th>' for label in headers)
        st.html(
            f'<div class="ares-table"><table><thead><tr>{headings}</tr></thead></table><div class="ares-empty">{escape(empty)}</div></div>'
        )
        return
    if not rows:
        if empty:
            st.html(f'<div class="ares-empty">{escape(empty)}</div>')
        return
    titles = "".join(
        f'<th scope="col" class="{style.split()[0] if style.startswith("num") else ""}">{escape(heading)}</th>'
        for heading, (_, style) in zip(headers, rows[0], strict=True)
    )
    body = "".join(
        "<tr>"
        + "".join(f'<td class="{style}">{escape(value)}</td>' for value, style in row)
        + "</tr>"
        for row in rows
    )
    st.html(
        f'<div class="ares-table"><table><thead><tr>{titles}</tr></thead><tbody>{body}</tbody></table></div>'
    )


def fresh_marks(
    db: sqlite3.Connection, now: datetime, quote_age: float, online: bool
) -> dict[str, float]:
    mark_table = db.execute(
        "SELECT 1 FROM sqlite_schema WHERE name='market_marks'"
    ).fetchone()
    return (
        {
            key: float(bid)
            for key, bid, at in db.execute(
                "SELECT security,bid,observed_at FROM market_marks"
            )
            if fresh(at, now, quote_age)
        }
        if online and mark_table
        else {}
    )


def contract_name(row: dict[str, Any], contract: Contract | None) -> str:
    """Never use a recycled security ID from another expiry."""
    if contract and contract.expiry.isoformat() == row["expiry"]:
        return f"NIFTY {contract.strike.normalize():f} {contract.option}"
    try:
        event = json.loads(row["entry_event"] or "{}")
        if (
            isinstance(event, dict)
            and event.get("kind") == "entry"
            and event.get("option") in ("CE", "PE")
            and str(event.get("strike", "")).isdecimal()
            and event.get("expiry") in (None, row["expiry"])
        ):
            return f"NIFTY {event['strike']} {event['option']}"
    except ValueError:
        pass
    return f"NIFTY · {row['security']}"


def stop_label(row: dict[str, Any]) -> str:
    """Use filled trigger evidence, never a pending amendment or release date."""
    trigger = row["filled_stop"]
    if not trigger:
        return "Runner exit" if row["t1_handled"] else "SL"
    level = Decimal(trigger)
    if row["option_sl"] and level == Decimal(row["option_sl"]):
        return "Initial SL"
    if row["t1_handled"] and row["avg_buy"] and row["option_t1"]:
        tick = Decimal(row["tick"])
        entry = Decimal(str(row["avg_buy"]))
        fixed = runner_lock(entry, Decimal(row["option_t1"]), tick)
        if level == fixed:
            return "Fixed profit lock"
        if level == round_tick(entry, tick):
            return "Breakeven SL"
        if (
            row["runner_peak"]
            and level > fixed
            and level == Decimal(row["trail_floor"] or 0)
            and level <= runner_lock(entry, Decimal(row["runner_peak"]), tick)
        ):
            return "Runner trailing SL"
        return "Runner SL"
    return "Adjusted SL"


def trade_rows(
    db: sqlite3.Connection,
    status: dict[str, str],
    marks: dict[str, float],
    index: Instruments | None,
    *,
    open_only: bool = False,
    closed_window: tuple[str, str] | None = None,
    mode: str = "",
) -> list[list[tuple[str, str]]]:
    trade_columns = {row[1] for row in db.execute("PRAGMA table_info(trades)")}
    levels = ",".join(
        f"t.{name}" if name in trade_columns else f"NULL AS {name}"
        for name in (
            "option_sl",
            "option_t1",
            "exit_trigger",
            "runner_stop",
            "option_t2",
            "parity",
            "normal_order",
            "t1_handled",
            "stop_target",
            "trail_floor",
            "runner_peak",
        )
    )
    order_columns = {row[1] for row in db.execute("PRAGMA table_info(orders)")}
    runner_working = (
        """EXISTS (SELECT 1 FROM orders p WHERE p.trade=t.id AND p.status='OPEN'
            AND p.broker_status='PENDING' AND p.cancel_sent=0
            AND p.quantity=t.remaining AND p.trigger_price=t.runner_stop)"""
        if {"runner_stop"} <= trade_columns and {"trigger_price"} <= order_columns
        else "0"
    )
    confirmed_talos_stop = (
        """(SELECT trigger_price FROM orders p WHERE p.trade=t.id AND p.status='OPEN'
            AND p.broker_status IN ('PENDING','OPEN','PART_TRADED') AND p.cancel_sent=0
            AND p.pending_quantity IS NULL AND p.trigger_price IS NOT NULL
            AND p.quantity-coalesce((SELECT sum(quantity) FROM fills WHERE order_id=p.id),0)
                =t.remaining LIMIT 1)"""
        if "pending_quantity" in order_columns
        else "NULL"
    )
    filled_stop = (
        """(SELECT p.trigger_price FROM orders p JOIN fills sf ON sf.order_id=p.id WHERE p.trade=t.id AND p.side='SELL' ORDER BY sf.observed_at DESC,sf.rowid DESC LIMIT 1)"""
        if "trigger_price" in order_columns
        else "NULL"
    )
    fill_time = "f.observed_at"
    if db.execute(
        "SELECT 1 FROM sqlite_schema WHERE name='fill_exchange_times'"
    ).fetchone():
        fill_time = """COALESCE((SELECT exchange_at FROM fill_exchange_times x
                                   WHERE x.order_id=f.order_id AND x.fill_id=f.fill_id), f.observed_at)"""
    window_filter = (
        f"""HAVING MAX({fill_time}) FILTER (WHERE o.side='SELL')>=?
                AND MAX({fill_time}) FILTER (WHERE o.side='SELL')<?"""
        if closed_window
        else ""
    )
    rows = read(
        db,
        f"""SELECT t.id,t.signal,t.source,t.message,t.security,t.expiry,t.tick,t.requested,t.bought,t.sold,t.lot,
                  t.remaining,t.avg_buy,t.avg_sell,t.mode,t.state,
                  (SELECT m.event FROM messages m WHERE m.trade=t.id AND m.source=t.source AND m.message=t.message AND m.operation='new' ORDER BY m.id LIMIT 1) AS entry_event,
                  {filled_stop} AS filled_stop,{levels}, {runner_working} AS runner_working,
                  {confirmed_talos_stop} AS confirmed_talos_stop,
                  MIN({fill_time}) FILTER (WHERE o.side='BUY') AS first_entry,
                  MAX({fill_time}) FILTER (WHERE o.side='SELL') AS last_exit
           FROM ownership t
           LEFT JOIN orders o ON o.trade=t.id LEFT JOIN fills f ON f.order_id=o.id
           WHERE (?=0 OR t.remaining<>0) AND (?='' OR (t.mode=? AND t.state='CLOSED' AND t.sold>0))
           GROUP BY t.id {window_filter}
           ORDER BY (t.remaining<>0) DESC,last_exit DESC,t.opened_at DESC""",
        (open_only, mode, mode, *(closed_window or ())),
    )
    result = []
    now = datetime.now(UTC)
    broker_fresh = (
        collector_online(status, now)
        and status.get("reconciliation") == "verified"
        and fresh(status.get("reconciliation_verified_at"), now, 8)
    )
    for row in rows:
        contract = index.by_id.get(row["security"]) if index else None
        instrument = contract_name(row, contract)
        expiry = date.fromisoformat(row["expiry"]).strftime("%d %b %Y")
        mark = marks.get(row["security"]) if row["remaining"] else None
        avg_buy, avg_sell = row["avg_buy"], row["avg_sell"]
        pnl = None
        if avg_buy is not None and (not row["remaining"] or mark is not None):
            realized = ((avg_sell or avg_buy) - avg_buy) * row["sold"]
            pnl = (
                ((mark or avg_buy) - avg_buy) * row["remaining"]
                if open_only
                else realized + ((mark or avg_buy) - avg_buy) * row["remaining"]
            )
        if (
            open_only
            and row["mode"] == "LIVE"
            and (row["parity"] or row["normal_order"])
        ):
            stop = row["confirmed_talos_stop"] if broker_fresh else None
            shown_stop = (money(float(stop)), "num") if stop else UNCONFIRMED_STOP
        else:
            stop = row["runner_stop"] or row["option_sl"]
            price = money(float(stop)) if stop else "—"
            if open_only and row["runner_stop"] and not row["runner_working"]:
                price += " · pending"
            shown_stop = (price, "num")
        target = (
            None
            if row["parity"] and row["t1_handled"]
            else row["option_t2"]
            if row["runner_stop"]
            else row["option_t1"]
        )
        quantity = (
            f"{row['bought']:,} / {row['requested']:,}"
            if row["bought"] != row["requested"]
            else f"{row['bought']:,}"
        )
        result.append(
            [
                (f"#{row['signal']}" if row["signal"] else str(row["message"]), "num"),
                (JITU_NAME if row["source"] == JITU else SPAN_NAME, ""),
                (instrument, ""),
                (expiry, ""),
                (quantity, "num"),
                (f"{row['remaining']:,}", "num"),
                (money(avg_buy), "num"),
                (money(mark), "num"),
                shown_stop,
                (money(float(target)) if target else "—", "num"),
                (money(avg_sell), "num"),
                (money(pnl, signed=True), f"num {pnl_class(pnl)}"),
                (row["state"].replace("_", " ").title(), ""),
                (
                    {
                        "option T1": "T1",
                        "option T2": "T2",
                        "T2 booking": "T2",
                        "option SL": stop_label(row),
                        "runner profit lock": "Runner lock crossed",
                        "telegram": "Provider closure",
                    }.get(
                        row["exit_trigger"],
                        (row["exit_trigger"] or "—").replace("_", " "),
                    ),
                    "",
                ),
                (clock(row["first_entry"]), "num"),
                (clock(row["last_exit"]), "num"),
                (row["mode"], "mode"),
            ]
        )
    return result


def display_signals(
    db: sqlite3.Connection, status: dict[str, str], window: tuple[str, str]
) -> None:
    counts = signal_metrics(db, window)
    st.caption(
        f"{counts['messages']} captured session messages · {counts['entries']} entry signals · "
        f"{counts['lifecycle']} lifecycle updates · {counts['parse_failures']} unsupported / parser failures · "
        f"{counts['other']} other · {counts['audit']} audit-only"
    )
    st.caption(
        f"Entry signals: {counts['executed']} with fills · {counts['pending']} pending without a fill · "
        f"{counts['rejected']} rejected or skipped"
    )
    st.subheader("Recent Telegram messages")
    rows = read(
        db,
        """SELECT source,message,operation,observed_at,outcome,
                  json_extract(event,'$.signal') AS signal,json_extract(event,'$.kind') AS kind
           FROM messages ORDER BY id DESC LIMIT 100""",
    )
    table(
        ("Received (IST)", "Signal", "Source", "Type", "Decision"),
        [
            [
                (clock(row["observed_at"]), "num"),
                (f"#{row['signal']}" if row["signal"] else str(row["message"]), "num"),
                (source_name(row["source"], status), ""),
                ((row["kind"] or row["operation"]).replace("_", " ").title(), ""),
                (row["outcome"], ""),
            ]
            for row in rows
        ],
        "Waiting for Telegram messages.",
    )


def display_orders(db: sqlite3.Connection, *, native_view: bool) -> None:
    st.subheader("Orders")
    orders = read(
        db,
        """SELECT t.signal,t.message,t.mode,o.created_at,o.side,o.quantity,o.price,o.status,
                  o.broker_status,o.note FROM orders o JOIN trades t ON t.id=o.trade
           ORDER BY o.rowid DESC LIMIT 150""",
    )
    table(
        (
            "Submitted (IST)",
            "Signal",
            "Side",
            "Units",
            "Limit",
            "Status",
            "Broker status",
            "Mode",
            "Detail",
        ),
        [
            [
                (clock(row["created_at"]), "num"),
                (f"#{row['signal']}" if row["signal"] else str(row["message"]), "num"),
                (row["side"], ""),
                (f"{row['quantity']:,}", "num"),
                (money(float(row["price"]) if row["price"] else None), "num"),
                (row["status"], ""),
                (row["broker_status"] or "—", ""),
                (row["mode"], "mode"),
                (row["note"] or "—", ""),
            ]
            for row in orders
        ],
        "No orders recorded.",
    )
    st.subheader("Fills")
    fills = read(
        db,
        """SELECT t.signal,t.message,t.mode,o.side,f.observed_at,f.quantity,f.price
           FROM fills f JOIN orders o ON o.id=f.order_id JOIN trades t ON t.id=o.trade
           ORDER BY f.rowid DESC LIMIT 150""",
    )
    table(
        ("Observed (IST)", "Signal", "Side", "Units", "Price", "Mode"),
        [
            [
                (clock(row["observed_at"]), "num"),
                (f"#{row['signal']}" if row["signal"] else str(row["message"]), "num"),
                (row["side"], ""),
                (f"{row['quantity']:,}", "num"),
                (money(float(row["price"])), "num"),
                (row["mode"], "mode"),
            ]
            for row in fills
        ],
        "No fills recorded.",
    )
    journal_exists = has_native_journal(db)
    if native_view and not journal_exists:
        st.info("No native Super Orders recorded.")
    if journal_exists:
        st.subheader("Super Orders and protective legs")
        legs = read(
            db,
            """SELECT t.signal,a.parent_id,l.name,l.broker_id,l.status,l.quantity,l.filled
               FROM super_order_attempts a JOIN orders o ON o.id=a.entry
               JOIN trades t ON t.id=o.trade
               LEFT JOIN super_order_legs l ON l.entry=a.entry
               ORDER BY o.rowid DESC,l.name LIMIT 150""",
        )
        table(
            (
                "Signal",
                "Parent order",
                "Leg",
                "Broker order",
                "Status",
                "Units",
                "Filled",
            ),
            [
                [
                    (f"#{row['signal']}" if row["signal"] else "—", "num"),
                    (row["parent_id"] or "Awaiting reconciliation", "num"),
                    ((row["name"] or "").replace("_", " ").title() or "—", ""),
                    (row["broker_id"] or "—", "num"),
                    (row["status"] or "Unverified", ""),
                    (
                        str(row["quantity"]) if row["quantity"] is not None else "—",
                        "num",
                    ),
                    (str(row["filled"]) if row["filled"] is not None else "—", "num"),
                ]
                for row in legs
            ],
            "No native Super Orders recorded.",
        )


def display_latency(timing: dict[str, dict[str, float | int]], mode: str) -> None:
    st.subheader("Session latency")
    if DEMO:
        st.caption(
            "Fixture replay timings in milliseconds. Synthetic benchmark runs use a separate ledger."
        )
    elif mode == "SHADOW":
        st.caption(
            "Current IST session. Acknowledgements and fills are simulated. Broker acknowledgement is unavailable in SHADOW."
        )
    else:
        st.caption(
            "Current IST session. Acknowledgement and fill measurements reflect broker observations."
        )
    rows = []
    for key, live, shadow in STAGES:
        sample = timing.get(key, {})
        values = [
            (f"{sample[stat]:,.2f}" if stat in sample else "—", "num")
            for stat in ("p50", "p95", "p99", "max")
        ]
        rows.append(
            [
                (live if mode == "LIVE" else shadow, ""),
                (f"{sample.get('samples', 0):,}", "num"),
                *values,
            ]
        )
    table(
        ("Stage", "Samples", "p50 (ms)", "p95 (ms)", "p99 (ms)", "Max (ms)"), rows, ""
    )


def routine_controls_local() -> bool:
    if (
        st.get_option("server.address") not in {"127.0.0.1", "::1"}
        or not st.get_option("server.enableCORS")
        or not st.get_option("server.enableXsrfProtection")
    ):
        return False
    port = st.get_option("server.port")
    headers = st.context.headers
    host = headers.get("host")
    # Permit direct same-origin loopback requests without trusting proxy headers.
    return (
        host in {f"127.0.0.1:{port}", f"localhost:{port}", f"[::1]:{port}"}
        and headers.get("origin") == f"http://{host}"
        and not any(
            key.lower() == "forwarded" or key.lower().startswith("x-forwarded-")
            for key in headers
        )
    )


def queue_control(path: Path, action: str, secret: str = "") -> None:
    if routine_controls_local():
        enqueue_command(path, action, secret)
        st.info("Request queued.")


def trade_actions(
    path: Path,
    *,
    online: bool,
    native_ready: bool,
    needs_live: bool,
    activates_live: bool,
    paused: bool,
    entry_state: tuple[str, str],
    secret: str,
) -> None:
    local_disabled = not online or not routine_controls_local()
    privileged_disabled = local_disabled or not secret
    resume_disabled = local_disabled or (paused and needs_live and not native_ready)
    with st.container(
        key="trade_controls",
        horizontal=True,
        vertical_alignment="center",
        width="content",
    ):
        with st.container(width="content"):
            name, reason = entry_state
            st.html(
                f'<div class="ares-admission">'
                f'<b title="{escape(reason)}">Entries {escape(name.lower())}</b></div>'
            )
        with st.container(width="content"):
            if paused and activates_live:
                disabled = resume_disabled or privileged_disabled
                with st.popover("Resume entries", disabled=disabled):
                    confirmed = st.checkbox(
                        "Confirm LIVE activation",
                        disabled=disabled,
                        key=f"confirm_resume_live_{path.stem}",
                    )
                    if (
                        st.button(
                            "Resume with LIVE", disabled=disabled or not confirmed
                        )
                        and not disabled
                        and confirmed
                    ):
                        queue_control(path, "resume", secret)
            elif (
                st.button(
                    "Resume entries" if paused else "Pause entries",
                    disabled=resume_disabled,
                )
                and not resume_disabled
            ):
                queue_control(path, "resume" if paused else "pause")
        with st.container(width="content"):
            with st.popover("Emergency exit", disabled=privileged_disabled):
                confirmed = st.checkbox(
                    "Confirm exit of ARES-owned trades", disabled=privileged_disabled
                )
                if (
                    st.button(
                        "Request emergency exit",
                        disabled=privileged_disabled or not confirmed,
                    )
                    and not privileged_disabled
                    and confirmed
                ):
                    queue_control(path, "emergency", secret)


def settings_controls(
    path: Path,
    *,
    mode: str,
    online: bool,
    native_ready: bool,
    secret: str,
) -> None:
    local_disabled = not online or not routine_controls_local()
    privileged_disabled = local_disabled or not secret
    with st.container(key="terminal_mode", width="content"):
        requested = st.radio(
            "New-entry mode",
            ("SHADOW", "LIVE"),
            index=0 if mode == "SHADOW" else 1 if mode == "LIVE" else None,
            horizontal=True,
            label_visibility="collapsed",
            width="content",
            disabled=privileged_disabled or (mode == "SHADOW" and not native_ready),
            key=f"mode_request_{path.stem}_{mode}",
        )
        if requested and requested != mode:
            disabled = privileged_disabled or (requested == "LIVE" and not native_ready)
            confirmed = requested == "SHADOW" or st.checkbox(
                "Confirm LIVE activation",
                disabled=disabled,
                key=f"confirm_mode_live_{path.stem}",
            )
            if (
                st.button("Apply mode request", disabled=disabled or not confirmed)
                and not disabled
                and confirmed
            ):
                queue_control(path, requested.lower(), secret)


def live_readiness(
    settings: Settings | None, status: dict[str, str], now: datetime, online: bool
) -> str:
    if settings is None or settings.live is None:
        return "MOM LIVE configuration unavailable."
    if not settings.normal_live_authorized or (
        not settings.native_unattended
        and settings.live.session_day != now.astimezone(IST).date()
    ):
        return "No authorization for today's session."
    if not online or status.get("native_live_enabled") != "yes":
        return "Native LIVE runtime is unavailable."
    if status.get("live_ready") == "yes":
        return ""
    return status.get("live_blocker") or "Waiting for runtime readiness checks."


def command_status(
    action: str,
    result: str | None,
    *,
    confirmable: bool,
    latest_exit: bool,
    exposure: Exposure,
    protection: str,
) -> tuple[str, str]:
    if result is None:
        return "Queued", "Waiting for the runtime to read this request."
    if result in {
        "LIVE readiness blocked",
        "invalid control authorization",
        "entry mode changed before lot request",
    }:
        return "Blocked", result
    if result != "applied" and not result.startswith("entries paused;"):
        return "Failed", result
    if action != "emergency":
        return "Completed", "Applied by the runtime."
    if not latest_exit:
        return (
            "Accepted",
            "Exit request accepted. See the latest accepted exit for current exposure.",
        )
    if confirmable and not exposure.outstanding:
        return (
            "Completed",
            "Flat confirmed for this ledger. No owned positions or outstanding orders.",
        )
    if exposure.outstanding and (
        result.startswith("entries paused;")
        or protection.startswith("Native exit requested")
    ):
        return "Blocked", protection if protection.startswith(
            "Native exit requested"
        ) else result
    if not confirmable:
        return (
            "Accepted",
            "Flat status is unconfirmed. Waiting for a current heartbeat and account evidence.",
        )
    return (
        "Accepted",
        "Exit request accepted. Owned exposure or outstanding orders remain.",
    )


def display_commands(
    commands: list[dict[str, Any]],
    exposure: Exposure,
    status: dict[str, str],
    *,
    online: bool,
    native_view: bool,
) -> None:
    if not commands:
        return
    confirmable = online and (
        not native_view
        or (
            status.get("native_live_enabled") == "yes"
            and status.get("reconciliation") == "verified"
        )
    )
    latest_exit = True
    rows = []
    for item in commands:
        action, result = item["action"], item["result"]
        label = "Emergency exit" if action == "emergency" else action.title()
        if action.startswith("lots:"):
            requested_mode, separator, value = action.removeprefix("lots:").partition(
                ":"
            )
            label = f"{requested_mode} lots → {value}" if separator else "Lot request"
        state, detail = command_status(
            action,
            result,
            confirmable=confirmable,
            latest_exit=latest_exit,
            exposure=exposure,
            protection=status.get("native_protection", ""),
        )
        if action == "emergency" and (
            result == "applied" or (result and result.startswith("entries paused;"))
        ):
            latest_exit = False
        rows.append(
            [
                (
                    datetime.fromtimestamp(item["created"], IST).strftime(
                        "%d %b %H:%M:%S"
                    ),
                    "num",
                ),
                (label, ""),
                (state, ""),
                (detail, ""),
            ]
        )
    st.subheader("Recent commands")
    table(("Requested (IST)", "Action", "State", "Evidence"), rows, "")


def session_equity(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], float]:
    """Session closes for the chart, gross drawdown at every realized fill."""
    daily: dict[str, dict[str, Any]] = {}
    total = peak = drawdown = 0.0
    for row in rows:
        day = clock(row["observed_at"], "%Y-%m-%d")
        total += row["gross"]
        peak = max(peak, total)
        drawdown = min(drawdown, total - peak)
        point = daily.setdefault(day, {"day": day, "Daily": 0.0})
        point["Daily"] += row["gross"]
        point["Gross"] = total
    return list(daily.values()), drawdown


def history_chart(rows: list[dict[str, Any]], *, equity: bool) -> None:
    spec: dict[str, Any] = {
        "height": 174,
        "background": "transparent",
        "data": {"values": rows},
        "config": {
            "axis": {
                "labelColor": "#b1bac7",
                "gridColor": "#22262d",
                "domain": False,
                "ticks": False,
                "labelPadding": 8,
            },
            "view": {"stroke": None},
        },
        "mark": {"type": "line", "point": True, "strokeWidth": 2}
        if equity
        else {
            "type": "bar",
            "width": min(38, 320 // len(rows)) if len(rows) < 12 else {"band": 0.58},
        },
        "encoding": {
            "x": {
                "field": "day",
                "type": "ordinal",
                "sort": "ascending",
                "title": None,
                "axis": {
                    "labelExpr": "timeFormat(timeParse(datum.label, '%Y-%m-%d'), '%d %b')",
                    "labelAngle": 0,
                    "labelOverlap": True,
                    "grid": False,
                },
            },
            "y": {
                "field": "Gross" if equity else "Daily",
                "type": "quantitative",
                "title": None,
                "axis": {"format": ",.0f"},
            },
            "color": {"value": "#89c5fa"}
            if equity
            else {
                "condition": {"test": "datum.Daily < 0", "value": "#df858a"},
                "value": "#66bb9b",
            },
            "tooltip": [
                {"field": "day", "type": "nominal", "title": "Session (IST)"},
                {
                    "field": "Gross" if equity else "Daily",
                    "type": "quantitative",
                    "format": ",.2f",
                },
            ],
        },
    }
    st.vega_lite_chart(spec=spec, width="stretch", theme=None)


def research_metrics(
    db: sqlite3.Connection, window: tuple[str, str]
) -> dict[str, int | float]:
    """Count unique Telegram posts by publication, entries by open and P&L by close."""
    result: dict[str, int | float] = {
        "Messages captured": 0,
        "Entry candidates": 0,
        "Rejected / ambiguous": 0,
        "SHADOW trades": 0,
        "SHADOW P&L": 0.0,
    }
    if not db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='provider_threads'"
    ).fetchone():
        return result
    rows = read(
        db,
        """SELECT t.category,t.parent,m.raw,m.outcome,s.state
        FROM provider_threads t JOIN messages m ON m.id=(
          SELECT min(id) FROM messages WHERE source=t.source AND message=t.message AND operation<>'delete')
        LEFT JOIN simulations s ON s.source=t.source AND s.root=t.message
        WHERE t.source=? AND julianday(m.sent_at)>=julianday(?) AND julianday(m.sent_at)<julianday(?)""",
        (JITU, *window),
    )
    candidates = [
        r
        for r in rows
        if r["parent"] is None and r["category"] in ("entry", "conditional")
    ]
    result["Messages captured"] = len(rows)
    result["Entry candidates"] = len(candidates)
    result["Rejected / ambiguous"] = sum(
        r["state"] == "BLOCKED"
        or (r["state"] is None and "audit only" not in r["outcome"])
        for r in candidates
    )
    result["SHADOW trades"] = db.execute(
        "SELECT count(*) FROM simulations WHERE source=? AND opened>=? AND opened<?",
        (JITU, *window),
    ).fetchone()[0]
    result["SHADOW P&L"] = sum(r["gross"] for r in simulation_rows(db, window))
    return result


def simulation_rows(
    db: sqlite3.Connection, window: tuple[str, str], *, active: bool = False
) -> list[dict[str, Any]]:
    if not db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='simulations'"
    ).fetchone():
        return []
    where = (
        "state IN ('OPEN','EXIT')"
        if active
        else "state='CLOSED' AND closed>=? AND closed<?"
    )
    return read(
        db,
        f"""SELECT *,closed AS observed_at,round((CAST(sell AS REAL)-CAST(buy AS REAL))*units,2) AS gross
      FROM simulations WHERE {where} ORDER BY closed,root""",
        () if active else window,
    )


def paper_table(rows: list[dict[str, Any]]) -> list[list[tuple[str, str]]]:
    output = []
    for r in rows:
        pnl = r["gross"]
        values = [
            str(r["root"]),
            JITU_NAME,
            r["label"],
            r["expiry"],
            str(r["units"]),
            str(r["units"]),
            money(float(r["buy"])),
            "—",
            money(float(r["stop"])),
            money(float(r["target"])) if r["target"] else "Trailing",
            money(float(r["sell"])) if r["sell"] else "—",
            money(pnl, signed=True),
            r["state"],
            r["reason"],
            clock(r["opened"]),
            clock(r["closed"]),
            "SHADOW",
        ]
        output.append(
            [(s, pnl_class(pnl) if i == 11 else "") for i, s in enumerate(values)]
        )
    return output


def provider_controls(
    path: Path,
    status: dict[str, str],
    online: bool,
    secret: str,
    span_lots: int,
    authorized: bool,
    span_pnl: float,
    jitu_pnl: float,
    span_mode: str,
    offline_sizing_safe: bool,
) -> None:
    local = routine_controls_local()
    online_control = online and bool(secret) and local
    sizing_disabled = not local or not (online_control or offline_sizing_safe)
    entries_disabled = not online_control
    for provider, label, pnl in (
        ("span", SPAN_NAME, span_pnl),
        ("jitu", JITU_NAME, jitu_pnl),
    ):
        span = provider == "span"
        style = status.get(provider + "_style", "fixed")
        state = status.get(provider + "_enabled", "on")
        default = (
            span_lots if span else int(status.get("jitu_fixed", str(DEFAULT_JITU_LOTS)))
        )
        current = (
            int(status.get(provider + "_capital", "0"))
            if style == "capital"
            else default
        )
        prefix = f"{path.stem}_{provider}_{style}_{state}_{current}"
        with st.container(key=f"provider_{provider}"):
            identity, permission, editor, performance = st.columns(
                [1.45, 1.1, 1.25, 1.25], vertical_alignment="center"
            )
            mode = (
                ("LIVE authorized" if authorized else "SHADOW")
                if span
                else (
                    "SHADOW only"
                    if not models.JITU_LIVE_AUTHORIZED
                    else "LIVE eligible"
                )
            )
            with identity:
                st.html(
                    f'<div class="provider-name">{label}<small>{mode}</small></div>'
                )
            with permission:
                st.html(
                    '<span class="entry-state">'
                    + ("Entries allowed" if state == "on" else "Entries paused")
                    + "</span>"
                )
            with editor:
                summary = (
                    f"Funds · ₹{current:,}"
                    if style == "capital"
                    else f"Fixed · {current} {'lot' if current == 1 else 'lots'}"
                )
                with st.popover(summary):
                    st.markdown(f"**{label}**")
                    enabled = st.checkbox(
                        "Entries",
                        value=state == "on",
                        key=prefix + "enabled",
                        disabled=entries_disabled,
                    )
                    choice = st.selectbox(
                        label + " sizing",
                        ["Fixed lots", "Dedicated funds"],
                        index=int(style == "capital"),
                        key=prefix + "s",
                        disabled=sizing_disabled,
                    )
                    capital = choice == "Dedicated funds"
                    new = "capital" if capital else "fixed"
                    if capital and provider == "span":
                        saved_capital = status.get(
                            "span_capital", str(int(MIN_SPAN_CAPITAL))
                        )
                        try:
                            saved_value = int(saved_capital)
                        except ValueError:
                            saved_value = int(MIN_SPAN_CAPITAL)
                        amount = st.slider(
                            "Dedicated capital (₹) · min ₹25,000 · max ₹2,00,000",
                            min_value=int(MIN_SPAN_CAPITAL),
                            max_value=int(MAX_SPAN_CAPITAL),
                            value=min(
                                max(saved_value, int(MIN_SPAN_CAPITAL)),
                                int(MAX_SPAN_CAPITAL),
                            ),
                            step=1000,
                            key=prefix + new,
                            disabled=sizing_disabled,
                            format="₹%d",
                        )
                        if not valid_span_capital(saved_capital):
                            st.warning(
                                "Saved allocation is outside the allowed range. Apply a valid allocation before new entries."
                            )
                        if offline_sizing_safe:
                            st.caption(
                                "Offline sizing changes save now and apply to future entries after the next collector start."
                            )
                    else:
                        amount = st.number_input(
                            "Allocated capital (₹)" if capital else "Lots",
                            1,
                            999999999 if capital else 100,
                            int(status.get(provider + "_capital", "1"))
                            if capital
                            else default,
                            key=prefix + new,
                            disabled=sizing_disabled,
                            step=1,
                        )
                    requested_state = enabled if online_control else state
                    changed = (new, amount, requested_state) != (
                        style,
                        current,
                        state == "on",
                    )
                    if changed:
                        st.caption("Current · " + summary.split(" · ")[1])
                    if st.button(
                        "Apply",
                        key=prefix + "apply",
                        disabled=sizing_disabled or not changed,
                    ):
                        action = f"provider:{provider}:{requested_state}:{new}:{amount}"
                        if online_control:
                            queue_control(path, action, secret)
                        else:
                            db = Ledger(path)
                            try:
                                result = configure(db, action)
                            finally:
                                db.db.close()
                            if result == "applied":
                                st.toast("Sizing saved for the next collector start.")
                                st.rerun()
                            else:
                                st.error(result)
            with performance:
                caption = (
                    "LIVE gross"
                    if span and span_mode == "LIVE"
                    else "SHADOW · simulated gross"
                )
                st.html(
                    f'<div class="provider-total {pnl_class(pnl)}">{money(pnl, signed=True)}<small>{caption}</small></div>'
                )


def analytics(
    db: sqlite3.Connection,
    now: datetime,
    mode: str,
    status: dict[str, str],
    marks: dict[str, float],
    index: Instruments | None,
    account_key: str,
) -> None:
    today = now.astimezone(IST).date()
    start = today - timedelta(days=29)
    date_col, mode_col, provider_col = st.columns([1.5, 1, 1])
    with provider_col:
        selected_provider = st.selectbox(
            "Provider",
            ["All Providers", SPAN_NAME, JITU_NAME],
            key=f"provider_{account_key}",
        )
    with date_col:
        selected = st.date_input(
            "Trading dates",
            (start, today),
            max_value=today,
            key=f"dates_{account_key}",
        )
    shadow_only = selected_provider == JITU_NAME and not models.JITU_LIVE_AUTHORIZED
    with mode_col:
        preference = f"analytics_preference_{account_key}"
        selected_mode = (
            "SHADOW"
            if shadow_only
            else st.radio(
                "Execution records",
                ("SHADOW", "LIVE"),
                index=int(st.session_state.get(preference, mode) == "LIVE"),
                horizontal=True,
                key=f"analytics_mode_{account_key}",
            )
        )
        if shadow_only:
            st.caption("SHADOW only")
        else:
            st.session_state[preference] = selected_mode
    if not isinstance(selected, tuple) or len(selected) != 2:
        st.caption("Select a start and end date.")
        return
    window = date_window(*selected)
    paper = (
        simulation_rows(db, window)
        if selected_mode == "SHADOW" and selected_provider != SPAN_NAME
        else []
    )
    span = selected_provider != JITU_NAME

    def include(source: int) -> bool:
        return selected_provider == "All Providers" or (source == JITU) == (not span)

    fills = [
        f for f in realized_fills(db, selected_mode, window) if include(f["source"])
    ]
    fills.extend(paper)
    fills.sort(key=lambda row: row["observed_at"])
    daily, drawdown = session_equity(fills)
    closed = read(
        db,
        """WITH last_exits AS (
             SELECT o.trade,max(f.observed_at) AS at
             FROM orders o JOIN fills f ON f.order_id=o.id WHERE o.side='SELL' GROUP BY o.trade
           )
           SELECT t.source,round((t.avg_sell-t.avg_buy)*t.sold,2) AS gross
           FROM ownership t JOIN last_exits x ON x.trade=t.id
           WHERE t.mode=? AND t.state='CLOSED' AND x.at>=? AND x.at<?""",
        (selected_mode, *window),
    )
    closed = [c for c in closed if include(c["source"])] + paper
    wins = [r["gross"] for r in closed if r["gross"] > 0]
    losses = [r["gross"] for r in closed if r["gross"] < 0]
    total = daily[-1]["Gross"] if daily else 0.0
    summary = (
        (
            "Simulated gross P&L"
            if selected_mode == "SHADOW"
            else "Realized gross P&L",
            money(total, signed=True),
        ),
        ("Maximum drawdown · gross", money(drawdown, signed=True) if fills else "—"),
        (
            "Profit factor · gross",
            f"{sum(wins) / abs(sum(losses)):.2f}" if losses else "—",
        ),
        (
            "Expectancy · gross",
            money(sum(r["gross"] for r in closed) / len(closed), signed=True)
            if closed
            else "—",
        ),
    )
    st.html(
        '<section class="ares-summary ares-analytics-summary" aria-label="Performance metrics">'
        + "".join(
            f"<div><span>{escape(label)}</span><strong>{escape(value)}</strong></div>"
            for label, value in summary
        )
        + "</section>"
    )
    win_rate = f"{len(wins) / len(closed):.1%}" if closed else "—"
    st.html(
        f'<div class="stats-line"><b>{selected_mode}</b> &nbsp; · &nbsp; {len(closed)} closed &nbsp; · &nbsp; Win rate {win_rate} &nbsp; · &nbsp; Avg win {money(sum(wins) / len(wins) if wins else None, signed=True)} &nbsp; · &nbsp; Avg loss {money(sum(losses) / len(losses) if losses else None, signed=True)}</div>'
    )
    if daily:
        cumulative_col, daily_col = st.columns([1.4, 1])
        with cumulative_col:
            st.subheader(
                "Cumulative simulated P&L"
                if selected_mode == "SHADOW"
                else "Cumulative realized P&L"
            )
            history_chart(daily, equity=True)
        with daily_col:
            st.subheader("Daily gross P&L")
            history_chart(daily, equity=False)
    else:
        st.caption("No realized fills in this selection.")
    if selected_provider == JITU_NAME or (
        selected_provider == "All Providers" and selected_mode == "SHADOW"
    ):
        metrics = research_metrics(db, window)
        st.subheader(f"{JITU_NAME} · research")
        st.html(
            '<section class="ares-summary" aria-label="Jitu capture and simulation">'
            + "".join(
                f"<div><span>{escape(label)}</span><strong>{money(value, signed=True) if label.endswith('P&L') else value}</strong></div>"
                for label, value in metrics.items()
            )
            + "</section>"
        )
    st.subheader("Trade history")
    trades = trade_rows(
        db, status, marks, index, closed_window=window, mode=selected_mode
    )
    trades = [
        t
        for t in trades
        if selected_provider == "All Providers" or t[1][0] == selected_provider
    ] + paper_table(paper)
    table(
        (
            "Provider",
            "Instrument",
            "Units",
            "Entry",
            "Exit",
            "Exit reason",
            "Gross P&L",
            "Exit (IST)",
        ),
        [[row[i] for i in (1, 2, 4, 6, 10, 13, 11, 15)] for row in trades],
        "No completed trades in this range.",
    )
    if span:
        with st.expander("Spanquant execution latency"):
            display_latency(session_latency(db, selected_mode, window), selected_mode)


@st.fragment(run_every=timedelta(seconds=2))
def native_execution_details(path: Path, quote_age: float) -> None:
    # Each fragment rerun owns its connection and reads a fresh snapshot.
    with closing(connect_db(path, read_only=True)) as db:
        db.execute("BEGIN")
        if "parity" not in {row[1] for row in db.execute("PRAGMA table_info(trades)")}:
            return
        rows = read(
            db,
            """
            SELECT t.*, s.quantity AS stop_quantity, s.trigger_price AS stop_trigger,
                s.price AS stop_price, s.pending_quantity, s.pending_price, s.pending_trigger,
                s.status AS stop_status, s.broker_status AS stop_broker_status, s.cancel_sent,
                coalesce((SELECT sum(f.quantity) FROM fills f WHERE f.order_id=s.id),0) AS stop_filled,
                r.status AS regular_status,
                coalesce((SELECT sum(f.quantity) FROM fills f JOIN orders o ON o.id=f.order_id
                          WHERE o.trade=t.id AND o.t1_tranche=1),0) AS t1_filled
            FROM ownership t
            LEFT JOIN orders s ON s.trade=t.id AND s.trigger_price IS NOT NULL
                AND s.status IN ('PREPARED','SENDING','OPEN','UNCERTAIN')
            LEFT JOIN orders r ON r.trade=t.id AND r.trigger_price IS NULL
                AND r.status IN ('PREPARED','SENDING','OPEN','UNCERTAIN')
            WHERE t.parity=1 AND (t.remaining<>0 OR s.id IS NOT NULL OR r.id IS NOT NULL)
            ORDER BY t.opened_at""",
        )
        if not rows:
            return
        status = dict(
            db.execute(
                """SELECT key,value FROM status
                   WHERE key IN ('heartbeat','runtime','reconciliation','reconciliation_verified_at')"""
            )
        )
        now = datetime.now(UTC)
        online = collector_online(status, now)
        broker_fresh = (
            online
            and status.get("reconciliation") == "verified"
            and fresh(status.get("reconciliation_verified_at"), now, 8)
        )
        marks = fresh_marks(db, now, quote_age, online)
    with st.expander("TALOS execution", expanded=True):
        details = []
        for row in rows:
            confirmed = (
                broker_fresh
                and row["stop_status"] == "OPEN"
                and row["stop_broker_status"] in {"PENDING", "OPEN", "PART_TRADED"}
                and not row["cancel_sent"]
                and row["pending_quantity"] is None
            )
            units = row["stop_quantity"] - row["stop_filled"] if confirmed else 0
            stop = (
                f"{units} @ {money(float(row['stop_trigger']))} / {money(float(row['stop_price']))}"
                if confirmed
                else "Unconfirmed"
            )
            amendment = (
                f"PUT uncertain · {row['pending_quantity']} @ {row['pending_trigger']} / {row['pending_price']}"
                if row["pending_quantity"] is not None
                else ""
            )
            avg = row["avg_buy"]
            be = bool(
                confirmed
                and units >= row["remaining"]
                and avg is not None
                and Decimal(row["stop_trigger"])
                >= round_tick(Decimal(str(avg)), Decimal(row["tick"]))
            )
            floor = " · T2 exit pending" if row["highest_milestone"] >= 2 else ""
            mark = marks.get(row["security"])
            realized = (
                ((row["avg_sell"] or avg) - avg) * row["sold"]
                if avg is not None
                else None
            )
            unrealized = (
                (mark - avg) * row["remaining"]
                if mark is not None and avg is not None
                else None
            )
            details.append(
                [
                    (
                        f"#{row['signal'] or row['message']} · {row['remaining']} units",
                        "",
                    ),
                    (stop, "num"),
                    (str(max(0, row["remaining"] - units)), "num"),
                    (
                        f"T1 {row['t1_filled']} filled · BE {'confirmed' if be else 'unconfirmed'}{floor}",
                        "",
                    ),
                    (
                        f"ATR {row['locked_option_sl']}"
                        if row["atr_active"] and row["locked_option_sl"]
                        else "—",
                        "",
                    ),
                    (
                        " · ".join(
                            str(item)
                            for item in (
                                row["exit_kind"]
                                or ("Close requested" if row["close_all"] else ""),
                                f"attempt {row['exit_attempt']}"
                                if row["exit_attempt"]
                                else "",
                                row["regular_status"],
                                amendment,
                                row["note"],
                            )
                            if item
                        )
                        or "—",
                        "",
                    ),
                    (
                        f"{money(realized, signed=True)} / {money(unrealized, signed=True)}",
                        "num",
                    ),
                ]
            )
        table(
            (
                "Signal / owned",
                "SL units @ trigger / limit",
                "Without confirmed SL",
                "Milestones",
                "ATR target",
                "Exit / recovery",
                "Gross realized / open",
            ),
            details,
            "",
        )


def monitor() -> None:
    with st.container(key="masthead"):
        brand_col, account_col, runtime_col, settings_col = st.columns(
            [0.8, 1.65, 4.5, 0.95], gap="small", vertical_alignment="center"
        )
        with brand_col:
            st.html(
                '<header class="ares-brand"><h1>ARES</h1>'
                + ("<span>FIXTURE REPLAY</span>" if DEMO else "")
                + "</header>"
            )
        with account_col:
            native_view = (
                not DEMO
                and st.selectbox(
                    "Account ledger",
                    ("Original SHADOW", "MOM · INTRADAY"),
                    index=1,
                    label_visibility="collapsed",
                )
                == "MOM · INTRADAY"
            )
    path = (
        ROOT / "data/demo.sqlite3"
        if DEMO
        else NATIVE_PATH
        if native_view
        else SHADOW_PATH
    )
    settings = None
    config_error = ""
    if not DEMO:
        try:
            settings = load_settings(native=native_view)
        except (OSError, ValueError) as exc:
            config_error = str(exc)
    if not path.is_file():
        with runtime_col:
            header("—", False)
        st.info("Waiting for the ARES ledger.")
        return
    quote_age = settings.quote_age if settings else 3.0
    index = None if DEMO else load_index()
    with closing(connect_db(path, read_only=True)) as db:
        db.execute("BEGIN")
        status = dict(
            db.execute("SELECT key,value FROM status WHERE key!='dhan_account'")
        )
        now = datetime.now(UTC)
        mode = status.get("mode", "—")
        online = collector_online(status, now)
        window = session_window(now)
        running_policy = (
            (settings.live if mode == "LIVE" else settings.shadow)
            if settings and online and mode in {"SHADOW", "LIVE"}
            else None
        )
        performance_mode = "LIVE" if native_view else "SHADOW"
        exposure = account_exposure(db)
        marks = fresh_marks(db, now, quote_age, online)
        entry_state = admission(status, online, now, running_policy)
        health = health_rows(
            status, online, exposure.contracts, frozenset(marks), entry_state
        )
        active_configuration = (
            config_rows(settings, mode, index, status, db, now)
            if online and mode in {"SHADOW", "LIVE"}
            else []
        )
        offline_shadow_configuration = (
            config_rows(settings, "SHADOW", index, status, db, now)
            if not online and not native_view and settings
            else []
        )
        staged_configuration = (
            config_rows(settings, "LIVE", index, status, db, now)
            if native_view
            and settings
            and settings.live
            and (not online or mode != "LIVE")
            else []
        )
        sizing_mode = mode if running_policy else "LIVE" if native_view else "SHADOW"
        sizing_policy = (
            running_policy or (settings.live if native_view else settings.shadow)
            if settings
            else None
        )
        commands = read(
            db,
            "SELECT action,result,created FROM commands ORDER BY rowid DESC LIMIT 20",
        )
        live_blocker = (
            live_readiness(settings, status, now, online) if native_view else ""
        )
        native_ready = native_view and not live_blocker
        live_pending = native_view and status.get("startup_live_pending") == "yes"
        market_open = market_is_open(now)
        secret = load_secrets().control
        with runtime_col:
            header(mode, online, health, market_open)
        with settings_col:
            with st.popover("Settings"):
                st.subheader(
                    f"Active configuration · {mode}"
                    if active_configuration
                    else "Configured SHADOW policy"
                    if offline_shadow_configuration
                    else "Active trading configuration"
                )
                table(
                    ("Setting", "Value"),
                    [
                        [(label, ""), (value, "")]
                        for label, value in active_configuration
                        or offline_shadow_configuration
                    ],
                    "No active runtime configuration.",
                )
                if staged_configuration:
                    st.subheader("Staged LIVE configuration")
                    table(
                        ("Setting", "Value"),
                        [
                            [(label, ""), (value, "")]
                            for label, value in staged_configuration
                        ],
                        "",
                    )
                if native_view and settings and settings.live:
                    verification = (
                        "Verified" if settings.normal_live_verified else "Pending"
                    )
                    st.caption(f"Broker lifecycle verification · {verification}")
                with st.expander("Control history"):
                    display_commands(
                        commands,
                        exposure,
                        status,
                        online=online,
                        native_view=native_view,
                    )
                with st.expander("Signals and diagnostics"):
                    if config_error:
                        st.error(config_error)
                    if native_view:
                        st.caption(
                            f"LIVE readiness blocked: {live_blocker}"
                            if live_blocker
                            else "LIVE readiness checks passed."
                        )
                        if settings and settings.native_startup_live:
                            st.caption(
                                "Startup at 08:30 IST on verified NSE sessions. "
                                "LIVE eligible after the exchange opens."
                                if settings.native_unattended
                                else "Startup request: LIVE at 08:30 IST weekdays"
                            )
                        contract = (
                            "upstream payload approved in configuration"
                            if settings and settings.talos_broker_verified
                            else "payload approval gate closed"
                        )
                        st.caption(
                            f"Dhan contract: {contract}. "
                            f"{status.get('native_order_access', 'Order access unconfirmed')}"
                        )
                    if exposure.outstanding:
                        display_exposure(exposure)
                    display_signals(db, status, window)
                    health_panel("Execution diagnostics", health)
                    progress = [
                        ("Runtime revision", status.get("runtime_revision", "—")),
                        (
                            "PID / session",
                            f"{status.get('runtime_pid', '—')} / {status.get('runtime_session', '—')}",
                        ),
                        (
                            "Last Telegram push (IST)",
                            clock(status.get("telegram_last_delivery")),
                        ),
                        (
                            "Telegram recovery",
                            status.get(
                                "telegram_gap_check", "No history probe observed"
                            ),
                        ),
                        ("Order updates", status.get("order_stream", "—")),
                        (
                            "Last order update (IST)",
                            clock(status.get("order_stream_observed_at")),
                        ),
                        (
                            "Last verified reconciliation (IST)",
                            clock(status.get("reconciliation_verified_at")),
                        ),
                        (
                            "Last dispatcher pass (IST)",
                            clock(status.get("dispatcher_at")),
                        ),
                        (
                            "Unconfirmed native protection",
                            status.get("unprotected_positions", "Unknown"),
                        ),
                    ]
                    table(
                        ("Evidence", "Value"),
                        [[(label, ""), (value, "")] for label, value in progress],
                        "",
                    )
                    pending_exits = read(
                        db,
                        """SELECT signal, security, remaining, note FROM ownership
                           WHERE (close_all=1 OR exit_target>sold) AND remaining>0
                           ORDER BY opened_at""",
                    )
                    if pending_exits:
                        table(
                            ("Outstanding exit", "Contract", "Units", "Recovery"),
                            [
                                [
                                    (str(row["signal"] or "—"), ""),
                                    (str(row["security"]), ""),
                                    (str(row["remaining"]), "num"),
                                    (row["note"] or "Awaiting broker confirmation", ""),
                                ]
                                for row in pending_exits
                            ],
                            "",
                        )
                with st.expander("Order details"):
                    display_orders(db, native_view=native_view)
                if native_view:
                    native_execution_details(path, quote_age)
        tabs = st.tabs(TABS)
        with tabs[0]:
            positions = trade_rows(
                db, status, marks, index, open_only=True
            ) + paper_table(simulation_rows(db, window, active=True))
            daily_summary(db, performance_mode, window, positions)
            with st.container(
                key="terminal_controls", horizontal=True, vertical_alignment="center"
            ):
                settings_controls(
                    path,
                    mode=mode,
                    online=online,
                    native_ready=native_ready,
                    secret=secret,
                )
                trade_actions(
                    path,
                    online=online,
                    native_ready=native_ready,
                    needs_live=live_pending or mode == "LIVE",
                    activates_live=live_pending and mode != "LIVE",
                    paused=status.get("paused") == "true",
                    entry_state=entry_state,
                    secret=secret,
                )
            if config_error:
                st.error("Trading configuration unavailable. See Settings.")
            if (
                market_open
                and (live_pending or mode == "LIVE")
                and live_blocker
                and live_blocker != "outside the configured LIVE entry session"
            ):
                st.warning("LIVE entries blocked. See Settings.")
            for label, state, _ in health:
                if label in {"Telegram", "Dhan"} and state == "Failed":
                    st.warning(f"{label} unavailable. See Settings.")
                if label == "Market data" and state == "Stale" and exposure.outstanding:
                    st.warning("Quotes are stale for an active contract.")
            if native_view:
                if recovery := status.get("talos_session_recovery"):
                    st.error(recovery)
                if status.get("native_protection", "").startswith(
                    "Native exit requested"
                ):
                    st.warning(status["native_protection"])
            if status.get("span_enabled") == "off":
                st.warning("Spanquant entries paused by provider control.")
            span_lots = (
                effective_fixed_lots(settings.live, settings, "LIVE", status)
                if live_pending and native_view and settings and settings.live
                else effective_fixed_lots(sizing_policy, settings, sizing_mode, status)
                if sizing_policy
                else int(status.get("span_fixed", "2"))
            )
            provider_controls(
                path,
                status,
                online,
                secret,
                span_lots,
                bool(
                    native_view
                    and settings
                    and settings.native_startup_live
                    and settings.live
                    and settings.live.confirmed
                ),
                sum(
                    f["gross"]
                    for f in realized_fills(db, performance_mode, window)
                    if f["source"] != JITU
                ),
                sum(f["gross"] for f in simulation_rows(db, window)),
                performance_mode,
                not online
                and offline_shutdown_flat(
                    path.parent / "connected-session.json",
                    "native" if native_view else "shadow",
                ),
            )
            history = trade_rows(
                db, status, marks, index, closed_window=window, mode=performance_mode
            )
            if performance_mode == "LIVE":
                history += trade_rows(
                    db, status, marks, index, closed_window=window, mode="SHADOW"
                )
            history += paper_table(simulation_rows(db, window))
            overview(positions, sorted(history, key=lambda r: r[15][0], reverse=True))
        with tabs[1]:
            analytics(db, now, performance_mode, status, marks, index, path.stem)


st.set_page_config(page_title="ARES Trading System", layout="wide")
st.html(
    f"<style>{Path(__file__).with_suffix('.css').read_text(encoding='utf-8')}</style>"
)
monitor()
