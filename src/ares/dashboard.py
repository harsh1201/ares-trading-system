"""Read-only Streamlit terminal over the ARES ledger."""

import hmac
import os
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime, time, timedelta
from decimal import InvalidOperation
from html import escape
from pathlib import Path
from typing import Any

import streamlit as st

from ares.config import ROOT, Policy, Settings, load_secrets, load_settings
from ares.instruments import Instruments
from ares.ledger import connect_db, enqueue_command
from ares.models import IST
from ares.statistics import distribution

DEMO = os.environ.get("ARES_DASHBOARD_DEMO") == "1"
CONNECTED = os.environ.get("ARES_CONNECTED_SHADOW") == "1"
NATIVE_LIVE_VIEW = os.environ.get("ARES_NATIVE_LIVE_DASHBOARD") == "1"
PATH = ROOT / (
    "data/demo.sqlite3"
    if DEMO
    else "data/ares-native.sqlite3"
    if NATIVE_LIVE_VIEW
    else "data/ares.sqlite3"
)
TABS = (
    "Overview",
    "Trades",
    "Signals",
    "Orders and fills",
    "Performance and latency",
    "Settings and controls",
)
DISPATCH = "local_receipt_to_dispatch"
STAGES = (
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
SIGNAL_KINDS = ("entry", "info", "stop_update", "exit", "partial_exit")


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


def clock(value: str | None, pattern: str = "%d %b %H:%M:%S") -> str:
    parsed = timestamp(value)
    return parsed.astimezone(IST).strftime(pattern) if parsed else "—"


def money(value: float | None, *, signed: bool = False) -> str:
    if value is None:
        return "—"
    sign = "−" if value < 0 else "+" if signed and value > 0 else ""
    return f"{sign}₹{abs(value):,.2f}"


def pnl_class(value: float | None) -> str:
    return (
        "gain"
        if value is not None and value > 0
        else "loss"
        if value is not None and value < 0
        else ""
    )


def session_window(now: datetime) -> tuple[str, str]:
    opening = datetime.combine(now.astimezone(IST).date(), time.min, tzinfo=IST)
    return opening.astimezone(UTC).isoformat(), (
        opening + timedelta(days=1)
    ).astimezone(UTC).isoformat()


def admission(status: dict[str, str], online: bool) -> tuple[str, str]:
    plan = status.get("shadow_plan", "")
    if not online:
        return "Unavailable", "Engine heartbeat is missing or stale."
    if status.get("paused") == "true":
        return "Paused", "New entries are paused."
    if plan.startswith("capture only"):
        return "Capture only", plan.removeprefix("capture only: ").capitalize()
    if status.get("mode") == "LIVE" and status.get("live_ready") != "yes":
        return "Blocked", "LIVE readiness or reconciliation is incomplete."
    if status.get("mode") not in {"SHADOW", "LIVE"}:
        return "Waiting", "Execution state has not been published."
    return (
        "Enabled",
        "Entry admission is enabled. Each order still requires a fresh quote.",
    )


def health_rows(
    status: dict[str, str],
    now: datetime,
    quote_age: float,
    online: bool,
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
            else status.get("channel", "Telegram session authenticated.")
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

    if quotes == "fresh fixture depth":
        quote_state, quote_detail = "Fixture", "Synthetic order book."
    elif "failed" in data or quotes.startswith(("Dhan", "HTTP")):
        quote_state, quote_detail = "Failed", data if "failed" in data else quotes
    elif "fresh executable books" in quotes:
        valid = not quotes.startswith("0/") and fresh(
            status.get("quotes_observed_at"), now, quote_age
        )
        quote_state = "Verified" if valid else "Stale"
        quote_detail = quotes if valid else "No fresh executable quotes are available."
    elif quotes == "waiting for a contract":
        quote_state, quote_detail = (
            "Waiting",
            "Quote feed is idle until a contract is tracked.",
        )
    else:
        quote_state, quote_detail = (
            "Waiting",
            data or quotes or "Waiting for a quote feed.",
        )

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
    current, reason = admission(status, online)
    ready = "Waiting"
    if current != "Enabled":
        ready = "Blocked"
    elif telegram_state in {"Connected", "Fixture"} and quote_state in {
        "Verified",
        "Fixture",
    }:
        ready = "Verified"
    if ready == "Waiting":
        reason = "Waiting for a connected source and fresh quote coverage."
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
            (label, "Stale" if state in {"Connected", "Verified"} else state, detail)
            for label, state, detail in rows
        ]
    return rows


def session_metrics(
    db: sqlite3.Connection,
    mode: str,
    window: tuple[str, str],
) -> tuple[float | None, int, int, int, int]:
    positions = read(
        db,
        """SELECT COUNT(*) FILTER (WHERE remaining>0) AS open,
                  COUNT(*) FILTER (WHERE state='CLOSED' AND sold>0 AND EXISTS (
                      SELECT 1 FROM orders o JOIN fills f ON f.order_id=o.id
                      WHERE o.trade=ownership.id AND o.side='SELL' AND f.observed_at>=? AND f.observed_at<?
                  )) AS closed
           FROM ownership WHERE mode=?""",
        (*window, mode),
    )[0]
    pnl = read(
        db,
        """WITH session_orders AS (
               SELECT o.id, t.fee,
                      SUM(CASE WHEN o.side='SELL' THEN f.quantity *
                          (CAST(f.price AS REAL) - t.avg_buy) ELSE 0 END) AS realized
               FROM fills f JOIN orders o ON o.id=f.order_id JOIN ownership t ON t.id=o.trade
               WHERE t.mode=? AND f.observed_at>=? AND f.observed_at<?
               GROUP BY o.id
           ) SELECT SUM(realized-CAST(fee AS REAL)) AS net FROM session_orders""",
        (mode, *window),
    )[0]["net"]
    signals = read(
        db,
        """WITH decisions AS (
               SELECT m.source,m.message,MAX(CASE WHEN
                   m.outcome IN ('provider update recorded','full exit requested','partial exit requested')
                   OR (m.outcome='entry prepared' AND NOT EXISTS (
                       SELECT 1 FROM orders o WHERE o.trade=m.trade AND o.side='BUY'
                       AND o.status IN ('SKIPPED','CANCELLED','REJECTED','EXPIRED')
                       AND NOT EXISTS (SELECT 1 FROM fills f WHERE f.order_id=o.id)
                   ))
               THEN 1 ELSE 0 END) AS accepted
               FROM messages m
               WHERE m.observed_at>=? AND m.observed_at<?
               AND json_extract(m.event,'$.kind') IN (?,?,?,?,?)
               AND m.outcome<>'historical; audit only'
               GROUP BY m.source,m.message
           ) SELECT COUNT(*) AS received, COUNT(*) FILTER (WHERE accepted=0) AS skipped
           FROM decisions""",
        (*window, *SIGNAL_KINDS),
    )[0]
    return (
        pnl,
        positions["open"],
        positions["closed"],
        signals["received"],
        signals["skipped"],
    )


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
    channel = status.get("channel", "")
    return channel.split(" (", 1)[0] if f"({source})" in channel else str(source)


def config_rows(
    settings: Settings | None,
    mode: str,
    index: Instruments | None,
    status: dict[str, str],
    db: sqlite3.Connection,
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
    if policy:
        quantity = f"{policy.lots} lot{'s' if policy.lots != 1 else ''}"
        quantity += (
            f" · {next(iter(lot_sizes)) * policy.lots:,} units"
            if len(lot_sizes) == 1
            else " · units resolve by contract"
        )
    buffer = "—"
    if policy:
        buffer = (
            f"{money(float(policy.entry_buffer_inr))} above ask"
            if policy.entry_buffer_inr is not None
            else f"{policy.buffer_ticks} ticks above ask"
        )
    sources = (
        ", ".join(source_name(key, status) for key in settings.sources)
        if settings
        else ""
    )
    exit_policy = "Provider instructions only" if policy else "—"
    if policy and policy.independent_exit and policy.entry_cutoff and policy.square_off:
        exit_policy = (
            f"Full exit at option T1 or SL · entry cutoff {policy.entry_cutoff:%H:%M}"
            f" · square-off {policy.square_off:%H:%M} IST"
        )
    return [
        ("Instrument", "NIFTY options"),
        ("Expiry", expiry.strftime("%d %b %Y") if expiry else "—"),
        ("Quantity", quantity),
        ("Entry pricing", "Immediate · marketable limit" if policy else "—"),
        ("Entry buffer", buffer),
        ("Signal source", sources or "—"),
        ("Exit policy", exit_policy),
    ]


def pill(label: str, kind: str | None = None) -> str:
    state = kind or label.lower()
    return f'<span class="ares-pill {escape(state)}"><i></i>{escape(label)}</span>'


def header(status: dict[str, str], mode: str, online: bool, now: datetime) -> None:
    state, _ = admission(status, online)
    runtime = (
        "Online"
        if online
        else "Stopped"
        if status.get("runtime") == "stopped"
        else "Stale"
    )
    last_update = clock(status.get("heartbeat"), "%H:%M:%S")
    today = now.astimezone(IST).strftime("%d %b %Y")
    st.html(
        f"""<header class="ares-header">
          <div><p class="ares-context">{"FIXTURE REPLAY" if DEMO else "NIFTY OPTIONS"}</p>
          <h1>ARES Trading System</h1></div>
          <div class="ares-header-data">
            <div><span>Mode</span>{pill(mode, mode.lower())}</div>
            <div><span>Runtime</span>{pill(runtime, "connected" if online else "stale")}</div>
            <div><span>Entry admission</span>{pill(state, "verified" if state == "Enabled" else "blocked")}</div>
            <div><span>Last update</span><b>{last_update}{" IST" if last_update != "—" else ""}</b></div>
            <div><span>Trading session</span><b>{today}</b></div>
          </div>
        </header>"""
    )


def overview(
    db: sqlite3.Connection,
    mode: str,
    window: tuple[str, str],
    timing: dict[str, dict[str, float | int]],
    health: list[tuple[str, str, str]],
    configuration: list[tuple[str, str]],
) -> None:
    pnl, opened, closed, signals, skipped = session_metrics(db, mode, window)
    timing_count = timing.get(DISPATCH, {}).get("samples", 0)
    p95 = timing.get(DISPATCH, {}).get("p95")
    metrics = (
        (
            "Session P&L",
            money(pnl, signed=True),
            "Realized INR · estimated fees",
            pnl_class(pnl),
        ),
        ("Open positions", str(opened), f"{mode} positions", ""),
        ("Closed trades", str(closed), "Closed this session", ""),
        ("Signals received", str(signals), "Classified this session", ""),
        ("Rejected or skipped", str(skipped), "Signals this session", ""),
        (
            "Execution latency",
            f"{p95:,.2f} ms" if p95 is not None else "—",
            f"p95 receipt → dispatch · {timing_count:,} samples"
            if timing_count
            else "Receipt → dispatch · no samples",
            "",
        ),
    )
    cards = "".join(
        f'<article class="ares-card"><span>{label}</span><strong class="{style}">{value}</strong><small>{note}</small></article>'
        for label, value, note, style in metrics
    )
    st.html(
        f'<section aria-label="Session overview" class="ares-metrics">{cards}</section>'
    )

    operational = "".join(
        f'<div class="ares-health-row"><div><b>{escape(label)}</b><small>{escape(detail)}</small></div>{pill(state)}</div>'
        for label, state, detail in health
    )
    values = "".join(
        f"<div><dt>{escape(label)}</dt><dd>{escape(value)}</dd></div>"
        for label, value in configuration
    )
    st.html(
        f"""<div class="ares-overview">
        <section class="ares-panel"><h2>Operational health</h2>{operational}</section>
        <section class="ares-panel"><h2>Trading configuration</h2><dl>{values}</dl></section>
        </div>"""
    )


def table(
    headers: tuple[str, ...], rows: list[list[tuple[str, str]]], empty: str
) -> None:
    if not rows:
        st.info(empty)
        return
    titles = "".join(f"<th scope='col'>{escape(heading)}</th>" for heading in headers)
    body = "".join(
        "<tr>"
        + "".join(f'<td class="{style}">{escape(value)}</td>' for value, style in row)
        + "</tr>"
        for row in rows
    )
    st.html(
        f'<div class="ares-table"><table><thead><tr>{titles}</tr></thead><tbody>{body}</tbody></table></div>'
    )


def trade_rows(
    db: sqlite3.Connection,
    status: dict[str, str],
    now: datetime,
    quote_age: float,
    index: Instruments | None,
) -> list[list[tuple[str, str]]]:
    mark_table = db.execute(
        "SELECT 1 FROM sqlite_schema WHERE name='market_marks'"
    ).fetchone()
    marks = (
        {
            key: float(bid)
            for key, bid, at in db.execute(
                "SELECT security,bid,observed_at FROM market_marks"
            )
            if fresh(at, now, quote_age)
        }
        if mark_table
        else {}
    )
    trade_columns = {row[1] for row in db.execute("PRAGMA table_info(trades)")}
    levels = ",".join(
        f"t.{name}" if name in trade_columns else f"NULL AS {name}"
        for name in ("option_sl", "option_t1", "exit_trigger")
    )
    rows = read(
        db,
        f"""SELECT t.id,t.signal,t.source,t.message,t.security,t.expiry,t.requested,t.bought,t.sold,t.lot,
                  t.remaining,t.avg_buy,t.avg_sell,t.mode,t.state,t.estimated_fees,
                  {levels},
                  MIN(f.observed_at) FILTER (WHERE o.side='BUY') AS first_entry,
                  MAX(f.observed_at) FILTER (WHERE o.side='SELL') AS last_exit
           FROM (SELECT * FROM ownership ORDER BY (remaining>0) DESC,opened_at DESC LIMIT 200) t
           LEFT JOIN orders o ON o.trade=t.id LEFT JOIN fills f ON f.order_id=o.id
           GROUP BY t.id ORDER BY (t.remaining>0) DESC,t.opened_at DESC""",
    )
    result = []
    for row in rows:
        contract = index.by_id.get(row["security"]) if index else None
        instrument = (
            f"NIFTY {contract.strike:g} {contract.option}"
            if contract
            else f"NIFTY · {row['security']}"
        )
        expiry = date.fromisoformat(row["expiry"]).strftime("%d %b %Y")
        mark = marks.get(row["security"]) if row["remaining"] else None
        avg_buy, avg_sell = row["avg_buy"], row["avg_sell"]
        pnl = None
        if avg_buy is not None and (not row["remaining"] or mark is not None):
            realized = ((avg_sell or avg_buy) - avg_buy) * row["sold"]
            pnl = (
                realized
                + ((mark or avg_buy) - avg_buy) * row["remaining"]
                - row["estimated_fees"]
            )
        quantity = (
            f"{row['bought']:,} / {row['requested']:,}"
            if row["bought"] != row["requested"]
            else f"{row['bought']:,}"
        )
        result.append(
            [
                (f"#{row['signal']}" if row["signal"] else str(row["message"]), "num"),
                (source_name(row["source"], status), ""),
                (instrument, ""),
                (expiry, ""),
                (quantity, "num"),
                (f"{row['remaining']:,}", "num"),
                (money(avg_buy), "num"),
                (money(mark), "num"),
                (money(float(row["option_sl"])) if row["option_sl"] else "—", "num"),
                (money(float(row["option_t1"])) if row["option_t1"] else "—", "num"),
                (money(avg_sell), "num"),
                (money(pnl, signed=True), f"num {pnl_class(pnl)}"),
                (row["state"].replace("_", " ").title(), ""),
                ((row["exit_trigger"] or "—").replace("_", " "), ""),
                (clock(row["first_entry"]), "num"),
                (clock(row["last_exit"]), "num"),
                (row["mode"], "mode"),
            ]
        )
    return result


def display_signals(db: sqlite3.Connection, status: dict[str, str]) -> None:
    st.subheader("Recent signals")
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


def display_orders(db: sqlite3.Connection) -> None:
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


def controls(path: Path, native_ready: bool = False) -> None:
    if NATIVE_LIVE_VIEW and not native_ready:
        st.info("LIVE is disabled in connected SHADOW.")
        return
    if CONNECTED and not native_ready:
        st.info("LIVE is disabled in connected SHADOW.")
    secret = load_secrets().control
    entered = st.text_input("Control secret", type="password")
    authorized = bool(secret) and hmac.compare_digest(entered, secret)
    confirmed = st.checkbox("Confirm the requested LIVE activation or emergency exit")
    columns = st.columns(2)
    for i, (label, action, confirm) in enumerate(
        (
            ("Pause new entries", "pause", False),
            ("Resume new entries", "resume", False),
            ("Use SHADOW for new entries", "shadow", False),
            ("Activate LIVE for new entries", "live", True),
            ("Emergency exit owned trades", "emergency", True),
        )
    ):
        blocked = not authorized or (confirm and not confirmed)
        if columns[i % len(columns)].button(
            label,
            disabled=blocked or (action == "live" and (DEMO or not native_ready)),
            width="stretch",
        ):
            enqueue_command(path, action, entered)
            st.success("Command queued")


@st.fragment(run_every=timedelta(seconds=2))
def monitor(path: Path) -> None:
    if not path.is_file():
        header({}, "SHADOW" if CONNECTED or DEMO else "—", False, datetime.now(UTC))
        st.info("Waiting for the ARES ledger.")
        return
    settings = None
    config_error = ""
    if not DEMO:
        try:
            settings = load_settings()
        except (OSError, ValueError) as exc:
            config_error = str(exc)
    quote_age = settings.quote_age if settings else 3.0
    index = None if DEMO else load_index()
    with closing(connect_db(path, read_only=True)) as db:
        db.execute("BEGIN")
        status = dict(
            db.execute("SELECT key,value FROM status WHERE key!='dhan_account'")
        )
        now = datetime.now(UTC)
        mode = status.get("mode", "SHADOW" if CONNECTED or DEMO else "—")
        online = fresh(status.get("heartbeat"), now, 5) and status.get("runtime") in {
            "running",
            "fixture replay",
        }
        header(status, mode, online, now)
        window = session_window(now)
        timing = session_latency(db, mode, window)
        configuration = config_rows(settings, mode, index, status, db)
        tabs = st.tabs(TABS)
        with tabs[0]:
            if config_error:
                st.error(config_error)
            overview(
                db,
                mode,
                window,
                timing,
                health_rows(status, now, quote_age, online),
                configuration,
            )
        with tabs[1]:
            st.subheader("Positions and trades")
            st.caption(
                "Units shown as filled / requested when different. Current price uses the fresh best bid. P&L includes estimated fees."
            )
            if settings and settings.shadow.independent_exit:
                st.caption(
                    "SHADOW protection uses fresh local option quotes and simulated fills. Broker protection is unavailable on the shared account."
                )
            table(
                (
                    "Signal ID",
                    "Source",
                    "Instrument",
                    "Expiry",
                    "Units",
                    "Owned remaining",
                    "Entry price",
                    "Current option price",
                    "Option SL",
                    "Option T1",
                    "Exit price",
                    "P&L",
                    "Status",
                    "Exit trigger",
                    "Entry (IST)",
                    "Exit (IST)",
                    "Mode",
                ),
                trade_rows(db, status, now, quote_age, index),
                "No positions or trades recorded.",
            )
        with tabs[2]:
            display_signals(db, status)
        with tabs[3]:
            display_orders(db)
        with tabs[4]:
            display_latency(timing, mode)
        with tabs[5]:
            left, right = st.columns([1, 1])
            with left:
                st.subheader("Trading configuration")
                table(
                    ("Setting", "Value"),
                    [[(label, ""), (value, "")] for label, value in configuration],
                    "",
                )
            with right:
                st.subheader("Execution controls")
                commands = read(
                    db,
                    "SELECT action,result FROM commands ORDER BY rowid DESC LIMIT 20",
                )
                db.rollback()
                if NATIVE_LIVE_VIEW and status.get("native_protection"):
                    st.caption(status["native_protection"])
                controls(
                    path,
                    NATIVE_LIVE_VIEW
                    and online
                    and status.get("native_live_enabled") == "yes",
                )
                if commands:
                    st.subheader("Recent commands")
                    table(
                        ("Action", "Result"),
                        [
                            [
                                (item["action"].title(), ""),
                                (item["result"] or "Queued", ""),
                            ]
                            for item in commands
                        ],
                        "",
                    )


st.set_page_config(page_title="ARES Trading System", layout="wide")
st.html(
    f"<style>{Path(__file__).with_suffix('.css').read_text(encoding='utf-8')}</style>"
)
monitor(PATH)
