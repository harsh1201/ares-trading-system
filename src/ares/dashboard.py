"""Loopback Streamlit dashboard; the engine owns all execution decisions."""

import hmac
import os
import sqlite3
from datetime import UTC, datetime

import streamlit as st

from ares.config import ROOT, load_secrets, load_settings
from ares.ledger import connect_db, enqueue_command
from ares.models import IST
from ares.statistics import distribution

DEMO = os.environ.get("ARES_DASHBOARD_DEMO") == "1"
CONNECTED = os.environ.get("ARES_CONNECTED_SHADOW") == "1"
PATH = ROOT / ("data/demo.sqlite3" if DEMO else "data/ares.sqlite3")
st.set_page_config(page_title="ARES", layout="wide")
st.title("ARES Trading System")
st.caption("SHADOW fixture replay" if DEMO else "NIFTY options execution")
if not PATH.is_file():
    st.info("Start the matching ARES engine to create its ledger.")
    st.stop()


def read(db: sqlite3.Connection, sql: str, params: tuple = ()) -> list[dict]:
    return [dict(row) for row in db.execute(sql, params)]


def controls() -> None:
    if CONNECTED:
        st.sidebar.caption("LIVE is disabled in this runtime.")
        return
    secret = load_secrets().control
    entered = st.sidebar.text_input("Control secret", type="password")
    authorized = bool(secret) and hmac.compare_digest(entered, secret)
    confirmed = st.sidebar.checkbox(
        "Confirm the requested LIVE activation or emergency exit"
    )
    for label, action, protected, confirm in (
        ("Pause new entries", "pause", False, False),
        ("Resume new entries", "resume", True, False),
        ("Use SHADOW for new entries", "shadow", False, False),
        ("Activate LIVE for new entries", "live", True, True),
        ("Emergency exit owned trades", "emergency", True, True),
    ):
        blocked = (protected and not authorized) or (confirm and not confirmed)
        if st.sidebar.button(label, disabled=blocked or (DEMO and action == "live")):
            enqueue_command(PATH, action, entered if protected else "")
            st.sidebar.success("Command queued")


@st.fragment(run_every="2s")
def monitor() -> None:
    db = connect_db(PATH, read_only=True)
    try:
        status = {
            item["key"]: item["value"]
            for item in read(
                db,
                "SELECT key,value FROM status WHERE key!='dhan_account'",
            )
        }
        heartbeat = status.get("heartbeat")
        alive = (
            heartbeat
            and (datetime.now(UTC) - datetime.fromisoformat(heartbeat)).total_seconds()
            < 5
        )
        if not alive or status.get("runtime") == "stopped":
            st.warning("Engine heartbeat is absent or stale.")
        columns = st.columns(4)
        columns[0].metric("New entry mode", status.get("mode", "SHADOW"))
        columns[1].metric(
            "New entries",
            "Capture only"
            if status.get("shadow_plan", "").startswith("capture only")
            else "Paused"
            if status.get("paused") == "true"
            else "Enabled",
        )
        columns[2].metric("LIVE readiness", status.get("live_ready", "blocked"))
        columns[3].metric("Runtime", status.get("runtime", "unknown"))
        signals = ("channel", "capture_permissions", "history") if CONNECTED else ()
        for field in signals:
            if status.get(field):
                st.caption(status[field])
        st.dataframe(
            [
                {"Connection": key, "Status": status.get(key, "unknown")}
                for key in (
                    "telegram",
                    "broker",
                    "order_stream",
                    "quotes",
                    "reconciliation",
                    *(
                        ("instrument_master", "data_access", "shadow_plan")
                        if CONNECTED
                        else ()
                    ),
                )
            ],
            hide_index=True,
        )
        today = datetime.now(IST).date().isoformat()
        pnl = read(
            db,
            """SELECT t.mode,
            ROUND(SUM(CASE WHEN o.side='SELL' THEN f.quantity *
                (CAST(f.price AS REAL) - t.avg_buy) ELSE 0 END),2) AS realized_gross
            FROM fills f JOIN orders o ON f.order_id=o.id JOIN ownership t ON t.id=o.trade
            WHERE date(f.observed_at,'+05:30')=? GROUP BY t.mode""",
            (today,),
        )
        fees = read(
            db,
            """SELECT mode,SUM(fee) AS estimated_cost FROM (
                SELECT DISTINCT o.id,t.mode,CAST(t.fee AS REAL) AS fee
                FROM fills f JOIN orders o ON f.order_id=o.id JOIN trades t ON t.id=o.trade
                WHERE date(f.observed_at,'+05:30')=?
            ) GROUP BY mode""",
            (today,),
        )
        costs = {item["mode"]: item["estimated_cost"] for item in fees}
        for item in pnl:
            item["estimated_cost"] = costs.get(item["mode"], 0)
            item["estimated_net"] = round(
                item["realized_gross"] - item["estimated_cost"], 2
            )
        tabs = st.tabs(
            [
                "Trades",
                "Orders and fills",
                "Telegram",
                "Session P&L",
                "Latency",
                "Controls",
            ]
        )
        with tabs[0]:
            st.dataframe(
                read(
                    db,
                    """SELECT id,signal,security,expiry,mode,state,requested,bought,
                sold,remaining,avg_buy,avg_sell,last_stop,note FROM ownership
                ORDER BY (state IN ('ENTRY','OPEN','EXIT')) DESC,opened_at DESC LIMIT 200""",
                ),
                hide_index=True,
            )
        with tabs[1]:
            st.dataframe(
                read(
                    db,
                    """SELECT o.*,t.mode FROM orders o JOIN trades t ON o.trade=t.id
                ORDER BY o.rowid DESC LIMIT 150""",
                ),
                hide_index=True,
            )
            st.dataframe(
                read(
                    db,
                    """SELECT f.*,t.mode FROM fills f JOIN orders o ON f.order_id=o.id
                JOIN trades t ON o.trade=t.id ORDER BY f.rowid DESC LIMIT 150""",
                ),
                hide_index=True,
            )
        with tabs[2]:
            sources = (
                "fixture source"
                if DEMO
                else ", ".join(
                    f"{source} ({kind})"
                    for source, kind in load_settings().sources.items()
                )
            )
            st.caption(sources or "No configured Telegram sources")
            st.dataframe(
                read(
                    db,
                    """SELECT source,message,operation,observed_at,outcome,trade,raw,event
                FROM messages ORDER BY id DESC LIMIT 100""",
                ),
                hide_index=True,
            )
        with tabs[3]:
            st.caption(
                "INR, realized fills observed today in IST. Fees are configured estimates."
            )
            st.dataframe(pnl, hide_index=True)
        with tabs[4]:
            stages = read(
                db, "SELECT DISTINCT mode,stage FROM latency ORDER BY mode,stage"
            )
            st.caption(
                "Milliseconds over the most recent 1,000 samples per mode and stage"
            )
            st.dataframe(
                [
                    {
                        **item,
                        **distribution(
                            [
                                sample["ms"]
                                for sample in read(
                                    db,
                                    """SELECT ms FROM latency WHERE stage=? AND mode=?
                           ORDER BY id DESC LIMIT 1000""",
                                    (item["stage"], item["mode"]),
                                )
                            ]
                        ),
                    }
                    for item in stages
                ],
                hide_index=True,
            )
        with tabs[5]:
            st.dataframe(
                read(
                    db,
                    "SELECT action,result FROM commands ORDER BY rowid DESC LIMIT 25",
                ),
                hide_index=True,
            )
    finally:
        db.close()


controls()
monitor()
