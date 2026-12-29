"""Render the dashboard with a real fixture ledger through Streamlit AppTest."""

import asyncio
from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime, time, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import streamlit as st
from streamlit.testing.v1 import AppTest

from ares import config
from ares.ledger import Ledger, command_proof, enqueue_command, utc
from ares.models import IST, Event, Kind
from ares.replay import (
    ENTRY,
    SECURITY,
    demo_engine,
    fixture,
    message,
    replay_demo,
    seed_quote,
)


def dashboard_request(monkeypatch, **headers: str) -> None:
    config_option = st.get_option
    monkeypatch.setattr(
        st,
        "get_option",
        lambda key: "127.0.0.1" if key == "server.address" else config_option(key),
    )
    monkeypatch.setattr(
        st,
        "context",
        SimpleNamespace(
            headers={
                "host": "127.0.0.1:8501",
                "origin": "http://127.0.0.1:8501",
                **headers,
            }
        ),
    )


def assert_command_signed(request, action: str) -> None:
    assert request is not None and request["action"] == action
    assert request["proof"] == command_proof(
        request["id"], action, request["created"], "fixture-control"
    )


def test_standing_dashboard_displays_only_current_verified_contract(
    tmp_path: Path, monkeypatch
) -> None:
    from test_unattended import authorization

    script = config.ROOT / "src/ares/dashboard.py"
    ledger = Ledger(tmp_path / "data/ares-native.sqlite3")
    today = datetime.now(IST).date()
    expiry = today + timedelta(days=3)
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(config, "PRIVATE", tmp_path / "data/private")
    monkeypatch.setattr(config, "load_settings", lambda **_: authorization())
    monkeypatch.setenv("ARES_CONNECTED_SHADOW", "1")
    monkeypatch.delenv("ARES_DASHBOARD_DEMO", raising=False)
    dashboard_request(monkeypatch)
    try:
        for name, value in {
            "runtime": "running",
            "heartbeat": utc(),
            "mode": "LIVE",
            "native_live_enabled": "yes",
            "runtime_session": today.isoformat(),
            "runtime_live_inputs_verified": "yes",
            "runtime_live_expiry": expiry.isoformat(),
            "runtime_live_lot_size": "65",
            "live_ready": "yes",
            "lots_override_LIVE": "2",
        }.items():
            ledger.status(name, value)

        app = AppTest.from_file(str(script)).run()
        assert not app.exception
        body = " ".join(item.proto.body for item in app.get("html"))
        assert expiry.strftime("%d %b %Y") in body and "2 lots · 130 units" in body

        ledger.status("runtime_session", (today - timedelta(days=1)).isoformat())
        ledger.status("heartbeat", utc())
        app.run()
        body = " ".join(item.proto.body for item in app.get("html"))
        assert (
            "Awaiting runtime verification" in body and "2 lots · 130 units" not in body
        )
        assert expiry.strftime("%d %b %Y") not in body

        ledger.status("runtime", "stopped")
        app.run()
        body = " ".join(item.proto.body for item in app.get("html"))
        assert "Unavailable while offline" in body and "2 lots configured" in body
        assert expiry.strftime("%d %b %Y") not in body
    finally:
        ledger.db.close()


def seed_talos_dashboard(path: Path) -> Ledger:
    from ares.models import Side

    ledger = Ledger(path)
    with ledger.db:
        ledger.write(
            """INSERT INTO trades (
               id,source,message,signal,strategy,bias,day,mode,product,security,expiry,
               lot,tick,requested,buffer_ticks,fee,opened_at,state,parity,normal_order,
               option_sl,option_t1,option_t2,t1_handled,highest_milestone,atr_active,locked_option_sl)
               VALUES ('audit',1,1,'AUDIT-1','AUDIT','BULLISH',?,'LIVE','INTRADAY','990472',?,
                       65,'0.05',130,0,'0',?,'OPEN',1,1,'91','120','140',1,2,1,'125')""",
            (
                datetime.now(IST).date().isoformat(),
                datetime.now(IST).date().isoformat(),
                utc(),
            ),
        )
        buy = ledger.intent("audit", Side.BUY, 130)
        ledger.write("UPDATE orders SET status='TRADED' WHERE id=?", (buy,))
        sold = ledger.intent("audit", Side.SELL, 65, t1_tranche=True)
        ledger.write("UPDATE orders SET status='TRADED' WHERE id=?", (sold,))
        ledger.write(
            "INSERT INTO fills VALUES (?,?,?,?,?)", (buy, "one", 130, "100", utc())
        )
        ledger.write(
            "INSERT INTO fills VALUES (?,?,?,?,?)", (sold, "two", 65, "120", utc())
        )
        stop = ledger.intent("audit", Side.SELL, 65, "125")
        ledger.write(
            "UPDATE orders SET status='OPEN',broker_status='PENDING',price='123' WHERE id=?",
            (stop,),
        )
        ledger.write(
            "INSERT INTO market_marks VALUES (?,?,?)", ("990472", "128", utc())
        )
    for name, value in {
        "runtime": "running",
        "mode": "LIVE",
        "heartbeat": utc(),
        "paused": "true",
        "reconciliation": "verified",
        "reconciliation_verified_at": utc(),
        "native_live_enabled": "yes",
        "live_ready": "blocked",
        "live_blocker": "TALOS Dhan mutation contract requires broker verification",
        "lot_controls": "enabled",
    }.items():
        ledger.status(name, value)
    return ledger


def test_talos_dashboard_confirmed_and_pending(tmp_path: Path, monkeypatch) -> None:
    script = config.ROOT / "src/ares/dashboard.py"
    ledger = seed_talos_dashboard(tmp_path / "data/ares-native.sqlite3")
    try:
        monkeypatch.setattr(config, "ROOT", tmp_path)
        monkeypatch.delenv("ARES_DASHBOARD_DEMO", raising=False)
        policy = config.Policy(
            1,
            datetime.now(IST).date(),
            0,
            "INTRADAY",
            Decimal(0),
            independent_exit=True,
            entry_cutoff=time(15),
            square_off=time(15, 10),
        )
        shadow = replace(policy, entry_buffer_inr=Decimal("0.50"))
        settings = config.Settings(
            {},
            shadow,
            live=replace(
                policy,
                confirmed=True,
                exclusive_intraday=True,
                session_day=policy.expiry,
                session_start=time(9, 15),
                session_end=time(15, 30),
            ),
            native_live_account="9901",
            dynamic_sizing_enabled=True,
        )
        monkeypatch.setattr(config, "load_settings", lambda **_: settings)
        options = st.get_option
        monkeypatch.setattr(
            st,
            "get_option",
            lambda key: "127.0.0.1" if key == "server.address" else options(key),
        )
        rerun = None
        fragment = st.fragment

        def capture_fragment(*, run_every):
            def decorate(fn):
                wrapped = fragment(run_every=run_every)(fn)

                def invoke(*args, **kwargs):
                    nonlocal rerun
                    rerun = partial(fn, *args, **kwargs)
                    return wrapped(*args, **kwargs)

                return invoke

            return decorate

        monkeypatch.setattr(st, "fragment", capture_fragment)
        app = AppTest.from_file(str(script)).run(timeout=15)
        assert not app.exception and app.number_input[0].disabled
        body = " ".join(item.proto.body for item in app.get("html"))
        assert "Dynamic · 4.0% risk" in body and "BE confirmed" in body
        assert "₹125.00 / ₹123.00" in body and "T2 / T1 floor confirmed" in body
        assert "50/50 at option T1 and T2" not in body
        with ledger.db:
            ledger.write(
                "UPDATE orders SET pending_quantity=65,pending_trigger='128',pending_price='126' WHERE trigger_price IS NOT NULL"
            )
        # Run the same fragment arguments after its originating AppTest script
        # thread has exited, as a later fragment-only rerun can do.
        output: list[str] = []
        monkeypatch.setattr(st, "expander", lambda *args, **kwargs: nullcontext())
        monkeypatch.setattr(st, "html", output.append)
        assert rerun is not None
        rerun()
        body = " ".join(output)
        assert (
            "PUT uncertain · 65 @ 128 / 126" in body and "T2 / T1 floor pending" in body
        )
        ledger.status("heartbeat", utc())
        ledger.status("reconciliation_verified_at", "2000-01-01T00:00:00+00:00")
        with ledger.db:
            ledger.write(
                "UPDATE orders SET pending_quantity=NULL,pending_price=NULL,pending_trigger=NULL "
                "WHERE trigger_price IS NOT NULL"
            )
        output.clear()
        rerun()
        body = " ".join(output)
        assert "BE unconfirmed" in body and "T2 / T1 floor pending" in body
    finally:
        ledger.db.close()


def test_dashboard_render_and_pause(tmp_path: Path, monkeypatch) -> None:
    script = config.ROOT / "src/ares/dashboard.py"
    engine = demo_engine(tmp_path / "data/demo.sqlite3")
    engine.recover()
    engine.secret = "fixture-control"
    engine.ledger.status("runtime", "fixture replay")
    engine.ledger.status("heartbeat", utc())
    asyncio.run(replay_demo(engine))
    try:
        monkeypatch.setattr(config, "ROOT", tmp_path)
        monkeypatch.setattr(config, "PRIVATE", tmp_path / "data/private")
        monkeypatch.setenv("ARES_DASHBOARD_DEMO", "1")
        monkeypatch.setenv("ARES_CONTROL_SECRET", "fixture-control")
        app = AppTest.from_file(str(script)).run()
        assert not app.exception
        body = " ".join(item.proto.body for item in app.get("html"))
        assert "<h1>ARES</h1>" in body and "SHADOW" in body
        assert "Closed trades" in body and "Daily P&amp;L" in body
        assert "Estimated net" not in body and "Simulated gross" in body
        assert "Cumulative simulated P&L" in [item.value for item in app.subheader]
        assert "Maximum drawdown" in body
        assert "Entry (IST)" in body and "Exit (IST)" in body
        assert not any(
            "Drawdown from realized peak" in item.value for item in app.subheader
        )
        assert (
            "Simulated acknowledgement" in body
            and "Broker acknowledgement</td>" not in body
        )
        assert not any(item.label == "Apply mode request" for item in app.button)
        pause = next(item for item in app.button if item.label == "Pause entries")
        assert pause.disabled
        assert app.number_input[0].disabled

        dashboard_request(monkeypatch, origin="https://external.example")
        app.run()
        next(item for item in app.button if item.label == "Pause entries").click().run()
        assert engine.ledger.one("SELECT 1 FROM commands") is None
        dashboard_request(monkeypatch, **{"x-forwarded-host": "external.example"})
        app.run()
        assert next(
            item for item in app.button if item.label == "Pause entries"
        ).disabled
        dashboard_request(monkeypatch)
        app.run()
        pause = next(item for item in app.button if item.label == "Pause entries")
        assert not pause.disabled and not app.text_input
        assert next(
            item for item in app.button if item.label == "Request emergency exit"
        ).disabled
        pause.click().run()
        assert not app.exception
        engine.control()
        assert engine.paused
        app.run()
        resume = next(item for item in app.button if item.label == "Resume entries")
        assert not resume.disabled
        resume.click().run()
        assert not app.exception
        engine.control()
        assert not engine.paused
        app.run()
        request = next(
            item for item in app.button if item.label == "Request emergency exit"
        )
        request.click().run()
        assert (
            engine.ledger.one("SELECT 1 FROM commands WHERE action='emergency'") is None
        )
        next(
            item
            for item in app.checkbox
            if item.label == "Confirm exit of ARES-owned trades"
        ).set_value(True).run()
        next(
            item for item in app.button if item.label == "Request emergency exit"
        ).click().run()
        assert_command_signed(
            engine.ledger.one("SELECT * FROM commands WHERE action='emergency'"),
            "emergency",
        )
        engine.control()
        assert engine.paused
    finally:
        engine.ledger.db.close()


def test_account_mode_pending_entry_and_exit_evidence(
    tmp_path: Path, monkeypatch
) -> None:
    script = config.ROOT / "src/ares/dashboard.py"
    native_path = tmp_path / "data/ares-native.sqlite3"
    engine = demo_engine(native_path)
    original = Ledger(tmp_path / "data/ares.sqlite3")
    engine.recover()
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(config, "PRIVATE", tmp_path / "data/private")
    monkeypatch.setenv("ARES_CONNECTED_SHADOW", "1")
    monkeypatch.setenv("ARES_CONTROL_SECRET", "fixture-control")
    monkeypatch.delenv("ARES_DASHBOARD_DEMO", raising=False)
    settings = engine.settings
    shadow = replace(
        settings.shadow,
        product="INTRADAY",
        independent_exit=True,
        entry_buffer_inr=Decimal("0.50"),
        entry_cutoff=time(15),
        square_off=time(15, 10),
    )
    live = replace(
        shadow,
        lots=2,
        confirmed=True,
        exclusive_intraday=True,
        entry_buffer_inr=None,
        session_day=datetime.now(IST).date() - timedelta(days=1),
        session_start=time(9, 15),
        session_end=time(15),
    )
    native_settings = replace(
        settings,
        shadow=shadow,
        live=live,
        native_live_account="9901",
        native_startup_live=True,
    )
    monkeypatch.setattr(
        config,
        "load_settings",
        lambda *, native=False: (native_settings if native else settings),
    )
    try:
        app = AppTest.from_file(str(script)).run()
        assert [tab.label for tab in app.tabs] == ["Overview", "Analytics"]
        assert not app.exception
        body = " ".join(item.proto.body for item in app.get("html"))
        assert app.selectbox[0].value == "MOM · INTRADAY"
        assert "No active runtime configuration." in body
        assert "Staged LIVE configuration" in [item.value for item in app.subheader]
        assert "No native Super Orders recorded." in [item.value for item in app.info]
        assert "Dhan normal orders" in body
        assert "Terminal" not in body
        assert ">Offline</span>" in body and ">LIVE</span>" not in body
        assert "Startup request: LIVE at 08:30 IST weekdays" in [
            item.value for item in app.caption
        ]
        assert "₹0.00" in body
        perf = next(radio for radio in app.radio if radio.label == "Execution records")
        assert perf.value == "LIVE"
        assert 'aria-label="System health"' in body
        captions = " ".join(item.value for item in app.caption)
        assert (
            "LIVE readiness blocked: No authorization for today's session." in captions
        )
        assert "Broker lifecycle verification · Pending" in captions
        native_settings = replace(
            native_settings, normal_live_validation_day=live.session_day
        )
        app.run()
        assert "LIVE readiness blocked: No authorization for today's session." in [
            item.value for item in app.caption
        ]
        today = datetime.now(IST).date()
        native_settings = replace(
            native_settings,
            live=replace(live, session_day=today),
            normal_live_validation_day=today,
        )
        app.run()
        offline_captions = [item.value for item in app.caption]
        assert (
            "LIVE readiness blocked: Native LIVE runtime is unavailable."
            in offline_captions
        )
        assert "Broker lifecycle verification · Pending" in offline_captions
        app.selectbox[0].set_value("Original SHADOW").run()
        assert not app.exception
        assert "Configured SHADOW policy" in [item.value for item in app.subheader]
        app.selectbox[0].set_value("MOM · INTRADAY").run()

        db = engine.ledger
        seed_quote(engine)
        assert engine.ingest(message(1, fixture(ENTRY))) == "entry prepared"
        with db.db:
            db.message(message(2, "fixture update"), Event(Kind.INFO, "fixture"))
            db.message(
                message(3, "fixture unsupported"), Event(Kind.UNSUPPORTED, "fixture")
            )
            db.write("INSERT INTO market_marks VALUES (?,?,?)", ("other", "150", utc()))
        for key, value in {
            "mode": "SHADOW",
            "runtime": "running",
            "heartbeat": utc(),
            "telegram": "connected",
            "quotes": "1/2 fresh executable books",
            "native_live_enabled": "yes",
            "reconciliation": "verified",
        }.items():
            db.status(key, value)
        enqueue_command(native_path, "emergency", "fixture-control")
        app.run()
        assert not app.exception
        body = " ".join(item.proto.body for item in app.get("html"))
        assert "0/1 required contracts have fresh quotes." in body
        assert "Simulated orders" in body and "Dhan normal orders" in body
        assert "Active configuration · SHADOW" in [item.value for item in app.subheader]
        assert "Queued" in body and "Flat confirmed" not in body
        captions = " ".join(item.value for item in app.caption)
        assert (
            "LIVE readiness blocked: Waiting for runtime readiness checks." in captions
        )
        db.status("live_ready", "yes")
        app.run()
        captions = " ".join(item.value for item in app.caption)
        assert "LIVE readiness checks passed." in captions
        assert "Broker lifecycle verification · Pending" in captions
        assert "1 pending without a fill" in captions and "1 pending orders" in captions
        assert (
            "1 lifecycle updates" in captions
            and "1 unsupported / parser failures" in captions
        )
        assert app.number_input[0].disabled
        dashboard_request(monkeypatch)
        app.run()
        assert not app.number_input[0].disabled
        assert not app.text_input
        app.number_input[0].set_value(2).run()
        next(b for b in app.button if b.label == "Apply").click().run()
        lot_request = db.one(
            "SELECT * FROM commands WHERE action='provider:span:on:fixed:2'"
        )
        assert lot_request and lot_request["result"] is None
        assert lot_request["proof"] == command_proof(
            lot_request["id"],
            lot_request["action"],
            lot_request["created"],
            "fixture-control",
        )
        assert app.number_input[0].value == 2
        assert "Set · 1 lot" in " ".join(item.value for item in app.caption)
        assert 'class="ares-mode shadow">SHADOW</span>' in body
        assert (
            "Broker acknowledgement" in body and "Simulated acknowledgement" not in body
        )
        perf = next(radio for radio in app.radio if radio.label == "Execution records")
        assert perf.value == "LIVE"
        provider = next(w for w in app.selectbox if w.label == "Provider")
        provider.set_value("Trade With Jitu").run()
        assert not any(r.label == "Execution records" for r in app.radio)
        assert "Messages captured" in " ".join(
            item.proto.body for item in app.get("html")
        )
        next(w for w in app.selectbox if w.label == "Provider").set_value(
            "All Providers"
        ).run()
        next(r for r in app.radio if r.label == "Execution records").set_value(
            "SHADOW"
        ).run()
        body = " ".join(item.proto.body for item in app.get("html"))
        assert (
            "Simulated acknowledgement" in body
            and "Broker acknowledgement</td>" not in body
        )
        assert "Active configuration · SHADOW" in [item.value for item in app.subheader]

        db.status("paused", "true")
        db.status("startup_live_pending", "yes")
        db.status("live_ready", "blocked")
        app.run()
        assert next(
            item for item in app.button if item.label == "Resume with LIVE"
        ).disabled
        db.status("live_ready", "yes")
        app.run()
        assert next(
            item for item in app.button if item.label == "Resume with LIVE"
        ).disabled
        next(
            item for item in app.button if item.label == "Resume with LIVE"
        ).click().run()
        assert db.one("SELECT 1 FROM commands WHERE action='resume'") is None
        app.checkbox(key="confirm_resume_live_ares-native").set_value(True).run()
        next(
            item for item in app.button if item.label == "Resume with LIVE"
        ).click().run()
        assert_command_signed(
            db.one("SELECT * FROM commands WHERE action='resume'"), "resume"
        )

        mode = next(item for item in app.radio if item.label == "New-entry mode")
        mode.set_value("LIVE").run()
        assert next(
            item for item in app.button if item.label == "Apply mode request"
        ).disabled
        assert db.one("SELECT 1 FROM commands WHERE action='live'") is None
        app.checkbox(key="confirm_mode_live_ares-native").set_value(True).run()
        next(
            item for item in app.button if item.label == "Apply mode request"
        ).click().run()
        assert_command_signed(
            db.one("SELECT * FROM commands WHERE action='live'"), "live"
        )
        db.status("paused", "false")
        db.status("startup_live_pending", "no")

        with db.db:
            db.write("UPDATE commands SET result='applied' WHERE action='emergency'")
        app.run()
        body = " ".join(item.proto.body for item in app.get("html"))
        assert (
            "Owned exposure or outstanding orders remain." in body
            and "Flat confirmed" not in body
        )
        with db.db:
            db.write("UPDATE orders SET status='SKIPPED'")
            row = db.one("SELECT id FROM trades")
            assert row is not None
            db.finalize(row["id"])
        app.run()
        body = " ".join(item.proto.body for item in app.get("html"))
        assert "Flat confirmed for this ledger" in body and "<i></i>Idle</span>" in body
        db.status("runtime", "stopped")
        app.run()
        body = " ".join(item.proto.body for item in app.get("html"))
        assert "Flat status is unconfirmed" in body and ">Offline</span>" in body
        assert all(
            item.disabled
            for item in app.button
            if item.label in {"Pause entries", "Request emergency exit"}
        )
    finally:
        original.db.close()
        engine.ledger.db.close()


def test_dashboard_marks_open_trades_from_fresh_ledger_quotes(
    tmp_path: Path, monkeypatch
) -> None:
    script = config.ROOT / "src/ares/dashboard.py"
    engine = demo_engine(tmp_path / "data/demo.sqlite3")
    engine.recover()
    try:
        seed_quote(engine)
        engine.ingest(message(1, fixture(ENTRY)))
        asyncio.run(engine.dispatch_once())
        quote = engine.quotes.get(SECURITY)
        assert quote is not None
        engine.ledger.replace_market_marks({SECURITY: quote})
        engine.ledger.status("runtime", "fixture replay")
        engine.ledger.status("heartbeat", utc())
        monkeypatch.setattr(config, "ROOT", tmp_path)
        monkeypatch.setattr(config, "PRIVATE", tmp_path / "data/private")
        monkeypatch.setenv("ARES_DASHBOARD_DEMO", "1")
        app = AppTest.from_file(str(script)).run()
        assert not app.exception
        trades = next(
            item.proto.body for item in app.get("html") if "Best bid" in item.proto.body
        )
        assert "₹99.95" in trades and 'class="num loss"' in trades
        with engine.ledger.db:
            engine.ledger.write(
                "UPDATE market_marks SET observed_at='2000-01-01T00:00:00+00:00'"
            )
        engine.ledger.status("heartbeat", "2000-01-01T00:00:00+00:00")
        app.run()
        assert not app.exception
        trades = next(
            item.proto.body for item in app.get("html") if "Best bid" in item.proto.body
        )
        assert "₹99.95" not in trades
        assert any("Collector offline" in item.proto.body for item in app.get("html"))
    finally:
        engine.ledger.db.close()


def test_equity_session_closes_and_intraday_drawdown():
    from ares.dashboard import session_equity

    points, dd = session_equity(
        [
            dict(observed_at="2026-12-24T04:01:00+00:00", gross=120),
            dict(observed_at="2026-12-24T05:01:00+00:00", gross=-80),
            dict(observed_at="2026-12-28T04:01:00+00:00", gross=100),
        ]
    )
    assert points == [
        dict(day="2026-12-24", Daily=40, Gross=40),
        dict(day="2026-12-28", Daily=100, Gross=140),
    ]
    assert dd == -80


def test_historical_trigger_and_reused_security():
    from ares.dashboard import contract_name, stop_label

    row = dict(
        filled_stop="57.45",
        option_sl="42.20",
        t1_handled=1,
        avg_buy=51.75,
        option_t1="63.15",
        tick=".05",
        runner_peak=None,
        trail_floor=None,
    )
    assert stop_label(row) == "Fixed profit lock"
    assert stop_label(dict(row, filled_stop="60.10")) == "Runner SL"
    assert (
        stop_label(
            dict(row, filled_stop="60.10", runner_peak="68.45", trail_floor="60.10")
        )
        == "Runner trailing SL"
    )
    assert stop_label(dict(row, filled_stop="42.20")) == "Initial SL"
    old = dict(
        expiry="2026-12-29",
        security="64019",
        entry_event='{"kind":"entry","strike":"25400","option":"CE"}',
    )
    other = SimpleNamespace(expiry=datetime(2027, 1, 5).date())
    assert contract_name(old, other) == "NIFTY 25400 CE"
    assert contract_name(dict(old, entry_event="{}"), other) == "NIFTY · 64019"


def test_closed_runner_uses_filled_trigger_over_stale_target(tmp_path: Path) -> None:
    from ares.dashboard import trade_rows

    db = seed_talos_dashboard(tmp_path / "fixed.sqlite3")
    try:
        with db.db:
            db.write(
                "UPDATE trades SET state='CLOSED',exit_trigger='option SL',stop_target='91'"
            )
            db.write(
                "UPDATE orders SET status='TRADED',trigger_price='110' WHERE trigger_price IS NOT NULL"
            )
            db.write(
                "INSERT INTO fills SELECT id,'final',65,'109.80',? FROM orders WHERE trigger_price IS NOT NULL",
                (utc(),),
            )
        assert (
            trade_rows(
                db.db, {}, {}, None, closed_window=("2000", "2100"), mode="LIVE"
            )[0][13][0]
            == "Fixed profit lock"
        )
    finally:
        db.db.close()
