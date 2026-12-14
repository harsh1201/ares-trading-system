"""Render the dashboard with a real fixture ledger through Streamlit AppTest."""

import asyncio
from pathlib import Path

from streamlit.testing.v1 import AppTest

from ares import config
from ares.ledger import utc
from ares.replay import (
    ENTRY,
    SECURITY,
    demo_engine,
    fixture,
    message,
    replay_demo,
    seed_quote,
)


def test_dashboard_render_and_pause(tmp_path: Path, monkeypatch) -> None:
    script = config.ROOT / "src/ares/dashboard.py"
    engine = demo_engine(tmp_path / "data/demo.sqlite3")
    engine.recover()
    engine.ledger.status("runtime", "fixture replay")
    engine.ledger.status("heartbeat", utc())
    asyncio.run(replay_demo(engine))
    try:
        monkeypatch.setattr(config, "ROOT", tmp_path)
        monkeypatch.setattr(config, "PRIVATE", tmp_path / "data/private")
        monkeypatch.setenv("ARES_DASHBOARD_DEMO", "1")
        app = AppTest.from_file(str(script)).run()
        assert not app.exception
        body = " ".join(item.proto.body for item in app.get("html"))
        assert "ARES Trading System" in body and "SHADOW" in body
        assert "Closed trades" in body and "Gross session P&amp;L" in body.replace(
            "&", "&amp;"
        )
        assert (
            "Simulated acknowledgement" in body
            and "Broker acknowledgement</td>" not in body
        )
        assert any(
            item.label == "Activate LIVE for new entries" and item.disabled
            for item in app.button
        )
        pause = next(item for item in app.button if item.label == "Pause new entries")
        pause.click().run()
        assert not app.exception
        engine.control()
        assert engine.paused
    finally:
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
            item.proto.body
            for item in app.get("html")
            if "Current option price" in item.proto.body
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
            item.proto.body
            for item in app.get("html")
            if "Current option price" in item.proto.body
        )
        assert "₹99.95" not in trades
        assert any(">Stale</span>" in item.proto.body for item in app.get("html"))
    finally:
        engine.ledger.db.close()
