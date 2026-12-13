"""Render the dashboard with a real fixture ledger through Streamlit AppTest."""

import asyncio
from pathlib import Path

from streamlit.testing.v1 import AppTest

from ares import config
from ares.replay import demo_engine, replay_demo


def test_dashboard_render_and_pause(tmp_path: Path, monkeypatch) -> None:
    script = config.ROOT / "src/ares/dashboard.py"
    engine = demo_engine(tmp_path / "data/demo.sqlite3")
    engine.recover()
    asyncio.run(replay_demo(engine))
    try:
        monkeypatch.setattr(config, "ROOT", tmp_path)
        monkeypatch.setattr(config, "PRIVATE", tmp_path / "data/private")
        monkeypatch.setenv("ARES_DASHBOARD_DEMO", "1")
        app = AppTest.from_file(str(script)).run()
        assert not app.exception
        assert app.metric[0].value == "SHADOW"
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
