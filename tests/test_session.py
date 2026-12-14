import asyncio
from pathlib import Path

import httpx
import pytest

from ares.broker import BrokerError, Dhan
from ares.ledger import Ledger
from ares.replay import ENTRY, demo_engine, fixture, message
from ares.session import ledger_state, session_state


def test_shutdown_requires_known_flat_ledgers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("ares.session.ROOT", tmp_path)
    shadow_path = tmp_path / "data/ares.sqlite3"
    shadow = demo_engine(shadow_path)
    native = Ledger(tmp_path / "data/ares-native.sqlite3")
    try:
        assert asyncio.run(session_state("shadow")) == {
            "shadow_flat": True,
            "native_flat": True,
        }
        assert not asyncio.run(session_state("native"))["native_flat"]
        assert shadow.ingest(message(1, fixture(ENTRY))) == "entry prepared"
        assert not ledger_state(shadow_path).flat
        assert not asyncio.run(session_state("shadow"))["shadow_flat"]
    finally:
        shadow.ledger.db.close()
        native.db.close()


def test_session_account_reads_cannot_place_modify_or_cancel() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        return httpx.Response(200, json=[])

    async def verify() -> None:
        dhan = Dhan(
            "9001",
            "test-token",
            1000,
            httpx.MockTransport(respond),
            read_only=True,
            account_read=True,
        )
        try:
            assert await dhan.account(intraday_only=True) == ({}, set())
            for verb in ("POST", "PUT", "DELETE"):
                with pytest.raises(BrokerError, match="read-only"):
                    await dhan.request(verb, "orders")
        finally:
            await dhan.http.aclose()

    asyncio.run(verify())
