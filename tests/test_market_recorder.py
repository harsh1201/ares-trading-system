import asyncio
import errno
import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from threading import Event
from time import perf_counter, perf_counter_ns, sleep
from typing import Any

import httpx
import pytest
from test_representative_replay import FIXTURES, replay_message
from test_talos import DhanBook
from test_unattended import EXPIRY, TRADE, Clock, start

from ares.broker import Dhan
from ares.market_recorder import CaptureFiles, MarketRecorder, Stamp
from ares.market_research import join, records
from ares.market_stream import (
    DEPTH,
    FULL_DEPTH_OFFSET,
    FULL_SIZE,
    HEADER,
    LAST_PRICE,
    TICKER,
    TRADE_TIME,
    stream_session,
)
from ares.models import IST, Quote


def quote() -> Quote:
    return Quote(
        Decimal(96), Decimal("96.10"), 195, 260, perf_counter_ns(), Decimal("96.05")
    )


def saved(root: Path) -> list[dict[str, Any]]:
    return [row for folder in sorted(root.glob("20*")) for row in records(folder)]


def finish(recorder: MarketRecorder) -> None:
    recorder.stop()
    recorder.worker.join(4)
    assert not recorder.worker.is_alive()
    assert not recorder.failed


def eventually(predicate, duration: float = 4) -> None:
    limit = perf_counter() + duration
    while not predicate():
        assert perf_counter() < limit
        sleep(0.01)


def test_stalled_writer_keeps_high_rate_bounded_and_reports_sequence_drops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    blocked, release = Event(), Event()
    append = CaptureFiles.append

    def stalled(self, stamp, payload):
        blocked.set()
        assert release.wait(10)
        append(self, stamp, payload)

    monkeypatch.setattr(CaptureFiles, "append", stalled)
    recorder = MarketRecorder(tmp_path, queue_size=64)
    assert blocked.wait(3)
    recorder.connected(None, 3)
    recorder.entry("111", "trade", "buy", perf_counter_ns())
    snapshot = quote()
    try:
        t0 = perf_counter()
        for _ in range(50_000):
            recorder.quote("111", datetime.now(UTC), snapshot, True)
        assert perf_counter() - t0 < 3
        assert len(recorder.queue) == 64
        assert not list(tmp_path.glob("*/*.jsonl"))
    finally:
        release.set()
        finish(recorder)
    rows = saved(tmp_path)
    dropped = [r for r in rows if r["kind"] == "recorder_drop"]
    assert sum(r["count"] for r in dropped) >= 50_000 - 64
    assert all(
        r["to"] >= r["from"]
        for r in (
            {"to": r["monotonic_ns"], "from": r["from_monotonic_ns"]} for r in dropped
        )
    )
    assert rows[-1]["kind"] == "run_end"


def test_disconnect_reconnect_and_unusable_book_produce_gap_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    start_stamp = Stamp.now()
    stamp = start_stamp
    monkeypatch.setattr(Stamp, "now", lambda: stamp)
    recorder = MarketRecorder(tmp_path)

    def advance(seconds: int) -> None:
        nonlocal stamp
        stamp = Stamp(
            start_stamp.utc + timedelta(seconds=seconds),
            start_stamp.ns + seconds * 1_000_000_000,
        )

    def book(usable: bool) -> None:
        recorder.quote(
            "111", stamp.utc, Quote(Decimal(96), Decimal(97), 65, 130, stamp.ns), usable
        )

    recorder.connected("13", 3)
    recorder.entry("111", "trade", "buy", stamp.ns)
    advance(1)
    book(True)
    recorder.ticker("13", stamp.utc, Decimal("25000.50"), 12345, stamp.ns)
    advance(2)
    book(False)
    advance(4)
    book(True)
    advance(6)
    recorder.disconnected()
    advance(7)
    recorder.disconnected()
    advance(11)
    recorder.connected("13", 3)
    advance(12)
    book(True)
    recorder.sync([])
    finish(recorder)
    rows = saved(tmp_path)
    assert [r["kind"] for r in rows].count("feed_connected") == 2
    assert [r["kind"] for r in rows].count("feed_disconnected") == 1
    gap = next(r for r in rows if r["kind"] == "feed_gap")
    assert gap["monotonic_ns"] - gap["from_monotonic_ns"] == 5_000_000_000
    assert any(r["kind"] == "book_unusable" for r in rows)
    assert any(r["kind"] == "missing_quote" and r["security_id"] == "111" for r in rows)
    assert next(r for r in rows if r["kind"] == "nifty_tick")["ltp"] == "25000.50"
    assert [r["trade_ids"] for r in rows if r["kind"] == "scope"] == [["trade"], []]


def test_storage_full_drops_capture_and_recovers_without_waiting_on_producer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    disk_full, seen = Event(), Event()
    append = CaptureFiles.append

    def storage(self, stamp, payload):
        if disk_full.is_set():
            seen.set()
            raise OSError(errno.ENOSPC, "mock disk full")
        append(self, stamp, payload)

    monkeypatch.setattr(CaptureFiles, "append", storage)
    recorder = MarketRecorder(tmp_path, retry_seconds=0.02, queue_size=64)
    try:
        eventually(lambda: any(r["kind"] == "run_start" for r in saved(tmp_path)))
        recorder.entry("111", "trade", "buy", perf_counter_ns())
        eventually(lambda: any(r["kind"] == "entry_intent" for r in saved(tmp_path)))
        disk_full.set()
        recorder.quote("111", datetime.now(UTC), quote(), True)
        assert seen.wait(3)
        for _ in range(500):
            recorder.quote("111", datetime.now(UTC), quote(), True)
        assert len(recorder.queue) <= 64
        disk_full.clear()
        eventually(lambda: not recorder.queue)
        recorder.quote("111", datetime.now(UTC), quote(), True)
        eventually(lambda: any(r["kind"] == "recorder_drop" for r in saved(tmp_path)))
    finally:
        disk_full.clear()
        finish(recorder)
    rows = saved(tmp_path)
    assert any(r["kind"] == "option_book" for r in rows)
    assert sum(r["storage_failures"] for r in rows if r["kind"] == "recorder_drop") >= 1
    assert rows[-1]["kind"] == "run_end"


def test_rotation_and_retention_only_prune_capture_segments(tmp_path: Path) -> None:
    now = Stamp.now()
    day = now.utc.astimezone(IST).date()
    old = tmp_path / (day - timedelta(days=3)).isoformat()
    old.mkdir()
    stale = old / ("capture-" + "0" * 23 + "-" + "a" * 32 + "-1.jsonl")
    stale.write_bytes(b"{}\n")
    untouched = old / "other.jsonl"
    untouched.write_bytes(b"keep")
    files = CaptureFiles(
        tmp_path, "b" * 32, segment_bytes=96, total_bytes=192, retention_days=2
    )
    try:
        for _ in range(12):
            files.append(now, b"x" * 31 + b"\n")
        partitions = files.segments()
        assert len(partitions) == 2
        assert all(path.stat().st_size <= 96 for path in partitions)
        assert sum(p.stat().st_size for p in partitions) == 192
    finally:
        files.close()
    assert not stale.exists() and untouched.read_bytes() == b"keep"
    assert all(path.parent.name == day.isoformat() for path in partitions)


def test_abrupt_exit_and_torn_tail_recover_into_new_segment(tmp_path: Path) -> None:
    source = Path(__file__).resolve().parents[1] / "src"
    subprocess_code = """
import os, sys, time
from pathlib import Path
from ares.market_recorder import MarketRecorder
root = Path(sys.argv[1])
r = MarketRecorder(root)
limit = time.perf_counter() + 4
while not any(p.stat().st_size for p in root.glob('*/*.jsonl')):
    if time.perf_counter() >= limit:
        raise SystemExit(2)
    time.sleep(.01)
os._exit(17)
"""
    result = subprocess.run(
        [sys.executable, "-B", "-c", subprocess_code, str(tmp_path)],
        env={**os.environ, "PYTHONPATH": str(source)},
        timeout=10,
        check=False,
    )
    assert result.returncode == 17
    (old,) = tmp_path.glob("*/*.jsonl")
    with old.open("ab") as stream:
        stream.write(b'{"kind":')
    old_bytes = old.read_bytes()
    recorder = MarketRecorder(tmp_path)
    recorder.entry("111", "trade", "buy", perf_counter_ns())
    finish(recorder)
    rows = saved(tmp_path)
    assert old.read_bytes() == old_bytes
    assert any(r["kind"] == "capture_corruption" for r in rows)
    gap = next(r for r in rows if r["kind"] == "restart_gap")
    assert not gap["previous_clean"] and gap["torn_tail"]
    assert any(r["kind"] == "entry_intent" for r in rows)
    assert rows[-1]["kind"] == "run_end"


@pytest.mark.parametrize("recorder_state", ["available", "failed", "recovered"])
def test_existing_socket_and_broker_behaviour_with_optional_recorder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recorder_state: str
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    recorder = MarketRecorder(tmp_path / "capture")
    remote = DhanBook()
    path = tmp_path / "native.sqlite3"

    if recorder_state == "failed":

        def fail(*args):
            raise RuntimeError("simulated recorder-side fault")

        monkeypatch.setattr(recorder, "entry", fail)

    def packet(security: int) -> bytes:
        value = bytearray(FULL_SIZE)
        HEADER.pack_into(value, 0, 8, FULL_SIZE, 2, security)
        LAST_PRICE.pack_into(value, HEADER.size, 96.05)
        TRADE_TIME.pack_into(value, 14, int(datetime.now(UTC).timestamp()))
        DEPTH.pack_into(value, FULL_DEPTH_OFFSET, 195, 260, 1, 1, 96, 96.10)
        return bytes(value)

    async def run():
        broker = Dhan("9901", "mock", 1000, httpx.MockTransport(remote))
        engine = start(path, broker, EXPIRY)
        if recorder_state != "recovered":
            engine.market_recorder = recorder
        engine.control()
        prepared = engine.ingest(replay_message(FIXTURES[0], 1, Clock.moment))
        assert prepared == "entry prepared"
        assert recorder.failed == (recorder_state == "failed")
        if recorder_state == "available":
            # An already-warm option can tick immediately after durable admission.
            assert recorder.owned == {"990472": (TRADE,)}
        subscribed = asyncio.Event()
        calls = []

        class Socket:
            step = 0

            async def send(self, data):
                message = json.loads(data)
                calls.append(message)
                if message["RequestCode"] == 21 and any(
                    item["SecurityId"] == "990473" for item in message["InstrumentList"]
                ):
                    subscribed.set()

            async def recv(self):
                self.step += 1
                if self.step == 1:
                    return TICKER.pack(
                        2, TICKER.size, 0, 13, 25000, int(datetime.now(UTC).timestamp())
                    )
                await subscribed.wait()
                if self.step == 2:
                    return packet(990472)
                if self.step == 3:
                    return packet(990473)
                raise ConnectionError("mock feed closed")

        try:
            for _ in range(4):
                await engine.reconcile_once()
            assert [
                (r["transactionType"], r["quantity"], r["orderType"])
                for r in remote.orders.values()
            ] == [("BUY", 195, "LIMIT"), ("SELL", 195, "STOP_LOSS")]
            if recorder_state == "recovered":
                # Rebuild recorder scope from owned exposure with no intent event.
                engine.market_recorder = recorder
                assert not recorder.owned
            with pytest.raises(ConnectionError, match="mock feed closed"):
                await asyncio.wait_for(stream_session(Socket(), engine), 1)
            assert calls == [
                {
                    "RequestCode": 15,
                    "InstrumentCount": 1,
                    "InstrumentList": [
                        {"ExchangeSegment": "IDX_I", "SecurityId": "13"}
                    ],
                },
                {
                    "RequestCode": 21,
                    "InstrumentCount": 1,
                    "InstrumentList": [
                        {"ExchangeSegment": "NSE_FNO", "SecurityId": "990472"},
                    ],
                },
                {
                    "RequestCode": 21,
                    "InstrumentCount": 1,
                    "InstrumentList": [
                        {"ExchangeSegment": "NSE_FNO", "SecurityId": "990473"},
                    ],
                },
            ]
        finally:
            engine.ledger.db.close()
            await broker.http.aclose()

    try:
        asyncio.run(run())
    finally:
        recorder.stop()
        recorder.worker.join(4)
    if recorder_state != "failed":
        (folder,) = (tmp_path / "capture").glob("20*")
        ledger_bytes = path.read_bytes()
        data = list(join(folder, path))
        (book,) = [row for row in data if row["kind"] == "option_book"]
        assert book["security_id"] == "990472"
        assert book["bid_qty"] == 195 and book["ask_qty"] == 260
        assert (
            book["bid"] == "96.00" and book["ask"] == "96.10" and book["ltp"] == "96.05"
        )
        assert any(row["kind"] == "nifty_tick" for row in data)
        assert any(row["kind"] == "entry_intent" for row in data) == (
            recorder_state == "available"
        )
        (link,) = [row for row in data if row["kind"] == "trade_link"]
        assert link["trade_id"] == TRADE and link["signal"] == "LAB-472"
        assert len(link["orders"]) == 2 and len(link["fills"]) == 1  # type: ignore[arg-type]
        assert path.read_bytes() == ledger_bytes
        # The durable intent marker remains independently joinable after a dropped scope row.
        if recorder_state == "available":
            stamp = Stamp.now()
            capture_root = tmp_path / "entry-only"
            files = CaptureFiles(capture_root, "c" * 32)
            try:
                files.append(
                    stamp,
                    (
                        json.dumps({"kind": "entry_intent", "trade_id": TRADE}) + "\n"
                    ).encode(),
                )
            finally:
                files.close()
            links = list(
                join(capture_root / stamp.utc.astimezone(IST).date().isoformat(), path)
            )
            assert [row["kind"] for row in links] == ["trade_link", "entry_intent"]
