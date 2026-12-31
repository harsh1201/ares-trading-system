"""Exercise data recovery without a Telegram connection or live orders."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_independent_shadow import NOW, TRADE, Clock, book, make_engine
from test_representative_replay import FIXTURES, replay_message

from ares.ingestion import envelope, recover_messages
from ares.ledger import Ledger
from ares.replay import SOURCE


class History:
    def __init__(self, *messages: SimpleNamespace) -> None:
        self.messages = messages
        self.requested: list[int] = []

    async def iter_messages(
        self, source: int, *, min_id: int, reverse: bool, limit: int
    ) -> AsyncIterator[SimpleNamespace]:
        assert source == SOURCE and reverse and limit == 100
        self.requested.append(min_id)
        for message in self.messages:
            if message.id > min_id:
                yield message


def raw_signal(text: str, message: int, *, age: int = 0) -> SimpleNamespace:
    sent = NOW - timedelta(seconds=age)
    event = replay_message(text, message, sent)
    return SimpleNamespace(
        chat_id=event.source,
        id=message,
        date=sent,
        edit_date=None,
        raw_text=event.text,
        fwd_from=None,
        sender_id=SOURCE,
    )


def test_history_gap_accounts_for_fresh_and_stale_entries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("ares.ingestion.datetime", Clock)
    monkeypatch.setattr("ares.execution.datetime", Clock)
    engine = make_engine(tmp_path / "gap.sqlite3")
    engine.market_state(True)
    old = raw_signal(FIXTURES[0].replace("LAB-472", "LAB-470"), 2, age=12)
    fresh = raw_signal(FIXTURES[0], 5)
    history = History(old, fresh)

    async def run() -> None:
        engine.ledger.status(f"telegram_cursor_{SOURCE}", "1")
        await recover_messages(engine, history, SOURCE, (3600, False))
        await recover_messages(engine, history, SOURCE, (3600, False))
        assert history.requested == [1, 5]
        assert engine.ledger.setting("telegram_recovered_count") == "2"
        assert [
            tuple(row)
            for row in engine.ledger.all(
                "SELECT message,outcome FROM messages ORDER BY message"
            )
        ] == [
            (2, "stale recovered entry; audit only"),
            (5, "entry prepared"),
        ]

    try:
        asyncio.run(run())
    finally:
        engine.ledger.db.close()


@pytest.mark.parametrize("within_future_tolerance", [False, True])
def test_recovered_authenticated_close_survives_prior_audit_and_pause(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, within_future_tolerance: bool
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    engine = make_engine(tmp_path / "closure.sqlite3")
    engine.settings = replace(
        engine.settings, trusted_senders={SOURCE: frozenset({SOURCE})}
    )
    engine.market_state(True)
    book(engine, "95.95", "96.10")

    async def run() -> None:
        assert engine.ingest(replay_message(FIXTURES[0], 1, NOW)) == "entry prepared"
        await engine.dispatch_once()
        assert engine.ledger.trade(TRADE)["remaining"] > 0
        engine.paused = True
        engine.capture_only = True
        observed = NOW + timedelta(seconds=engine.settings.max_age + 120)
        sent = NOW + timedelta(seconds=2)
        stale_push = replay_message(FIXTURES[-1], 6, sent, observed=observed)
        assert engine.ingest(stale_push) == "stale mutation update; operator review"
        too_early = replay_message(
            FIXTURES[-1],
            7,
            NOW - timedelta(seconds=1),
            observed=observed,
            historical=True,
        )
        assert (
            engine.ingest(replace(too_early, recovered=True)) == "update precedes entry"
        )
        future = replay_message(
            FIXTURES[-1],
            8,
            observed + timedelta(seconds=6, milliseconds=1),
            observed=observed,
            historical=True,
        )
        assert (
            engine.ingest(replace(future, recovered=True))
            == "stale mutation update; operator review"
        )
        close = replay_message(
            FIXTURES[-1],
            10,
            observed + timedelta(seconds=6) if within_future_tolerance else sent,
            observed=observed,
            historical=True,
        )
        assert engine.ingest(
            replace(close, message_id=9, recovered=True, sender=97)
        ) == ("historical; audit only")
        assert engine.ingest(close) == "historical; audit only"
        recovered = replace(close, recovered=True)
        assert engine.ingest(recovered) == "full exit requested"
        assert engine.ingest(recovered) == "duplicate revision"
        await engine.dispatch_once()
        assert engine.ledger.trade(TRADE)["remaining"] == 0

    try:
        asyncio.run(run())
    finally:
        engine.ledger.db.close()


@pytest.mark.parametrize(
    "text",
    [
        FIXTURES[1],
        FIXTURES[2],
        "#LAB-472 TRADE UPDATE\nAction: Target 2 Reached!\nStatus: T2_REACHED",
        "#LAB-472 TRADE UPDATE\nAction: Stop Loss Updated.\n"
        "New SL: 25050\nStatus: SL_UPDATED",
        FIXTURES[-1],
    ],
    ids=["t1", "atr", "t2", "spot-sl", "closed"],
)
def test_mutations_obey_shared_future_tolerance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str
) -> None:
    monkeypatch.setattr("ares.execution.datetime", Clock)
    engine = make_engine(tmp_path / "update.sqlite3")
    engine.market_state(True)
    book(engine, "95.95", "96.10")

    async def run() -> None:
        assert engine.ingest(replay_message(FIXTURES[0], 1, NOW)) == "entry prepared"
        await engine.dispatch_once()
        assert engine.ledger.trade(TRADE)["remaining"] > 0
        observed = NOW + timedelta(seconds=1)
        invalid = replay_message(
            text, 2, observed + timedelta(seconds=6, milliseconds=1), observed=observed
        )
        assert engine.ingest(invalid) == "stale mutation update; operator review"
        assert not engine.ledger.trade(TRADE)["close_all"]
        valid = replay_message(
            text, 3, observed + timedelta(seconds=6), observed=observed
        )
        if text == FIXTURES[-1]:
            assert engine.ingest(valid) == "full exit requested"
            assert (
                engine.ingest(replace(valid, revision="edited"))
                == "mutation already applied for message"
            )
        else:
            assert engine.ingest(valid) == "provider update recorded"
        assert engine.ingest(valid) == "duplicate revision"

    try:
        asyncio.run(run())
    finally:
        engine.ledger.db.close()


def test_native_archive_survives_edit_deletion_and_restart(tmp_path, monkeypatch):
    monkeypatch.setattr("ares.ingestion.datetime", Clock)
    monkeypatch.setattr("ares.execution.datetime", Clock)
    path = tmp_path / "native.sqlite3"
    engine = make_engine(path)
    engine.ledger.db.close()
    engine.ledger = Ledger(path, retain_revisions=True)
    engine.market_state(True)
    book(engine, "95.95", "96.10")
    raw = raw_signal(FIXTURES[0], 1)
    original = envelope(raw, False, 86400)
    try:
        assert engine.ingest(original) == "entry prepared"
        asyncio.run(engine.dispatch_once())
        owned = engine.ledger.trade(TRADE)["remaining"]
        assert owned > 0
        raw.edit_date = NOW
        raw.raw_text += " "
        engine.ingest(envelope(raw, False, 86400))
        engine.ledger.redact_message(SOURCE, 1)
        deletion = replace(original, operation="delete", revision="delete", text="")
        assert engine.ingest(deletion) == "deletion recorded"
        expired = raw_signal(FIXTURES[-1], 9, age=86401)
        msg = envelope(expired, False, 86400, recovered=True)
        assert not msg.text and not msg.recovered
        engine.ingest(msg)
        assert engine.ledger.trade(TRADE)["remaining"] == owned
        assert not engine.ledger.trade(TRADE)["close_all"]
        assert not engine.ledger.one("SELECT 1 FROM orders WHERE side='SELL'")
    finally:
        engine.ledger.db.close()
    ledger = Ledger(path, retain_revisions=True)
    try:
        ledger.redact_expired()
        rows = ledger.all(
            "SELECT operation,raw,erase_at FROM messages WHERE message=1 ORDER BY id"
        )
        assert [tuple(row) for row in rows] == [
            ("new", original.text, None),
            ("edit", raw.raw_text, None),
            ("delete", "", None),
        ]
    finally:
        ledger.db.close()
