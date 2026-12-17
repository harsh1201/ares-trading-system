"""Replay the four 17 Dec executions through ARES with a mock Dhan transport.

Run with PYTHONPATH pointing to the revision's src and this checkout's tests.
Supply an empty output directory for the disposable ledgers. No broker access.
"""

import argparse
import asyncio
import json
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from inspect import signature
from pathlib import Path
from statistics import median
from time import perf_counter, perf_counter_ns
from typing import Any

import httpx
from test_independent_shadow import CONTRACT, SOURCE, make_engine, replay_message
from test_talos import DhanBook

from ares import execution, talos
from ares.broker import Dhan
from ares.instruments import Instruments
from ares.ledger import Ledger
from ares.main import dispatcher, reconcile
from ares.market_data import Quotes
from ares.models import IST, Mode, Quote
from ares.super_orders import SuperOrderAdapter


@dataclass(frozen=True)
class Tape:
    signal: str
    strike: int
    option: str
    anchor: str
    stop: str
    t1: str
    t2: str
    entry: tuple[str, str, str]
    exit: tuple[str, str, str]
    buy: float
    sell: float
    quote_ms: int
    local_t1: bool = False


TAPES = (
    Tape(
        "3482",
        25650,
        "PE",
        "172.85",
        "161.25",
        "187.35",
        "226.45",
        ("173.50", "173.90", "174.05"),
        ("162.40", "162.65", "162.65"),
        173.70,
        162.60,
        52,
    ),
    Tape(
        "1164",
        25600,
        "CE",
        "151.05",
        "139.70",
        "163.90",
        "174.65",
        ("151.20", "151.60", "151.00"),
        ("163.55", "163.95", "163.95"),
        150.90,
        163.30,
        55,
        True,
    ),
    Tape(
        "0256",
        25700,
        "CE",
        "144.05",
        "131.35",
        "154.25",
        "172.80",
        ("143.05", "143.45", "143.45"),
        ("137.40", "137.70", "137.70"),
        143.65,
        138.60,
        76,
    ),
    Tape(
        "9769",
        25650,
        "CE",
        "147.40",
        "135.85",
        "160.30",
        "194.95",
        ("146.55", "146.85", "146.55"),
        ("137.35", "137.70", "137.75"),
        145.80,
        137.10,
        117,
    ),
)


async def replay(path: Path, tape: Tape, rtt: float) -> dict[str, Any]:
    origin = datetime(2026, 12, 17, 10, tzinfo=IST)
    t0 = perf_counter()
    stamps: dict[str, float] = {}
    protected, flat = asyncio.Event(), asyncio.Event()
    requests: list[tuple[float, str, str]] = []

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return (origin + timedelta(seconds=perf_counter() - t0)).astimezone(tz)

    class RetainedBook(DhanBook):
        def fill(self, oid: str, units: int, price: float) -> None:
            order = self.orders[oid]
            fill = tape.buy if order["transactionType"] == "BUY" else tape.sell
            super().fill(oid, units, fill)
            if order["transactionType"] == "BUY":
                stamps["mock_buy_fill"] = perf_counter()

    def event(name: str, *_args, **fields: Any) -> None:
        stamp = perf_counter()
        side = fields.get("side")
        trigger = fields.get("trigger")
        status = fields.get("status")
        if name == "order_dispatch":
            phase = "buy" if side == "BUY" else "arm" if trigger else "sell"
        elif name == "broker_snapshot" and status == "TRADED" and side == "BUY":
            phase = "fill"
        elif name == "broker_snapshot" and status == "PENDING" and trigger:
            phase = "protected"
            protected.set()
        elif name == "broker_snapshot" and status == "CANCELLED" and trigger:
            phase = "cancel"
        elif name == "protection_gap_ended" and fields.get("flat"):
            phase = "flat"
            flat.set()
        else:
            return
        stamps.setdefault(phase, stamp)

    execution.datetime = talos.datetime = Clock
    execution.lifecycle = talos.lifecycle = event
    remote = RetainedBook()

    async def transport(request: httpx.Request) -> httpx.Response:
        requests.append((perf_counter(), request.method, request.url.path))
        await asyncio.sleep(rtt)
        return remote(request)

    base = make_engine(path / (tape.signal + "-shadow.sqlite3"))
    base.ledger.db.close()
    contract = replace(
        CONTRACT,
        expiry=date(2026, 12, 22),
        strike=Decimal(tape.strike),
        option=tape.option,
    )
    settings = replace(
        base.settings,
        live=replace(
            base.settings.shadow,
            expiry=contract.expiry,
            entry_buffer_inr=None,
            confirmed=True,
            exclusive_intraday=True,
            session_day=origin.date(),
            session_start=time(9, 15),
            session_end=time(15),
        ),
        native_live_account="9901",
        native_provider_max_age=180,
        normal_live_validation_day=origin.date(),
        native_startup_live=True,
        trusted_senders={SOURCE: frozenset({SOURCE})},
        talos_broker_verified=True,
    )
    kwargs = (
        {"native_pacing": True} if "native_pacing" in signature(Dhan).parameters else {}
    )
    adapter = Dhan(
        "9901",
        "mock-only",
        2,
        httpx.MockTransport(transport),
        account_read_rps=4,
        **kwargs,
    )
    ledger = Ledger(path / (tape.signal + ".sqlite3"))
    engine = execution.Engine(
        settings,
        ledger,
        Instruments([contract]),
        Quotes(3, 8),
        adapter,
        "fixture",
        native=SuperOrderAdapter(adapter, approved_account="9901", intraday_only=True),
        normal_native=True,
    )
    engine.recover()
    engine.mode = Mode.LIVE
    engine.startup_live_pending = False
    engine.telegram_ready = engine.native_order_access = True
    engine.market_state(True)

    levels = tape.entry

    def quote(bid: str, ask: str, ltp: str) -> None:
        engine.observe_market_quote(
            contract.security_id,
            Quote(
                Decimal(bid), Decimal(ask), 650, 650, perf_counter_ns(), Decimal(ltp)
            ),
        )

    async def refresh_book() -> None:
        while True:
            quote(*levels)
            await asyncio.sleep(0.12)

    async def reconcile_on_submission() -> None:
        await engine.reconcile_wakeup.wait()
        await reconcile(engine)

    tasks = []
    try:
        await engine.reconcile_once()
        # Model an entry between two routine flat scans, with fresh signed scope.
        await asyncio.sleep(1.05)
        warmup = len(requests)
        tasks = [
            asyncio.create_task(dispatcher(engine)),
            asyncio.create_task(reconcile_on_submission()),
        ]
        text = (
            f"#{tape.signal} SIGNAL DETECTED\nSpot: 25593.15 \u26a1 Trade: {tape.strike} {tape.option}\n"
            "Entry: 25593.15\nSL: 25609.15\nTarget: T1=25568.15 | T2=25500.00\n"
            f"Option Entry: Rs {tape.anchor} (LTP: Rs {tape.anchor})\n"
            f"Option SL: Rs {tape.stop}\nOption Target: T1=Rs {tape.t1} | T2=Rs {tape.t2}"
        ).replace("Rs ", "\u20b9 ")
        stamps["receipt"] = perf_counter()
        outcome = engine.ingest(replay_message(text, 1, Clock.now(IST)))
        assert outcome == "entry prepared", outcome
        await asyncio.sleep(tape.quote_ms / 1000)
        tasks.append(asyncio.create_task(refresh_book()))
        await asyncio.wait_for(protected.wait(), 10)

        # Start from settled working protection, as in the captured exits.
        await asyncio.sleep(0.75)
        levels = tape.exit
        stamps["trigger"] = perf_counter()
        if tape.local_t1:
            quote(tape.t1, str(Decimal(tape.t1) + Decimal("0.10")), tape.t1)
            quote(*levels)
        else:
            quote(*levels)
            closed = (
                f"#{tape.signal} TRADE UPDATE\nAction: Trade Closed.\nStatus: CLOSED"
            )
            assert (
                engine.ingest(replay_message(closed, 2, Clock.now(IST)))
                == "full exit requested"
            )
        await asyncio.wait_for(flat.wait(), 10)
        row = ledger.one("SELECT * FROM ownership")
        assert row is not None and row["remaining"] == 0 and row["state"] == "CLOSED"
        assert (
            len(remote.orders) == 3 and len(remote.mutations) == 4 and remote.net == 0
        )
        assert remote.orders["2"]["orderStatus"] == "CANCELLED"
        assert not remote.fills.get("2")
        spans = (
            ("receipt", "buy"),
            ("buy", "fill"),
            ("fill", "arm"),
            ("fill", "protected"),
            ("cancel", "sell"),
            ("trigger", "flat"),
        )
        keys = [
            "buy_dispatch",
            "buy_fill",
            "arm_dispatch",
            "protection",
            "cancel_sell",
            "exit_flat",
        ]
        count = {f"{method} {endpoint}": 0 for _, method, endpoint in requests[warmup:]}
        for _, method, endpoint in requests[warmup:]:
            count[f"{method} {endpoint}"] += 1
        max_second = max(
            sum(start <= stamp < start + 1 for stamp, _, _ in requests)
            for start, _, _ in requests
        )
        mutation_starts = [t for t, method, _ in requests if method != "GET"]
        min_mutation_ms = 1000 * min(
            b - a for a, b in zip(mutation_starts, mutation_starts[1:])
        )
        if kwargs:
            assert max_second <= 6 and min_mutation_ms >= 499
        return {
            "signal": tape.signal,
            "mock_fill_to_arm_ms": round(
                1000 * (stamps["arm"] - stamps["mock_buy_fill"]), 1
            ),
            **{
                key: round(1000 * (stamps[b] - stamps[a]), 1)
                for key, (a, b) in zip(keys, spans, strict=True)
            },
            "requests": sum(count.values()),
            "positions": count.get("GET /v2/positions", 0),
            "max_requests_per_second": max_second,
            "min_mutation_spacing_ms": round(
                1000 * min(b - a for a, b in zip(mutation_starts, mutation_starts[1:])),
                1,
            ),
            "broker_mutations": [body for _, _, body in remote.mutations],
        }
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        ledger.db.close()
        await adapter.http.aclose()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rtt-ms", type=float, default=60)
    options = parser.parse_args()
    options.output.mkdir(parents=True, exist_ok=False)
    rows = [await replay(options.output, tape, options.rtt_ms / 1000) for tape in TAPES]
    metrics = (
        "buy_dispatch",
        "buy_fill",
        "arm_dispatch",
        "protection",
        "cancel_sell",
        "exit_flat",
    )
    result = {
        "rtt_ms": options.rtt_ms,
        "rows": rows,
        "medians_ms": {key: median(row[key] for row in rows) for key in metrics},
        "requests": sum(row["requests"] for row in rows),
        "positions": sum(row["positions"] for row in rows),
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
