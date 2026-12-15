"""Replay the 15 December capture at observed order boundaries, without network access."""

import argparse
import asyncio
import json
import sqlite3
import subprocess
from contextlib import closing
from dataclasses import replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns
from types import ModuleType
from typing import Any

import httpx

from ares import config, execution
from ares.broker import BrokerError, Dhan
from ares.instruments import Instruments
from ares.ledger import Ledger, connect_db
from ares.market_data import Quotes
from ares.models import IST, Kind, Message, Mode, Quote, Side, Ticket
from ares.parsers import provisional
from ares.super_orders import SuperOrderAdapter
from ares.talos import stop_limit

DAY = "2026-12-15"
SIGNALS = ("9312", "1822", "7513", "0217", "5293", "2753", "3187", "6469")
INCIDENT_PAUSE = datetime.fromisoformat("2026-12-15T10:02:13.175888+05:30")
RESUMED = datetime.fromisoformat("2026-12-15T10:14:55.953376+05:30")
PAUSE = datetime.fromisoformat("2026-12-15T11:09:39.317573+05:30")


class ReplayClock(datetime):
    current: datetime = datetime.fromisoformat("2026-12-15T09:15:00+05:30")

    @classmethod
    def now(cls, tz: Any = None) -> "ReplayClock":
        return cls.fromtimestamp(
            cls.current.timestamp(), tz or cls.current.astimezone().tzinfo
        )


def legacy_module(path: str, revision: str, root: Path) -> ModuleType:
    result = subprocess.run(
        [
            "git",
            "-c",
            f"safe.directory={root.as_posix()}",
            "show",
            f"{revision}:{path}",
        ],
        cwd=root,
        capture_output=True,
        check=True,
    )
    module = ModuleType(f"replay_{revision}_{Path(path).stem}")
    exec(compile(result.stdout, path, "exec"), module.__dict__)
    return module


def message(row: sqlite3.Row) -> Message:
    return Message(
        row["source"],
        row["message"],
        row["revision"],
        row["operation"],
        row["raw"],
        datetime.fromisoformat(row["sent_at"]),
        datetime.fromisoformat(row["observed_at"]),
        perf_counter_ns(),
        False,
        row["sender"],
    )


def captured_rows(db: sqlite3.Connection) -> dict[str, list[sqlite3.Row]]:
    rows = db.execute(
        """SELECT *,json_extract(event,'$.signal') AS signal
           FROM messages WHERE date(sent_at,'+05:30')=? ORDER BY observed_at,id""",
        (DAY,),
    )
    by_signal: dict[str, list[sqlite3.Row]] = {}
    for row in rows:
        if row["signal"] in SIGNALS:
            if not row["raw"]:
                raise ValueError("A session capture was redacted or is unavailable.")
            by_signal.setdefault(row["signal"], []).append(row)
    if set(by_signal) != set(SIGNALS):
        raise ValueError("The eight expected session signals were not found.")
    return by_signal


def buy_response(db: sqlite3.Connection, trade: sqlite3.Row) -> tuple[dict, list[dict]]:
    # Use the confirmed ledger's quantities/prices in the observed Dhan wire shape.
    fields = db.execute(
        "SELECT * FROM orders WHERE trade=? AND side='BUY'", (trade["id"],)
    ).fetchone()
    assert fields and fields["status"] == "TRADED" and fields["broker_id"]
    oid, sec, qty = fields["broker_id"], trade["security"], fields["quantity"]
    fills = db.execute(
        "SELECT * FROM fills WHERE order_id=?", (fields["id"],)
    ).fetchall()
    identity = {
        "orderId": oid,
        "securityId": sec,
        "transactionType": "BUY",
        "exchangeSegment": "NSE_FNO",
        "productType": "INTRADAY",
    }
    order = identity | {
        "orderStatus": "TRADED",
        "filledQty": sum(f["quantity"] for f in fills),
        "correlationId": fields["id"],
        "quantity": qty,
        "price": fields["price"],
        "orderType": "LIMIT",
        "validity": "DAY",
    }
    return order, [
        identity
        | {
            "exchangeTradeId": f["fill_id"],
            "tradedQuantity": f["quantity"],
            "tradedPrice": f["price"],
        }
        for f in fills
    ]


def actual_trade(db: sqlite3.Connection, signal: str) -> dict[str, Any] | None:
    trade = db.execute(
        "SELECT * FROM ownership WHERE signal=? AND day=? AND mode='LIVE'",
        (signal, DAY),
    ).fetchone()
    if not trade:
        return None
    orders = db.execute(
        "SELECT * FROM orders WHERE trade=? ORDER BY rowid", (trade["id"],)
    ).fetchall()
    totals = {"BUY": Decimal(0), "SELL": Decimal(0)}
    for order in orders:
        fills = db.execute(
            "SELECT quantity,price FROM fills WHERE order_id=?", (order["id"],)
        )
        totals[order["side"]] += sum(q * Decimal(p) for q, p in fills)
    return {
        "security_id": trade["security"],
        "quantity": trade["bought"],
        "entry": trade["avg_buy"],
        "exit": trade["avg_sell"],
        "protection": [o["trigger_price"] for o in orders if o["trigger_price"]],
        "t1_quantity": trade["t1_quantity"],
        "t1_fill": 0,
        "breakeven_stop": None,
        "t2_fill": 0,
        "zero_fill_exit_attempts": sum(
            o["side"] == "SELL"
            and not o["trigger_price"]
            and o["status"] == "CANCELLED"
            for o in orders
        ),
        "closure": trade["exit_trigger"],
        "final_exposure": trade["remaining"],
        "gross_pnl": str(totals["SELL"] - totals["BUY"]),
    }


async def replay(
    scenario: str,
    signal: str,
    rows: list[sqlite3.Row],
    source: sqlite3.Connection,
    settings: config.Settings,
    instruments: Instruments,
    folder: Path,
    legacy: dict[str, tuple[ModuleType, ModuleType]],
) -> dict[str, Any]:
    observed = source.execute(
        "SELECT * FROM ownership WHERE signal=? AND day=? AND mode='LIVE'",
        (signal, DAY),
    ).fetchone()
    order, fills = buy_response(source, observed) if observed else ({}, [])
    mock_order = order.copy()

    def transport(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/v2/")
        if request.method != "GET":
            raise AssertionError(
                "Replay never submits, cancels or modifies broker orders."
            )
        if path.startswith("orders/external/"):
            return httpx.Response(200, json=mock_order)
        if path.startswith("orders/"):
            return httpx.Response(200, json=[mock_order])
        if path.startswith("trades/"):
            return httpx.Response(200, json=fills)
        raise AssertionError(f"Unexpected replay read: {path}")

    engine_cls, broker_cls = execution.Engine, Dhan
    if scenario in {"A", "B"}:
        revision = (
            ("bc9e2f3" if signal == "9312" else "18d570d")
            if scenario == "A"
            else "e859908"
        )
        module, adapter = legacy[revision]
        engine_cls, broker_cls = module.Engine, adapter.Dhan
    broker = broker_cls("fixture", "mock-only", 1000, httpx.MockTransport(transport))
    native = SuperOrderAdapter(
        broker, approved_account=settings.native_live_account, intraday_only=True
    )
    ledger = Ledger(folder / f"{scenario}-{signal}.sqlite3")
    engine = engine_cls(
        settings,
        ledger,
        instruments,
        Quotes(settings.quote_age, settings.quote_batch),
        broker,
        "replay-only",
        native=native,
        normal_native=True,
    )
    engine.recover()
    engine.mode = Mode.LIVE
    engine.startup_live_pending = False
    engine.native_order_access = engine.telegram_ready = True
    engine.market_state(True)
    result: dict[str, Any] = {
        "signal": signal,
        "scenario": scenario,
        "admission": None,
        "quantity": None,
        "entry": None,
        "protection": None,
        "t1": None,
        "breakeven": None,
        "t2": None,
        "closure": None,
        "final_exposure": None,
        "gross_pnl": None,
    }
    try:
        for row in rows:
            msg = message(row)
            ReplayClock.current = msg.observed_at
            engine.paused = scenario != "C-unpaused" and (
                INCIDENT_PAUSE <= msg.observed_at < RESUMED or msg.observed_at >= PAUSE
            )
            engine.ready_ns = perf_counter_ns()
            outcome = engine.ingest(msg)
            entry = json.loads(row["event"])["kind"] == "entry"
            if not entry:
                result["closure"] = outcome
                continue
            result["admission"] = outcome
            intent = ledger.active()
            if not intent:
                continue
            item = intent[0]
            result["quantity"] = item["quantity"]
            if scenario == "C-unpaused":
                result["gate"] = "historical executable quote and fundlimit unavailable"
                continue
            if observed is None:
                continue
            # Advance directly to the accepted BUY boundary, whose actual limit is known.
            # No historical bid or depth is synthesized to justify a dispatch.
            key = item["id"]
            mock_order["correlationId"] = key
            with ledger.db:
                ledger.write(
                    "UPDATE orders SET status='OPEN',price=?,broker_id=? WHERE id=?",
                    (order["price"], order["orderId"], key),
                )
            try:
                snap = await broker.snapshot(
                    Ticket(
                        key,
                        order["securityId"],
                        Side.BUY,
                        order["quantity"],
                        Decimal(order["price"]),
                        "INTRADAY",
                    ),
                    order["orderId"],
                )
            except BrokerError as exc:
                result["snapshot_failure"] = str(exc)
                with ledger.db:
                    ledger.write(
                        "UPDATE orders SET status='UNCERTAIN',note=? WHERE id=?",
                        (str(exc), key),
                    )
            else:
                if scenario == "C":
                    assert engine.talos is not None
                    engine.talos.record(ledger.active()[0], snap)
                else:
                    engine.apply_snapshot(ledger.active()[0], snap)
                owned = ledger.trade(item["trade"])
                result["entry"] = owned["avg_buy"]
                result["t1"] = owned["t1_quantity"]
                if scenario == "C":
                    trigger = Decimal(owned["option_sl"])
                    tick = Decimal(owned["tick"])
                    result["protection"] = {
                        "trigger": str(trigger),
                        "limit": str(
                            stop_limit(trigger, tick, settings.sl_limit_gap_pts)
                        ),
                        "quantity": owned["remaining"],
                        "evidence": "intended from observed BUY; no protective match inferred",
                    }
                if scenario == "B":
                    engine.prepare_normal_stops()
                    protection = ledger.active()
                    if protection:
                        result["protection"] = {
                            "trigger": protection[0]["trigger_price"],
                            "quantity": protection[0]["quantity"],
                            "gate": engine.gate(protection[0])[1],
                        }
        if scenario == "A":
            result["recorded_outcome"] = actual_trade(source, signal)
            if result["recorded_outcome"]:
                result["gross_pnl"] = result["recorded_outcome"]["gross_pnl"]
                result["final_exposure"] = result["recorded_outcome"]["final_exposure"]
        return result
    finally:
        ledger.db.close()
        await broker.http.aclose()


def replay_config(raw: dict[str, list[sqlite3.Row]]) -> config.Settings:
    """Reconstruct the historical gates without reading operator credentials."""
    sources = {
        row["source"]: "ares_provisional" for rows in raw.values() for row in rows
    }
    senders = {
        source: frozenset(
            row["sender"]
            for rows in raw.values()
            for row in rows
            if row["source"] == source and row["sender"] is not None
        )
        for source in sources
    }
    day = date.fromisoformat(DAY)
    shadow = config.Policy(
        2,
        day,
        0,
        "INTRADAY",
        Decimal(0),
        entry_buffer_inr=Decimal("0.50"),
        independent_exit=True,
        entry_cutoff=time(15),
        square_off=time(15, 10),
    )
    live = replace(
        shadow,
        entry_buffer_inr=None,
        confirmed=True,
        exclusive_intraday=True,
        session_day=day,
        session_start=time(9, 15),
        session_end=time(15, 15),
    )
    return config.Settings(
        sources,
        shadow,
        live=live,
        trusted_senders=senders,
        provider_format_confirmed=True,
        native_live_account="900001",
        native_startup_live=True,
        normal_live_validation_day=day,
        native_provider_max_age=180,
        talos_broker_verified=True,
    )


class SyntheticBook:
    """One independent contract per replay. Prices and fills are mock inputs."""

    def __init__(self, signal: str, *, legacy_exit: bool = False):
        self.legacy_exit = legacy_exit
        self.orders: dict[str, dict[str, Any]] = {}
        self.trades: dict[str, list[dict[str, Any]]] = {}
        self.transcript: list[dict[str, Any]] = []
        self.signal = signal
        self.sell_attempts = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/v2/")
        method = request.method
        body = json.loads(request.content) if request.content else {}
        self.transcript.append({"method": method, "path": path, "body": body})
        result: Any
        if method == "GET":
            if path == "fundlimit":
                result = {"availabelBalance": 100000}
            elif path == "super/orders":
                result = []
            elif path == "orders":
                result = list(self.orders.values())
            elif path == "positions":
                result = []
                if self.orders:
                    first = self.orders["1"]
                    net = sum(
                        (1 if row["transactionType"] == "BUY" else -1)
                        * row["filledQty"]
                        for row in self.orders.values()
                    )
                    assert net >= 0
                    result = [{**first, "netQty": net}]
            elif path.startswith("orders/external/"):
                result = next(
                    row
                    for row in self.orders.values()
                    if row["correlationId"] == path.split("/")[-1]
                )
            elif path.startswith("orders/"):
                result = [self.orders[path.split("/")[-1]]]
            elif path.startswith("trades/"):
                result = self.trades.get(path.split("/")[-1], [])
            else:
                raise AssertionError(path)
            return httpx.Response(200, json=result)
        if method == "POST" and path == "orders":
            assert (
                body["validity"] == "DAY"
                or self.legacy_exit
                and body["validity"] == "IOC"
            ) and body["orderType"] in {
                "LIMIT",
                "STOP_LOSS",
            }
            oid = str(len(self.orders) + 1)
            row = {**body, "orderId": oid, "orderStatus": "PENDING", "filledQty": 0}
            self.orders[oid] = row
            fill = body["orderType"] == "LIMIT"
            if fill and body["transactionType"] == "SELL":
                self.sell_attempts += 1
                fill = self.signal != "7513" or (
                    not self.legacy_exit and self.sell_attempts >= 3
                )
                if not fill and body["validity"] == "IOC":
                    row["orderStatus"] = "CANCELLED"
            if fill:
                row.update(orderStatus="TRADED", filledQty=body["quantity"])
                self.trades[oid] = [
                    {
                        **row,
                        "exchangeTradeId": f"mock-{oid}",
                        "tradedQuantity": body["quantity"],
                        "tradedPrice": 55.10
                        if self.legacy_exit and body["transactionType"] == "BUY"
                        else body["price"],
                    }
                ]
        else:
            oid = path.split("/")[-1]
            row = self.orders[oid]
            if method == "PUT":
                assert row["orderType"] == "STOP_LOSS" and oid == body["orderId"]
                row.update(body)
            elif method == "DELETE":
                row["orderStatus"] = "CANCELLED"
            else:
                raise AssertionError(method)
        return httpx.Response(
            200, json={"orderId": oid, "orderStatus": row["orderStatus"]}
        )


async def replay_7513_exit_boundary(
    rows: list[sqlite3.Row],
    settings: config.Settings,
    instruments: Instruments,
    folder: Path,
    legacy: dict[str, tuple[ModuleType, ModuleType]],
) -> dict[str, Any]:
    """Reproduce the old IOC sequence using a book seeded from recorded order prices."""
    engine_module, broker_module = legacy["18d570d"]
    book = SyntheticBook("7513", legacy_exit=True)
    broker = broker_module.Dhan(
        settings.native_live_account, "mock-only", 1000, httpx.MockTransport(book)
    )
    native = SuperOrderAdapter(
        broker, approved_account=settings.native_live_account, intraday_only=True
    )
    ledger = Ledger(folder / "A-7513-exit-boundary.sqlite3")
    engine = engine_module.Engine(
        settings,
        ledger,
        instruments,
        Quotes(3, 32),
        broker,
        "fixture",
        native=native,
        normal_native=True,
    )
    engine.recover()
    engine.mode = Mode.LIVE
    engine.startup_live_pending = False
    engine.telegram_ready = engine.native_order_access = True
    engine.market_state(True)
    try:
        entry, closure = (message(row) for row in rows)
        event = provisional(entry.text)
        contract = instruments.resolve(
            event.expiry or date.fromisoformat(DAY),
            event.strike,
            event.option,
            date.fromisoformat(DAY),
        )
        assert contract is not None

        async def step(bid: Decimal, ask: Decimal) -> None:
            engine.observe_market_quote(
                contract.security_id, Quote(bid, ask, 650, 650, perf_counter_ns())
            )
            await engine.reconcile_once()
            await engine.dispatch_once()

        ReplayClock.current = entry.observed_at
        await step(Decimal("55.05"), Decimal("55.10"))
        assert engine.ingest(entry) == "entry prepared"
        for _ in range(4):
            await step(Decimal("55.05"), Decimal("55.10"))
        ReplayClock.current = closure.observed_at
        assert engine.ingest(closure) == "full exit requested"
        for sale_price in ("48.15", "49.30", "51.90"):
            bid = Decimal(sale_price)
            for _ in range(4):
                await step(bid, bid + contract.tick)
                if book.sell_attempts > ("48.15", "49.30", "51.90").index(sale_price):
                    break
            # Observe the terminal IOC before the blocked dispatch interval. The next
            # dispatcher pass lands after the retry is eligible, as in the incident.
            await engine.reconcile_once()
            ReplayClock.current += timedelta(seconds=12)
        for _ in range(5):
            await step(Decimal("51.90"), Decimal("51.95"))
        writes = [item for item in book.transcript if item["method"] != "GET"]
        posts = [item["body"] for item in writes if item["method"] == "POST"]
        assert [(item["orderType"], item["validity"]) for item in posts] == [
            ("LIMIT", "DAY"),
            ("STOP_LOSS", "DAY"),
            ("LIMIT", "IOC"),
            ("LIMIT", "IOC"),
            ("LIMIT", "IOC"),
            ("STOP_LOSS", "DAY"),
        ], writes
        assert [item["price"] for item in posts[2:5]] == [48.15, 49.30, 51.90]
        assert [row["filledQty"] for row in book.orders.values()][2:5] == [0, 0, 0]
        return {
            "evidence": "synthetic legacy failure reproduction at observed IOC prices",
            "writes": writes,
        }
    finally:
        ledger.db.close()
        await broker.http.aclose()


async def synthetic(
    signal: str,
    rows: list[sqlite3.Row],
    settings: config.Settings,
    instruments: Instruments,
    folder: Path,
    mock_rtt_ms: float = 0,
) -> dict[str, Any]:
    assert settings.live is not None
    settings = replace(
        settings,
        live=replace(settings.live, lots=1 if signal in {"0217", "5293"} else 2),
        dynamic_sizing_enabled=signal in {"2753", "3187", "6469"},
        one_lot_hold_t1=signal == "0217",
    )
    transport = SyntheticBook(signal)

    async def mock_request(request: httpx.Request) -> httpx.Response:
        if mock_rtt_ms:
            await asyncio.sleep(mock_rtt_ms / 1000)
        return transport(request)

    broker = Dhan(
        settings.native_live_account,
        "mock-only",
        1000,
        httpx.MockTransport(mock_request),
    )
    native = SuperOrderAdapter(
        broker, approved_account=settings.native_live_account, intraday_only=True
    )
    ledger = Ledger(folder / f"D-{signal}.sqlite3")
    engine = execution.Engine(
        settings,
        ledger,
        instruments,
        Quotes(3, 32),
        broker,
        "fixture",
        native=native,
        normal_native=True,
    )
    engine.recover()
    engine.mode = Mode.LIVE
    engine.startup_live_pending = False
    engine.telegram_ready = engine.native_order_access = True
    engine.market_state(True)
    try:
        entry, closure = (message(row) for row in rows)
        event = provisional(entry.text)
        assert (
            event.kind == Kind.ENTRY
            and event.option_targets
            and event.option_entry
            and event.option_stop
        )
        contract = instruments.resolve(
            event.expiry or date.fromisoformat(DAY),
            event.strike,
            event.option,
            date.fromisoformat(DAY),
        )
        assert contract is not None
        t1, t2 = event.option_targets
        # This book is deliberately synthetic, even when an input comes from provider levels.
        start = max(
            event.option_stop + contract.tick,
            min(event.option_entry, t1 - contract.tick),
        )

        timings: dict[str, dict[str, float | int]] = {}
        writes = 0

        def track_write(statement: str) -> None:
            nonlocal writes
            if statement.startswith(("UPDATE ", "INSERT ", "DELETE ")):
                writes += 1

        ledger.db.set_trace_callback(track_write)

        async def pump(
            repeats: int, bid: Decimal, step: float = 0, *, phase: str = ""
        ) -> None:
            began = perf_counter_ns()
            requests = len(transport.transcript)
            previous_writes = writes
            for _ in range(repeats):
                ReplayClock.current += timedelta(seconds=step)
                engine.observe_market_quote(
                    contract.security_id,
                    Quote(
                        bid, bid + contract.tick, 10000, 10000, perf_counter_ns(), bid
                    ),
                )
                await engine.reconcile_once()
            if phase:
                timings[phase] = {
                    "ms": (perf_counter_ns() - began) / 1e6,
                    "requests": len(transport.transcript) - requests,
                    "sqlite_writes": writes - previous_writes,
                }

        ReplayClock.current = entry.observed_at
        await pump(1, start)
        assert engine.ingest(entry) == "entry prepared"
        await pump(1, start, phase="entry")
        await pump(4, start, phase="protection")
        key = f"{entry.source}/{entry.message_id}"
        opened = ledger.trade(key)
        assert opened["remaining"] > 0
        if signal not in {"9312", "7513"}:
            # Coincident milestones exercise same-poll T1, BE/hold, T2 and subsequent ATR.
            await pump(9, t2, phase="t1_to_t2")
            if ledger.trade(key)["remaining"]:
                stamp = ReplayClock.current + timedelta(seconds=1)
                atr_event = replace(
                    closure,
                    message_id=closure.message_id + 100000,
                    revision="mock-atr",
                    sent_at=stamp,
                    observed_at=stamp + timedelta(seconds=10),
                    text=(
                        f"#{signal} TRADE UPDATE\nAction: ATR trailing stop tightened.\n"
                        f"Status: T2_REACHED\nActive Option SL: ₹ {t2 + contract.tick}"
                    ),
                )
                ReplayClock.current = atr_event.observed_at
                assert engine.ingest(atr_event) == "provider update recorded"
                await pump(4, t2 + 2 * contract.tick)
        ReplayClock.current = max(ReplayClock.current, closure.observed_at)
        if signal == "6469" and ledger.trade(key)["remaining"]:
            ReplayClock.current = datetime.combine(
                date.fromisoformat(DAY), time(15, 10), IST
            )
            engine.intraday_tick(ReplayClock.current)
        else:
            engine.ingest(closure)
        await pump(12, max(start, t1), 3.25, phase="urgent_exit")
        state = ledger.trade(key)
        assert state["state"] == "CLOSED" and not ledger.active()
        pnl = sum(
            (
                Decimal(fill["tradedQuantity"])
                * Decimal(str(fill["tradedPrice"]))
                * (1 if fill["transactionType"] == "SELL" else -1)
                for fills in transport.trades.values()
                for fill in fills
            ),
            Decimal(0),
        )
        return {
            "scenario": "D",
            "signal": signal,
            "synthetic_gross_pnl": str(pnl),
            "final_exposure": state["remaining"],
            "quantity": state["bought"],
            "highest_milestone": state["highest_milestone"],
            "t1_handled": state["t1_handled"],
            "closure": state["exit_trigger"],
            "transcript": transport.transcript,
            "timings": timings,
        }
    finally:
        ledger.db.close()
        await broker.http.aclose()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "source",
        type=Path,
        help="original ARES root; only reads configuration and evidence",
    )
    parser.add_argument(
        "output", type=Path, help="new directory for replay ledgers and JSON"
    )
    parser.add_argument("--mock-rtt-ms", type=float, default=0.0)
    args = parser.parse_args()
    root = args.source.resolve()
    output = args.output.resolve()
    if root == output or (root / "data") in output.parents:
        raise ValueError("Keep replay output outside the production data directory.")
    output.mkdir(parents=True, exist_ok=False)
    instruments = Instruments.load(root / "data/instruments.csv")
    with closing(connect_db(root / "data/ares-native.sqlite3", read_only=True)) as db:
        raw = captured_rows(db)
        settings = replay_config(raw)
        legacy = {}
        for revision in ("bc9e2f3", "18d570d", "e859908"):
            module = legacy_module("src/ares/execution.py", revision, root)
            adapter = legacy_module("src/ares/broker.py", revision, root)
            adapter.__dict__["BrokerError"] = BrokerError
            module.__dict__["datetime"] = ReplayClock
            legacy[revision] = module, adapter
        execution.__dict__["datetime"] = ReplayClock
        reports = [
            await replay(case, sig, raw[sig], db, settings, instruments, output, legacy)
            for case in ("A", "B", "C", "C-unpaused")
            for sig in SIGNALS
        ]
        incident_7513 = await replay_7513_exit_boundary(
            raw["7513"], settings, instruments, output, legacy
        )
        reports += [
            await synthetic(
                sig, raw[sig], settings, instruments, output, args.mock_rtt_ms
            )
            for sig in SIGNALS
        ]
        corrections = db.execute(
            "SELECT security FROM ownership WHERE signal='9312' AND day=?", (DAY,)
        ).fetchone()
        assert corrections is not None
        contract = instruments.by_id[corrections[0]]
        by_case = {
            case: [row for row in reports if row["scenario"] == case]
            for case in ("A", "B", "C", "C-unpaused", "D")
        }
        assert all(len(rows) == 8 for rows in by_case.values())
        assert (
            by_case["A"][0]["snapshot_failure"] == "Dhan order acknowledgement invalid"
        )
        assert by_case["A"][2]["recorded_outcome"]["zero_fill_exit_attempts"] == 3
        assert by_case["B"][0]["entry"] == 75.05
        assert all(
            row["admission"] == "new entries paused"
            for case in "ABC"
            for row in by_case[case][3:]
        )
        assert all(
            row["quantity"] == 130 and row["entry"] is None
            for row in by_case["C-unpaused"]
        )
    assert all(row["final_exposure"] == 0 for row in by_case["D"])
    print("Replayed eight captures in A, B, C (both pause policies), and synthetic D.")
    payload = {
        "synthetic_mock_rtt_ms": args.mock_rtt_ms,
        "historical_gross": str(
            sum(
                Decimal(row["gross_pnl"])
                for row in by_case["A"]
                if row["gross_pnl"] is not None
            )
        ),
        "historical_pause_windows": [
            [INCIDENT_PAUSE.isoformat(), RESUMED.isoformat()],
            [PAUSE.isoformat(), None],
        ],
        "corrected_counterfactual_gross": None,
        "uninterrupted_counterfactual_gross": None,
        "contract_9312": {
            "security_id": contract.security_id,
            "strike": str(contract.strike),
            "option": contract.option,
            "expiry": str(contract.expiry),
        },
        "limits": [
            "Historical order outcomes use verified broker records. The original failure is reproduced at its response boundary.",
            "Corrected cases reuse observed BUY evidence independently. New protection and exit outcomes need unavailable executable depth. They are not filled or counted.",
            "Uninterrupted cases replay all provider messages without the operator pause. Strategy prices are not executable quotes. No market fills are inferred.",
        ],
        "signals": [row for row in reports if row["scenario"] != "D"],
        "synthetic_execution": by_case["D"],
        "synthetic_incident_reproduction": {"7513": incident_7513},
    }
    (output / "report.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")


if __name__ == "__main__":
    asyncio.run(main())
