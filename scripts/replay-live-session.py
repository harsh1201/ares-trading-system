"""Replay the 15 December capture at observed order boundaries, without network access."""

import argparse
import asyncio
import json
import sqlite3
import subprocess
from contextlib import closing
from dataclasses import replace
from datetime import datetime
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
from ares.models import Message, Mode, Side, Ticket
from ares.super_orders import SuperOrderAdapter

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
    if scenario == "A":
        module, adapter = legacy["bc9e2f3" if signal == "9312" else "18d570d"]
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
            engine.paused = scenario != "C" and (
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
            if scenario == "C":
                result["gate"] = engine.gate(item)[1]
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
                engine.apply_snapshot(ledger.active()[0], snap)
                owned = ledger.trade(item["trade"])
                result["entry"] = owned["avg_buy"]
                result["t1"] = owned["t1_quantity"]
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
    args = parser.parse_args()
    root = args.source.resolve()
    output = args.output.resolve()
    if root == output or (root / "data") in output.parents:
        raise ValueError("Keep replay output outside the production data directory.")
    output.mkdir(parents=True, exist_ok=False)
    config.ROOT, config.PRIVATE = root, root / "data/private"
    settings = config.load_settings(native=True)
    assert (
        settings.live
        and settings.live.session_day
        and settings.live.session_day.isoformat() == DAY
    )
    settings = replace(settings, live=replace(settings.live, lots=2))
    instruments = Instruments.load(root / "data/instruments.csv")
    with closing(connect_db(root / "data/ares-native.sqlite3", read_only=True)) as db:
        raw = captured_rows(db)
        legacy = {}
        for revision in ("bc9e2f3", "18d570d"):
            module = legacy_module("src/ares/execution.py", revision, root)
            adapter = legacy_module("src/ares/broker.py", revision, root)
            adapter.__dict__["BrokerError"] = BrokerError
            module.__dict__["datetime"] = ReplayClock
            legacy[revision] = module, adapter
        execution.__dict__["datetime"] = ReplayClock
        reports = [
            await replay(case, sig, raw[sig], db, settings, instruments, output, legacy)
            for case in "ABC"
            for sig in SIGNALS
        ]
        corrections = db.execute(
            "SELECT security FROM ownership WHERE signal='9312' AND day=?", (DAY,)
        ).fetchone()
        assert corrections is not None
        contract = instruments.by_id[corrections[0]]
        by_case = {
            case: [row for row in reports if row["scenario"] == case] for case in "ABC"
        }
        assert all(len(rows) == 8 for rows in by_case.values())
        assert (
            by_case["A"][0]["snapshot_failure"] == "Dhan order acknowledgement invalid"
        )
        assert by_case["A"][2]["recorded_outcome"]["zero_fill_exit_attempts"] == 3
        assert by_case["B"][0]["entry"] == 75.05
        assert all(
            row["admission"] == "new entries paused"
            for case in "AB"
            for row in by_case[case][3:]
        )
        assert all(
            row["quantity"] == 130 and row["entry"] is None for row in by_case["C"]
        )
    print("Replayed eight captures in each scenario with no external transport.")
    payload = {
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
        "signals": reports,
    }
    (output / "report.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")


if __name__ == "__main__":
    asyncio.run(main())
