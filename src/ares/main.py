"""Run the local engine, a fixture replay, or a latency benchmark."""

import argparse
import asyncio
import hashlib
import json
import logging
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from ares.broker import BrokerError, Dhan
from ares.config import ROOT, load_secrets, load_settings
from ares.execution import Engine
from ares.ingestion import client_for, run_telegram
from ares.instruments import Instruments
from ares.ledger import ACTIVE, Ledger, utc
from ares.market_data import Quotes
from ares.replay import benchmark, demo_engine, replay_demo, seed_quote


@contextmanager
def exclusive(path: Path) -> Iterator[None]:
    """Use an OS lock that releases when the engine process exits."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as stream:
        if sys.platform == "win32":
            import msvcrt

            stream.seek(0)
            try:
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                raise RuntimeError(
                    "another ARES process holds this workspace lock"
                ) from None
        else:
            import fcntl

            try:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise RuntimeError(
                    "another ARES process holds this workspace lock"
                ) from None
        yield


async def dispatcher(engine: Engine) -> None:
    while True:
        await engine.wakeup.wait()
        engine.wakeup.clear()
        await engine.dispatch_once()


async def reconcile(engine: Engine) -> None:
    while True:
        engine.reconcile_wakeup.clear()
        await engine.reconcile_once()
        try:
            await asyncio.wait_for(
                engine.reconcile_wakeup.wait(), engine.settings.reconcile_interval
            )
        except TimeoutError:
            pass


async def controls(engine: Engine, demo: bool) -> None:
    while True:
        db = engine.ledger
        engine.control()
        with db.db:
            engine.ledger.write(
                "INSERT INTO status VALUES ('heartbeat',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (utc(),),
            )
            engine.ledger.write(
                "INSERT INTO status VALUES ('live_ready',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                ("yes" if engine.live_ready() else "blocked",),
            )
        if demo:
            seed_quote(engine)
            db.status("quotes", "fresh fixture depth")
        await asyncio.sleep(engine.settings.control_interval)


async def refresh_quotes(engine: Engine, broker: Dhan) -> None:
    db = engine.ledger
    warm = [
        contract.security_id
        for contract in engine.instruments.by_id.values()
        if contract.strike in engine.settings.warm_strikes
        and any(
            policy and policy.expiry == contract.expiry
            for policy in (engine.settings.shadow, engine.settings.live)
        )
    ]
    if len(set(warm)) + engine.settings.max_active > engine.settings.quote_batch:
        raise ValueError("warm contracts plus active capacity exceed quote_batch")
    while True:
        started = asyncio.get_running_loop().time()
        active = db.all(f"SELECT DISTINCT security FROM trades WHERE state IN {ACTIVE}")
        keys = list(dict.fromkeys([row["security"] for row in active] + warm))
        if not keys:
            db.status("quotes", "waiting for a contract")
        else:
            try:
                quotes = await broker.quotes(keys, engine.settings.market_trade_age)
            except BrokerError as exc:
                db.status("quotes", str(exc))
            else:
                for key in keys:
                    if key in quotes:
                        engine.quotes.put(key, quotes[key])
                    else:
                        engine.quotes.discard(key)
                count = sum(engine.quotes.get(key) is not None for key in keys)
                db.status("quotes", f"{count}/{len(keys)} fresh executable books")
                engine.wakeup.set()
        wait = engine.settings.quote_interval - (
            asyncio.get_running_loop().time() - started
        )
        await asyncio.sleep(max(0, wait))


async def run(demo: bool) -> None:
    path = ROOT / ("data/demo.sqlite3" if demo else "data/ares.sqlite3")
    secrets = load_secrets()
    broker: Dhan | None = None
    if demo:
        engine = demo_engine(path)
        engine.secret = secrets.control
    else:
        settings = load_settings()
        master = ROOT / "data/instruments.csv"
        if not master.is_file():
            raise ValueError("data/instruments.csv is missing; see the README")
        instruments = Instruments.load(master)
        ledger = Ledger(path)
        if secrets.dhan_id and secrets.dhan_token:
            account = hashlib.sha256(secrets.dhan_id.encode()).hexdigest()
            existing = ledger.setting("dhan_account")
            if existing and existing != account:
                raise ValueError("configured Dhan account differs from this ledger")
            ledger.status("dhan_account", account)
            broker = Dhan(secrets.dhan_id, secrets.dhan_token, settings.order_rps)
        engine = Engine(
            settings,
            ledger,
            instruments,
            Quotes(settings.quote_age, settings.quote_batch),
            broker,
            secrets.control,
        )
    db = engine.ledger
    try:
        engine.recover()
        db.status("runtime", "fixture replay" if demo else "running")
        db.status("telegram", "fixture replay" if demo else "starting")
        db.status("broker", "awaiting read" if broker else "not configured")
        db.status(
            "quotes", "starting" if broker or demo else "no market data credentials"
        )
        db.status("order_stream", "starting" if broker else "not configured")
        if demo:
            await replay_demo(engine)
        async with asyncio.TaskGroup() as group:
            group.create_task(dispatcher(engine))
            group.create_task(controls(engine, demo))
            if not demo:
                group.create_task(run_telegram(engine, secrets))
            if broker:
                group.create_task(reconcile(engine))
                group.create_task(refresh_quotes(engine, broker))
                group.create_task(
                    broker.order_updates(
                        engine.reconcile_wakeup.set,
                        lambda text: db.status("order_stream", text),
                    )
                )
    finally:
        db.status("runtime", "stopped")
        if broker:
            await broker.http.aclose()
        db.db.close()


async def login() -> None:
    client = client_for(load_secrets())
    try:
        await client.start()
        async for dialog in client.iter_dialogs():
            print(f"{dialog.id}  {dialog.name}")
    finally:
        await client.disconnect()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=["run", "demo", "benchmark", "telegram-login"]
    )
    parser.add_argument("--samples", type=int, default=200)
    args = parser.parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    try:
        if args.action == "benchmark":
            if args.samples < 1:
                parser.error("--samples must be positive")
            directory = ROOT / "data"
            directory.mkdir(exist_ok=True)
            with tempfile.TemporaryDirectory(dir=directory) as temporary:
                result = asyncio.run(
                    benchmark(Path(temporary) / "benchmark.sqlite3", args.samples)
                )
            print(json.dumps(result, indent=2))
        else:
            lock = "demo.lock" if args.action == "demo" else "engine.lock"
            with exclusive(ROOT / "data" / lock):
                if args.action == "telegram-login":
                    asyncio.run(login())
                else:
                    asyncio.run(run(args.action == "demo"))
    except KeyboardInterrupt:
        print("ARES stopped")
    except (RuntimeError, ValueError) as exc:
        parser.exit(1, f"ARES: {exc}\n")


if __name__ == "__main__":
    main()
