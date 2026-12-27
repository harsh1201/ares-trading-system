"""Run the local engine, a fixture replay, or a latency benchmark."""

import argparse
import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import tempfile
from contextlib import closing
from datetime import date, datetime
from decimal import InvalidOperation
from pathlib import Path
from time import perf_counter_ns

from ares.broker import BrokerError, Dhan
from ares.config import PRIVATE, ROOT, load_secrets, load_settings
from ares.execution import Engine
from ares.ingestion import client_for, run_telegram
from ares.instruments import Instruments
from ares.ledger import ACTIVE, Ledger, connect_db, utc
from ares.locks import exclusive, file_stamp
from ares.market_data import Quotes
from ares.market_recorder import MarketRecorder, capture
from ares.market_stream import market_stream
from ares.models import IST, Mode, elapsed_ms
from ares.native_preflight import preflight
from ares.replay import benchmark, demo_engine, replay_demo, seed_quote
from ares.runtime_log import configure, lifecycle, runtime_identity
from ares.session import ledger_state
from ares.super_orders import SuperOrderAdapter
from ares.trading_calendar import resolve_session

WINDOWS_EPOCH_TICKS = 621355968000000000


async def dispatcher(engine: Engine) -> None:
    loop = asyncio.get_running_loop()
    next_report = 0.0
    while True:
        await engine.wakeup.wait()
        engine.wakeup.clear()
        await engine.dispatch_once()
        if (now := loop.time()) >= next_report:
            engine.ledger.status("dispatcher_at", utc())
            next_report = now + 1


async def reconcile(engine: Engine) -> None:
    while True:
        engine.reconcile_wakeup.clear()
        started_at = utc() if engine.native else None
        started_ns = perf_counter_ns()
        completed = False
        lock_wait_ms = None
        try:
            lock_wait_ms = await engine.reconcile_once()
            completed = True
        finally:
            if started_at is not None:
                lifecycle(
                    "reconciliation_cycle",
                    reconciliation_started_at=started_at,
                    duration_ms=elapsed_ms(started_ns, perf_counter_ns()),
                    lock_wait_ms=lock_wait_ms,
                    completed=completed,
                    status=engine.ledger.setting("reconciliation")
                    if completed
                    else None,
                )
        try:
            interval = engine.settings.reconcile_interval
            if engine.talos and engine.ledger.one(
                """SELECT 1 FROM orders o JOIN trades t ON t.id=o.trade
                   WHERE t.parity=1 AND o.status IN ('OPEN','UNCERTAIN') AND (
                     o.trigger_price IS NULL OR o.status='UNCERTAIN'
                     OR o.pending_quantity IS NOT NULL OR o.cancel_sent>0
                     OR coalesce(o.broker_status,'') NOT IN ('OPEN','PENDING','PART_TRADED')
                   ) LIMIT 1"""
            ):
                interval = min(interval, 0.25)
            await asyncio.wait_for(engine.reconcile_wakeup.wait(), interval)
        except TimeoutError:
            pass


async def native_order_access(engine: Engine, broker: Dhan) -> None:
    while True:
        try:
            await broker.verify_order_access()
        except BrokerError as exc:
            engine.native_order_access = False
            engine.ledger.status("native_order_access", str(exc))
        else:
            engine.native_order_access = True
            engine.ledger.status(
                "native_order_access", "Dhan confirmed order access and source IP"
            )
        await asyncio.sleep(60 if engine.native_order_access else 10)


def scheduled_master_ready(day: date, loaded_stamp: tuple[int, int] | None) -> bool:
    if os.environ.get("ARES_SESSION_MANAGED") != "1":
        return True
    try:
        proof = json.loads((ROOT / "data/connected-master.json").read_text("utf-8"))
        stat = (ROOT / "data/instruments.csv").stat()
        stamp = f"{stat.st_size}/{stat.st_mtime_ns // 100 + WINDOWS_EPOCH_TICKS}"
        return (
            loaded_stamp == (stat.st_size, stat.st_mtime_ns)
            and proof["Date"] == day.isoformat()
            and proof["Stamp"] == stamp
        )
    except (OSError, ValueError, TypeError, KeyError):
        return False


async def verify_new_live_session(
    engine: Engine, master_stamp: tuple[int, int, int] | None = None
) -> None:
    """Authorize new entries only after the flat-session preflight."""
    policy = engine.settings.live
    assert policy is not None
    day = policy.session_day
    end = policy.session_end
    if day is None or end is None:
        return
    now = datetime.now(IST)
    while day == now.date() and now.time() < end:
        if not scheduled_master_ready(day, master_stamp[:2] if master_stamp else None):
            engine.ledger.status("session_preflight", "awaiting verified daily master")
        elif engine.native_order_access and engine.account_fresh():
            try:
                if not ledger_state(
                    ROOT / "data/ares-native.sqlite3", live_only=True
                ).flat:
                    engine.ledger.status(
                        "session_preflight", "awaiting flat owned scope"
                    )
                else:
                    blockers = await preflight(engine.settings, engine.instruments)
                    engine.ledger.status(
                        "session_preflight",
                        " / ".join(blockers) if blockers else "verified",
                    )
                    if not blockers:
                        engine.session_preflight_ready = True
                        return
            except (
                OSError,
                ValueError,
                BrokerError,
                InvalidOperation,
                sqlite3.Error,
            ) as exc:
                engine.ledger.status("session_preflight", type(exc).__name__)
        await asyncio.sleep(10)
        now = datetime.now(IST)


async def controls(engine: Engine, demo: bool, connected: bool = False) -> None:
    next_purge = 0.0
    next_market = 0.0
    market_version = -1
    last_blocker = None
    blocker_since = 0
    while True:
        db = engine.ledger
        engine.control()
        blocker = engine.live_entry_block()
        if (
            not blocker
            and engine.settings.native_unattended
            and not any(
                (quote := engine.quotes.get(key)) is not None and quote.ltp is not None
                for key in engine.quotes.values
            )
        ):
            blocker = "awaiting a fresh executable LIVE option book"
        if engine.native and blocker != last_blocker:
            observed_ns = perf_counter_ns()
            lifecycle(
                "live_readiness_transition",
                blocker=blocker,
                previous_blocker=last_blocker,
                previous_duration_ms=elapsed_ms(blocker_since, observed_ns)
                if blocker_since
                else None,
                mode=engine.mode,
                paused=engine.paused,
            )
            last_blocker, blocker_since = blocker, observed_ns
        with db.db:
            engine.ledger.write(
                "INSERT INTO status VALUES ('heartbeat',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (utc(),),
            )
            engine.ledger.write(
                "INSERT INTO status VALUES ('live_ready',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                ("blocked" if blocker else "yes",),
            )
            db.write(
                "INSERT INTO status VALUES ('lot_controls',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (
                    "disabled"
                    if engine.talos
                    and engine.mode == Mode.LIVE
                    and engine.settings.dynamic_sizing_enabled
                    else "enabled",
                ),
            )
            db.write(
                "INSERT INTO status VALUES ('live_blocker',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (blocker,),
            )
            if engine.settings.native_unattended:
                db.write(
                    "INSERT INTO status VALUES ('runtime_live_inputs_verified',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (
                        "yes"
                        if engine.session_preflight_ready
                        and not engine.native_session_input_block(engine.current_time())
                        else "no",
                    ),
                )
        if demo:
            seed_quote(engine)
            db.status("quotes", "fresh fixture depth")
        clock = asyncio.get_running_loop().time()
        if engine.settings.shadow.independent_exit and clock >= next_market:
            engine.intraday_tick(datetime.now(IST))
            if engine.market_connected:
                fresh = {
                    key: quote
                    for key in engine.quotes.values
                    if (quote := engine.quotes.get(key)) is not None
                }
                if engine.market_version != market_version:
                    db.replace_market_marks(fresh)
                    market_version = engine.market_version
                if fresh:
                    db.status(
                        "quotes",
                        f"{len(fresh)}/{len(engine.quotes.values)} fresh executable books",
                    )
                    db.status("quotes_observed_at", utc())
                    db.status("data_access", "Dhan NIFTY F&O WebSocket quotes verified")
                    db.status("recovery", "SHADOW local management ready")
                else:
                    state = (
                        "0/1 fresh executable books"
                        if engine.quotes.values
                        else "stream connected; waiting for a fresh quote"
                    )
                    db.status("quotes", state)
                    db.status("recovery", "SHADOW waiting for fresh market data")
            next_market = clock + 1
        if connected and (now := asyncio.get_running_loop().time()) >= next_purge:
            db.redact_expired()
            next_purge = now + 10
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
            if db.one("SELECT 1 FROM market_marks LIMIT 1"):
                db.replace_market_marks({})
            db.status("quotes", "waiting for a contract")
        else:
            try:
                quotes = await broker.quotes(keys, engine.settings.market_trade_age)
            except BrokerError as exc:
                db.replace_market_marks({})
                db.status("quotes", str(exc))
            else:
                for key in keys:
                    if key in quotes:
                        engine.quotes.put(key, quotes[key])
                    else:
                        engine.quotes.discard(key)
                fresh = {
                    key: quote
                    for key in keys
                    if (quote := engine.quotes.get(key)) is not None
                }
                db.replace_market_marks(fresh)
                db.status("quotes", f"{len(fresh)}/{len(keys)} fresh executable books")
                db.status("quotes_observed_at", utc())
                engine.wakeup.set()
        wait = engine.settings.quote_interval - (
            asyncio.get_running_loop().time() - started
        )
        await asyncio.sleep(max(0, wait))


async def connected_market_data(engine: Engine, broker: Dhan) -> None:
    db = engine.ledger
    today = datetime.now(IST).date()
    probe = next(
        (
            row.security_id
            for row in engine.instruments.by_id.values()
            if row.expiry >= today
        ),
        None,
    )
    while True:
        try:
            await broker.verify_profile()
        except BrokerError as exc:
            db.status("broker", f"read-only profile check failed: {exc}")
            db.status("data_access", "awaiting verified profile")
        else:
            db.status("broker", "authenticated (read-only profile)")
            if probe is None:
                db.status("data_access", "waiting for a verified instrument master")
            else:
                try:
                    book = await broker.quote_book([probe])
                    if not isinstance(book.get(probe), dict):
                        raise BrokerError(
                            "quote response did not contain the probe contract"
                        )
                except BrokerError as exc:
                    db.status("data_access", f"market data check failed: {exc}")
                else:
                    db.status("data_access", "Dhan NIFTY F&O quote endpoint verified")
                    await asyncio.sleep(engine.settings.quote_interval)
                    await refresh_quotes(engine, broker)
        await asyncio.sleep(60)


async def independent_market_data(engine: Engine, broker: Dhan) -> None:
    while True:
        try:
            await broker.verify_profile()
        except BrokerError as exc:
            engine.ledger.status("broker", f"read-only profile check failed: {exc}")
            engine.ledger.status("data_access", "awaiting verified profile")
            await asyncio.sleep(60)
        else:
            engine.ledger.status("broker", "authenticated (read-only profile)")
            await market_stream(engine, broker.client_id, broker.token)


async def run(
    demo: bool,
    connected: bool = False,
    native_live: bool = False,
    market_recorder: MarketRecorder | None = None,
) -> None:
    path = ROOT / (
        "data/demo.sqlite3"
        if demo
        else "data/ares-native.sqlite3"
        if native_live
        else "data/ares.sqlite3"
    )
    secrets = load_secrets(native=native_live)
    broker: Dhan | None = None
    native: SuperOrderAdapter | None = None
    capture_reason = ""
    master_status = ""
    master_stamp = None
    if demo:
        engine = demo_engine(path)
        engine.secret = secrets.control
    else:
        settings = load_settings(native=native_live)
        if native_live and not (
            connected
            and settings.normal_live_authorized
            and settings.live
            and settings.live.independent_exit
            and secrets.control
            and secrets.dhan_token
            and secrets.dhan_id == settings.native_live_account
        ):
            raise ValueError(
                "native LIVE requires authorization and its configured scoped Dhan account"
            )
        shadow_ledger = ROOT / "data/ares.sqlite3"
        if native_live and shadow_ledger.is_file():
            with closing(connect_db(shadow_ledger, read_only=True)) as shadow_db:
                prior = shadow_db.execute(
                    "SELECT value FROM status WHERE key='dhan_account'"
                ).fetchone()
            if (
                prior
                and prior["value"]
                == hashlib.sha256(secrets.dhan_id.encode()).hexdigest()
            ):
                raise ValueError(
                    "the existing shared-account ledger cannot be promoted to native LIVE"
                )
        master = ROOT / "data/instruments.csv"
        if not master.is_file() and not connected:
            raise ValueError("data/instruments.csv is missing; see the README")
        try:
            master_stamp = file_stamp(master)
            instruments = Instruments.load(
                master,
                default_nifty_lot_size=settings.default_nifty_lot_size
                if native_live
                else None,
            )
            master_status = f"{len(instruments.by_id):,} NIFTY options indexed"
        except (OSError, ValueError, InvalidOperation) as exc:
            if not connected:
                raise
            instruments = Instruments([])
            master_status = f"unavailable ({type(exc).__name__})"
        if native_live:
            now = datetime.now(IST)
            settings = resolve_session(settings, instruments, now.date(), now=now)
        if native_live:
            broker = Dhan(
                secrets.dhan_id,
                secrets.dhan_token,
                settings.order_rps,
                account_read_rps=4,
                native_pacing=native_live,
            )
            try:
                await broker.verify_profile()
            except BrokerError:
                await broker.http.aclose()
                raise ValueError("native Dhan profile could not be verified") from None
        ledger = Ledger(path, retain_revisions=native_live)
        changed_shadow_account = False
        if secrets.dhan_id and secrets.dhan_token:
            account = hashlib.sha256(secrets.dhan_id.encode()).hexdigest()
            if not connected:
                existing = ledger.setting("dhan_account")
                if existing and existing != account:
                    raise ValueError("configured Dhan account differs from this ledger")
                ledger.status("dhan_account", account)
            if connected and settings.shadow.independent_exit:
                recorded = ledger.setting("dhan_account")
                changed_shadow_account = bool(recorded and recorded != account)
                if not changed_shadow_account:
                    ledger.status("dhan_account", account)
            if broker is None and not changed_shadow_account:
                broker = Dhan(
                    secrets.dhan_id,
                    secrets.dhan_token,
                    settings.order_rps,
                    read_only=not native_live,
                )
        if native_live:
            if broker is None or changed_shadow_account:
                if broker:
                    await broker.http.aclose()
                ledger.db.close()
                raise ValueError(
                    "native LIVE ledger account does not match the verified account"
                )
            assert settings.live is not None
            native = SuperOrderAdapter(
                broker,
                approved_account=settings.native_live_account,
                intraday_only=settings.live.exclusive_intraday,
            )
        if connected:
            policy = settings.live if native_live and settings.live else settings.shadow
            profile = "LIVE" if native_live else "SHADOW"
            expiry = policy.expiry
            reasons = []
            if expiry is None:
                reasons.append(f"explicit {profile} expiry pending")
            elif expiry < datetime.now(IST).date() or not any(
                row.expiry == expiry for row in instruments.by_id.values()
            ):
                reasons.append(f"{profile} expiry unavailable in the current master")
            if not settings.provider_format_confirmed:
                reasons.append("genuine provider format unconfirmed")
            if changed_shadow_account:
                reasons.append("configured market data account differs from the ledger")
            elif not broker:
                reasons.append("Dhan market data credentials missing")
            capture_reason = "; ".join(reasons)
        engine = Engine(
            settings,
            ledger,
            instruments,
            Quotes(settings.quote_age, settings.quote_batch),
            broker if native else None,
            secrets.control,
            capture_only=bool(capture_reason),
            lock_shadow_expiry=connected,
            native=native,
            normal_native=native_live,
            master_path=master if native_live else None,
            master_stamp=master_stamp,
            market_recorder=market_recorder,
        )
    db = engine.ledger
    try:
        engine.recover()
        if connected:
            for label, value in runtime_identity().items():
                db.status(f"runtime_{label}", str(value))
            day = datetime.now(IST).date().isoformat()
            db.status("runtime_session", day)
            if engine.settings.native_unattended:
                live_policy = engine.settings.live
                expiry = live_policy.expiry if live_policy else None
                sizes = {
                    contract.lot
                    for contract in engine.instruments.by_id.values()
                    if expiry is not None and contract.expiry == expiry
                }
                db.status("runtime_live_inputs_verified", "no")
                db.status("runtime_live_expiry", expiry.isoformat() if expiry else "")
                db.status(
                    "runtime_live_lot_size",
                    str(next(iter(sizes))) if len(sizes) == 1 else "",
                )
                db.status("session_preflight", "pending")
            lifecycle(
                "runtime_started",
                session=day,
                profile="native" if native else "shadow",
                unresolved=len(db.active()),
            )
        db.status("runtime", "fixture replay" if demo else "running")
        db.status("native_live_enabled", "yes" if native else "no")
        db.replace_market_marks({})
        db.status("quotes_observed_at", "")
        db.status("instrument_master", master_status or "fixture")
        db.status(
            "shadow_plan",
            f"capture only: {capture_reason}"
            if capture_reason
            else "execution configured",
        )
        db.status(
            "shadow_provider_policy",
            f"Provisional SHADOW research: {engine.settings.shadow_provider_max_age}s provider discrepancy; "
            f"{engine.settings.max_age:g}s Telegram freshness"
            if engine.settings.shadow_provider_max_age is not None
            else "Strict provider and Telegram freshness",
        )
        if connected and not native:
            db.status(
                "reconciliation",
                "LIVE disabled in connected SHADOW; shared-account ownership unverified",
            )
            db.status(
                "data_access",
                "awaiting credentials" if not broker else "awaiting read-only probe",
            )
        db.status("telegram", "fixture replay" if demo else "starting")
        db.status("broker", "awaiting read" if broker else "not configured")
        db.status(
            "quotes", "starting" if broker or demo else "no market data credentials"
        )
        db.status(
            "order_stream",
            "disabled in read-only SHADOW"
            if (connected or engine.settings.shadow.independent_exit) and not native
            else "starting"
            if broker
            else "not configured",
        )
        if demo:
            await replay_demo(engine)

        async with asyncio.TaskGroup() as group:
            group.create_task(dispatcher(engine))
            group.create_task(controls(engine, demo, connected))
            if not demo:
                group.create_task(run_telegram(engine, secrets, connected=connected))
            if broker and engine.settings.shadow.independent_exit:
                group.create_task(independent_market_data(engine, broker))
            elif broker and connected:
                group.create_task(connected_market_data(engine, broker))
            elif broker:
                group.create_task(refresh_quotes(engine, broker))
            if broker and engine.broker:
                group.create_task(reconcile(engine))
                if native:
                    group.create_task(native_order_access(engine, broker))
                    if engine.settings.native_unattended:
                        group.create_task(verify_new_live_session(engine, master_stamp))
                group.create_task(
                    broker.order_updates(
                        engine.observe_order_alert,
                        engine.observe_order_stream_status,
                    )
                )
    except Exception as exc:
        if connected:
            lifecycle("runtime_failed", logging.ERROR, error=type(exc).__name__)
            raise RuntimeError(
                f"ARES runtime interrupted ({type(exc).__name__})"
            ) from None
        raise
    finally:
        db.status("runtime", "stopped")
        if connected:
            lifecycle("runtime_stopped")
        if broker:
            await broker.http.aclose()
        db.db.close()


async def connected_runtime(native_live: bool = False) -> None:
    paths: tuple[Path, ...] = (
        ROOT / ".env",
        PRIVATE / ".env",
        ROOT / "config/local.toml",
        ROOT / "data/instruments.csv",
        ROOT / "data/channel.json",
    )
    if native_live:
        paths += (PRIVATE / ".env.native", PRIVATE / "native.toml")

    def fingerprint() -> tuple[tuple[int, int, int] | None, ...]:
        return tuple(file_stamp(path) for path in paths)

    recorder = None
    if native_live:
        try:
            recorder = MarketRecorder(PRIVATE / "market-capture")
        except (OSError, RuntimeError):
            pass
    try:
        while True:
            initial = fingerprint()
            current = asyncio.create_task(
                run(
                    False,
                    connected=True,
                    native_live=native_live,
                    market_recorder=recorder,
                )
            )
            try:
                while fingerprint() == initial:
                    done, _ = await asyncio.wait((current,), timeout=2)
                    if done:
                        await current
                        return
            finally:
                if not current.done():
                    current.cancel()
                    await asyncio.gather(current, return_exceptions=True)
    finally:
        if recorder is not None:
            capture(recorder.stop, recorder)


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
        "action",
        choices=[
            "run",
            "connected-shadow",
            "connected-native",
            "demo",
            "benchmark",
            "telegram-login",
        ],
    )
    parser.add_argument("--samples", type=int, default=200)
    args = parser.parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    if args.action in {"connected-shadow", "connected-native"}:
        configure()
        runtime_identity()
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
                elif args.action in {"connected-shadow", "connected-native"}:
                    asyncio.run(
                        connected_runtime(native_live=args.action == "connected-native")
                    )
                else:
                    asyncio.run(run(args.action == "demo"))
    except KeyboardInterrupt:
        print("ARES stopped")
    except (RuntimeError, ValueError) as exc:
        parser.exit(1, f"ARES: {exc}\n")


if __name__ == "__main__":
    main()
