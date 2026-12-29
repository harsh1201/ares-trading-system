"""Read-only Dhan v2 Full market feed for SHADOW option books."""

import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from struct import Struct
from time import perf_counter_ns
from typing import Protocol
from urllib.parse import urlencode

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from ares.execution import Engine
from ares.ledger import ACTIVE
from ares.market_recorder import capture
from ares.models import DHAN_FUTURE_SKEW_SECONDS, Quote, elapsed_ms
from ares.runtime_log import lifecycle

HEADER = Struct("<BHBI")
TRADE_TIME = Struct("<I")
LAST_PRICE = Struct("<f")
DEPTH = Struct("<IIHHff")
FULL_SIZE = 162
FULL_DEPTH_OFFSET = 62
BATCH = 100
NIFTY_INDEX = 13
TICKER = Struct("<BHBIfI")
WARM_BOOK_LIMIT = 12


class MarketSocket(Protocol):
    async def send(self, message: str) -> None: ...
    async def recv(self) -> str | bytes: ...


def full_book(
    packet: bytes, market_trade_age: float, now: datetime, *, expected_segment: int = 2
) -> tuple[str, Quote] | None:
    """Accept only a fresh NSE F&O Full packet with observable bid and ask."""
    if len(packet) < HEADER.size:
        return None
    code, _, segment, security = HEADER.unpack_from(packet)
    if code == 50:
        raise ConnectionError("Dhan closed the market feed")
    if code != 8 or segment != expected_segment or len(packet) != FULL_SIZE:
        return None
    traded_at = TRADE_TIME.unpack_from(packet, 14)[0]
    if not -DHAN_FUTURE_SKEW_SECONDS <= now.timestamp() - traded_at <= market_trade_age:
        return None
    bid_qty, ask_qty, _, _, bid, ask = DEPTH.unpack_from(packet, FULL_DEPTH_OFFSET)
    # Use the Dhan SDK's two-decimal NIFTY bid/ask decoding convention.
    ltp = Decimal(f"{LAST_PRICE.unpack_from(packet, HEADER.size)[0]:.2f}")
    return str(security), Quote(
        Decimal(f"{bid:.2f}"),
        Decimal(f"{ask:.2f}"),
        bid_qty,
        ask_qty,
        perf_counter_ns(),
        ltp if ltp.is_finite() and ltp > 0 else None,
    )


async def subscription(
    socket: MarketSocket,
    code: int,
    keys: set[str],
    before_send: Callable[[list[str]], None] | None = None,
    *,
    segment: str = "NSE_FNO",
) -> None:
    identifiers = sorted(keys)
    for index in range(0, len(identifiers), BATCH):
        chunk = identifiers[index : index + BATCH]
        message = json.dumps(
            {
                "RequestCode": code,
                "InstrumentCount": len(chunk),
                "InstrumentList": [
                    {"ExchangeSegment": segment, "SecurityId": key} for key in chunk
                ],
            }
        )
        if before_send:
            before_send(chunk)
        await socket.send(message)


async def stream_session(socket: MarketSocket, engine: Engine) -> None:
    subscribed: set[str] = set()
    research_books: set[tuple[str, str]] = set()
    quote_pending: dict[str, int] = {}
    recorder = engine.market_recorder

    def observe_subscription(chunk: list[str]) -> None:
        started = perf_counter_ns()
        quote_pending.update(dict.fromkeys(chunk, started))
        lifecycle("market_subscription_started", securities=chunk, observed_ns=started)

    settings = engine.settings
    policy = (
        settings.live if engine.normal_native and settings.live else settings.shadow
    )
    expiry = policy.expiry
    dynamic = settings.native_unattended and expiry is not None
    contracts = [
        contract
        for contract in engine.instruments.by_id.values()
        if expiry is not None and contract.expiry == expiry
    ]
    warm = (
        set()
        if dynamic
        else {
            contract.security_id
            for contract in contracts
            if contract.strike in settings.warm_strikes
        }
    )
    if dynamic:
        await subscription(socket, 15, {str(NIFTY_INDEX)}, segment="IDX_I")

    async def update_subscriptions() -> None:
        while True:
            await engine.subscriptions_changed.wait()
            engine.subscriptions_changed.clear()
            ownership = (
                ", CASE WHEN mode='LIVE' THEN id END AS live_trade" if recorder else ""
            )
            rows = engine.ledger.all(
                f"SELECT DISTINCT security{ownership} FROM trades WHERE (mode='SHADOW' OR ?) AND state IN {ACTIVE}",
                (engine.native is not None,),
            )
            active = {row["security"] for row in rows}
            if recorder is not None:
                capture(lambda: recorder.sync(rows), recorder)
            room = max(0, engine.settings.quote_batch - len(active))
            wanted = active | set(sorted(warm - active)[:room])
            # Reserve active and warm production coverage first. Count contracts
            # by exchange, including when NSE and BSE use the same numeric ID.
            primary = {("NSE_FNO", key) for key in wanted}
            spare = max(0, settings.quote_batch - len(primary))
            extras = set(sorted(engine.research.wanted - primary)[:spare])
            existing = research_books | {("NSE_FNO", key) for key in subscribed}
            removed = existing - primary - extras
            stale = subscribed - wanted
            for key in stale:
                engine.quotes.discard(key)
                quote_pending.pop(key, None)
            if stale:
                engine.market_version += 1
            # Release across BOTH segments before any add. A failed unsubscribe
            # leaves capacity uncertain and must follow normal socket recovery.
            for segment in ("BSE_FNO", "NSE_FNO"):
                await subscription(
                    socket,
                    22,
                    {sid for seg, sid in removed if seg == segment},
                    segment=segment,
                )
            subscribed.clear()
            subscribed.update(wanted)
            research_books.clear()
            research_books.update(extras & existing)
            await subscription(
                socket,
                21,
                {sid for _, sid in primary - existing},
                observe_subscription if engine.native else None,
            )
            for segment in ("NSE_FNO", "BSE_FNO"):
                if engine.subscriptions_changed.is_set():
                    break
                additions = {key for key in extras - existing if key[0] == segment}
                if additions:
                    await subscription(
                        socket, 21, {sid for _, sid in additions}, segment=segment
                    )
                    research_books.update(additions)

    async def read_quotes() -> None:
        nonlocal warm
        while True:
            packet = await socket.recv()
            if isinstance(packet, bytes):
                if dynamic and len(packet) == TICKER.size and packet[0] == 2:
                    _, _, segment, security_id, ltp, stamp = TICKER.unpack(packet)
                    received = datetime.now(UTC)
                    received_ns = perf_counter_ns() if recorder is not None else 0
                    age = received.timestamp() - stamp
                    spot = Decimal(str(ltp))
                    if (
                        segment == 0
                        and security_id == NIFTY_INDEX
                        and -DHAN_FUTURE_SKEW_SECONDS
                        <= age
                        <= settings.market_trade_age
                        and spot.is_finite()
                        and spot > 0
                    ):
                        nearby = sorted(
                            contracts,
                            key=lambda c: (abs(c.strike - spot), c.strike, c.option),
                        )
                        wanted = {
                            c.security_id
                            for c in nearby[
                                : min(settings.quote_batch, WARM_BOOK_LIMIT)
                            ]
                        }
                        if wanted != warm:
                            warm = wanted
                            engine.subscriptions_changed.set()
                        if recorder is not None:
                            capture(
                                lambda: recorder.ticker(
                                    str(NIFTY_INDEX), received, spot, stamp, received_ns
                                ),
                                recorder,
                            )
                    continue
                received = datetime.now(UTC)
                decoded = full_book(packet, engine.settings.market_trade_age, received)
                if decoded and decoded[0] in subscribed:
                    security, quote = decoded
                    engine.observe_market_quote(security, quote)
                    if (
                        security in quote_pending
                        and engine.quotes.get(security) is quote
                    ):
                        started = quote_pending.pop(security)
                        lifecycle(
                            "market_first_executable_quote",
                            security=security,
                            observed_ns=quote.received_ns,
                            subscription_to_quote_ms=elapsed_ms(
                                started, quote.received_ns
                            ),
                        )
                    if recorder is not None and security in recorder.owned:
                        usable = engine.quotes.values.get(security) is quote
                        capture(
                            lambda: recorder.quote(security, received, quote, usable),
                            recorder,
                        )
                if engine.research.wanted:
                    research = decoded or full_book(
                        packet,
                        engine.settings.market_trade_age,
                        received,
                        expected_segment=8,
                    )
                    seg = "NSE_FNO" if decoded else "BSE_FNO"
                    if (
                        research
                        and (seg, research[0]) in engine.research.wanted
                        and (
                            (seg, research[0]) in research_books
                            or (decoded and decoded[0] in subscribed)
                        )
                    ):
                        try:
                            engine.research.tick(
                                seg,
                                *research,
                                received,
                                engine.paused or engine.capture_only,
                                TRADE_TIME.unpack_from(packet, 14)[0],
                            )
                            if (seg, research[0]) not in engine.research.wanted:
                                engine.subscriptions_changed.set()
                        except Exception as exc:
                            lifecycle("research_quote_error", error=type(exc).__name__)

    engine.research.minutes.clear()
    engine.research.pending_closes.clear()
    engine.market_state(True)
    engine.subscriptions_changed.set()
    if recorder is not None:
        capture(
            lambda: recorder.connected(
                str(NIFTY_INDEX) if dynamic else None, settings.quote_age
            ),
            recorder,
        )
    tasks = (
        asyncio.create_task(update_subscriptions()),
        asyncio.create_task(read_quotes()),
    )
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if recorder is not None:
            capture(recorder.disconnected, recorder)


async def market_stream(engine: Engine, client_id: str, token: str) -> None:
    query = urlencode(
        {"version": 2, "token": token, "clientId": client_id, "authType": 2}
    )
    while True:
        try:
            async with connect(
                f"wss://api-feed.dhan.co?{query}", proxy=None, max_queue=16
            ) as socket:
                await stream_session(socket, engine)
        except (OSError, WebSocketException, TimeoutError):
            # WebSocket exception strings can contain the credential-bearing URI.
            engine.ledger.status("data_access", "Dhan WebSocket disconnected; retrying")
            if engine.market_recorder is not None:
                capture(engine.market_recorder.disconnected, engine.market_recorder)
        finally:
            engine.market_state(False)
        await asyncio.sleep(3)
