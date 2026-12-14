"""Read-only Dhan v2 Full market feed for SHADOW option books."""

import asyncio
import json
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
from ares.models import Quote

HEADER = Struct("<BHBI")
TRADE_TIME = Struct("<I")
DEPTH = Struct("<IIHHff")
FULL_SIZE = 162
FULL_DEPTH_OFFSET = 62
BATCH = 100


class MarketSocket(Protocol):
    async def send(self, message: str) -> None: ...
    async def recv(self) -> str | bytes: ...


def full_book(
    packet: bytes, market_trade_age: float, now: datetime
) -> tuple[str, Quote] | None:
    """Accept only a fresh NSE F&O Full packet with observable bid and ask."""
    if len(packet) < HEADER.size:
        return None
    code, _, segment, security = HEADER.unpack_from(packet)
    if code == 50:
        raise ConnectionError("Dhan closed the market feed")
    if code != 8 or segment != 2 or len(packet) != FULL_SIZE:
        return None
    traded_at = TRADE_TIME.unpack_from(packet, 14)[0]
    if not -1 <= now.timestamp() - traded_at <= market_trade_age:
        return None
    bid_qty, ask_qty, _, _, bid, ask = DEPTH.unpack_from(packet, FULL_DEPTH_OFFSET)
    # Use the Dhan SDK's two-decimal NIFTY bid/ask decoding convention.
    return str(security), Quote(
        Decimal(f"{bid:.2f}"),
        Decimal(f"{ask:.2f}"),
        bid_qty,
        ask_qty,
        perf_counter_ns(),
    )


async def subscription(socket: MarketSocket, code: int, keys: set[str]) -> None:
    identifiers = sorted(keys)
    for index in range(0, len(identifiers), BATCH):
        chunk = identifiers[index : index + BATCH]
        await socket.send(
            json.dumps(
                {
                    "RequestCode": code,
                    "InstrumentCount": len(chunk),
                    "InstrumentList": [
                        {"ExchangeSegment": "NSE_FNO", "SecurityId": key}
                        for key in chunk
                    ],
                }
            )
        )


async def stream_session(socket: MarketSocket, engine: Engine) -> None:
    subscribed: set[str] = set()
    expiry = engine.settings.shadow.expiry
    warm = {
        contract.security_id
        for contract in engine.instruments.by_id.values()
        if contract.expiry == expiry and contract.strike in engine.settings.warm_strikes
    }

    async def update_subscriptions() -> None:
        while True:
            await engine.subscriptions_changed.wait()
            engine.subscriptions_changed.clear()
            active = {
                row["security"]
                for row in engine.ledger.all(
                    f"SELECT DISTINCT security FROM trades WHERE (mode='SHADOW' OR ?) AND state IN {ACTIVE}",
                    (engine.native is not None,),
                )
            }
            room = max(0, engine.settings.quote_batch - len(active))
            wanted = active | set(sorted(warm - active)[:room])
            removed = subscribed - wanted
            subscribed.difference_update(removed)
            for key in removed:
                engine.quotes.discard(key)
            if removed:
                engine.market_version += 1
            await subscription(socket, 22, removed)
            added = wanted - subscribed
            subscribed.update(added)
            await subscription(socket, 21, added)

    async def read_quotes() -> None:
        while True:
            packet = await socket.recv()
            if isinstance(packet, bytes):
                decoded = full_book(
                    packet, engine.settings.market_trade_age, datetime.now(UTC)
                )
                if decoded and decoded[0] in subscribed:
                    engine.observe_market_quote(*decoded)

    engine.market_state(True)
    engine.subscriptions_changed.set()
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
        finally:
            engine.market_state(False)
        await asyncio.sleep(3)
