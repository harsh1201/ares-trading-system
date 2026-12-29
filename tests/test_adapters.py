"""Provisional parser replay, instrument schema, and broker HTTP contracts."""

import asyncio
import json
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from ares.broker import BrokerError, Dhan
from ares.ingestion import envelope
from ares.instruments import Instruments
from ares.models import IST, Kind, Side, Ticket
from ares.parsers import provisional
from ares.replay import fixture


def test_combined_spot_and_trade_without_provider_time() -> None:
    message = fixture("4067.txt").strip()
    event = provisional(message)
    assert event.kind == Kind.ENTRY
    assert event.signal == "4067" and event.strike == 25850 and event.option == "CE"
    assert event.spot == Decimal("25812.90") and event.provider_at is None
    assert event.option_stop == Decimal("173.70")
    assert provisional(message + "\nTrade: 25850 CE").kind == Kind.UNSUPPORTED
    assert provisional(message + "\nTime: invalid").kind == Kind.UNSUPPORTED


@pytest.mark.parametrize(
    ("name", "option", "stop"),
    [
        ("bullish.txt", "CE", "24015.35"),
        ("bearish.txt", "PE", "24200.40"),
    ],
)
def test_option_entry(name: str, option: str, stop: str) -> None:
    event = provisional(fixture(name))
    assert event.kind == Kind.ENTRY and event.option == option
    assert event.stop == Decimal(stop) and event.expiry is None
    assert event.entry is not None and event.entry[1] - event.entry[0] == 10


@pytest.mark.parametrize(
    ("text", "kind"),
    [
        (fixture("t1.txt"), Kind.INFO),
        (fixture("t1.txt").replace("T1_HIT", "T2_HIT"), Kind.INFO),
        (fixture("closed.txt"), Kind.EXIT),
        (fixture("closed.txt").replace("#0803 ", ""), Kind.EXIT),
        ("ARES initialization complete", Kind.IGNORED),
        ("unknown Telegram text", Kind.IGNORED),
        (fixture("bullish.txt").replace("24050 CE", "24050 PE"), Kind.UNSUPPORTED),
        (fixture("bullish.txt") + "Trade: 25000 CE", Kind.UNSUPPORTED),
        (fixture("bullish.txt") + "Action: Close trade.", Kind.UNSUPPORTED),
        (
            fixture("closed.txt").replace(
                "Stop Loss Hit. Trade Closed.", "Maybe close."
            ),
            Kind.UNSUPPORTED,
        ),
        (
            fixture("closed.txt")
            .replace("Stop Loss Hit. Trade Closed.", "Stop loss updated.")
            .replace("CLOSED", "SL_UPDATED"),
            Kind.STOP,
        ),
    ],
)
def test_updates_and_unknown_messages(text: str, kind: Kind) -> None:
    assert provisional(text).kind == kind


def test_csv_resolution_and_paise_conversion(tmp_path: Path) -> None:
    master = tmp_path / "master.csv"
    master.write_text(
        "EXCH_ID,SEGMENT,INSTRUMENT,UNDERLYING_SYMBOL,SM_EXPIRY_DATE,SECURITY_ID,"
        "STRIKE_PRICE,OPTION_TYPE,LOT_SIZE,TICK_SIZE\n"
        "NSE,D,OPTIDX,NIFTY,2030-05-30 00:00:00,123,24050,CE,75,5\n"
        "NSE,D,OPTIDX,BANKNIFTY,2030-05-30 00:00:00,124,24050,CE,15,5\n",
        encoding="utf-8",
    )
    index = Instruments.load(master)
    expiry = date(2030, 5, 30)
    contract = index.resolve(expiry, Decimal(24050), "CE", expiry)
    assert (
        contract is not None and contract.lot == 75 and contract.tick == Decimal("0.05")
    )
    assert index.resolve(None, Decimal(24050), "CE", expiry) is None
    assert index.resolve(expiry, Decimal(24050), "PE", expiry) is None
    assert (
        index.resolve(expiry, Decimal(24050), "CE", expiry + timedelta(days=1)) is None
    )

    master.write_text(master.read_text().replace(",75,5", ",,5"))
    with pytest.raises(ValueError, match="lot size"):
        Instruments.load(master)


def test_legacy_dhan_setup_rejected_before_io(monkeypatch: pytest.MonkeyPatch) -> None:
    from ares import onboard

    monkeypatch.setattr("sys.argv", ["onboard", "--native-dhan"])
    monkeypatch.setattr(
        onboard, "exclusive", lambda *_: pytest.fail("unexpected setup IO")
    )
    with pytest.raises(SystemExit) as result:
        onboard.main()
    assert result.value.code == 2


def test_telegram_revision_and_forwarded_audit_flag() -> None:
    now = datetime.now(IST)
    raw = SimpleNamespace(
        raw_text="raw message",
        chat_id=-10011,
        id=4,
        edit_date=None,
        date=now,
        sender_id=112,
        fwd_from=None,
    )
    original = envelope(raw, False)
    assert original.sender == 112 and original.source == -10011
    assert envelope(raw, False).revision == original.revision
    raw.edit_date = now
    assert envelope(raw, False).revision != original.revision
    raw.fwd_from = object()
    assert envelope(raw, False).historical


def test_dhan_contract_with_mock_transport() -> None:
    requests: list[tuple[str, str]] = []
    ticket = Ticket(
        "local-correlation", "310", Side.BUY, 25, Decimal("100.15"), "MARGIN"
    )
    common = {
        "orderId": "7123",
        "transactionType": "BUY",
        "securityId": "310",
        "exchangeSegment": "NSE_FNO",
        "productType": "MARGIN",
    }
    last_trade = datetime.now(IST).strftime("%d/%m/%Y %H:%M:%S")
    depth = {
        "buy": [{"price": 100.00, "quantity": 50}],
        "sell": [{"price": 100.10, "quantity": 50}],
    }

    def response(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/v2/")
        requests.append((request.method, path))
        if request.method == "POST" and path == "orders":
            body = json.loads(request.content)
            assert (
                body["correlationId"] == ticket.correlation and body["price"] == 100.15
            )
            assert body["orderType"] == "LIMIT" and not body["afterMarketOrder"]
            return httpx.Response(
                200, json={"orderId": "7123", "orderStatus": "TRANSIT"}
            )
        if path == "orders/external/local-correlation":
            return httpx.Response(
                200,
                json={
                    **common,
                    "correlationId": ticket.correlation,
                    "orderStatus": "TRADED",
                    "quantity": 25,
                    "filledQty": 25,
                },
            )
        if path == "trades/7123":
            return httpx.Response(
                200,
                json=[
                    {
                        **common,
                        "exchangeTradeId": "fill",
                        "tradedQuantity": 25,
                        "tradedPrice": 100.10,
                    }
                ],
            )
        if path == "positions":
            return httpx.Response(200, json=[{**common, "netQty": 25}])
        if path == "orders":
            return httpx.Response(200, json=[{**common, "orderStatus": "TRADED"}])
        if path == "orders/7123" and request.method == "DELETE":
            return httpx.Response(204)
        if path == "marketfeed/quote":
            assert json.loads(request.content) == {"NSE_FNO": [310, 311, 312, 313]}
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "NSE_FNO": {
                            "310": {
                                "last_trade_time": last_trade,
                                "depth": depth,
                                "last_price": 100.25,
                            },
                            "312": {"last_trade_time": last_trade, "depth": depth},
                            "313": {
                                "last_trade_time": last_trade,
                                "depth": depth,
                                "last_price": "NaN",
                            },
                            "311": {
                                "last_trade_time": "01/01/1980 00:00:00",
                                "depth": depth,
                            },
                        }
                    },
                },
            )
        raise AssertionError(path)

    async def run() -> None:
        broker = Dhan("mock-id", "mock-token", 1000, httpx.MockTransport(response))
        try:
            assert await broker.submit(ticket, lambda: False) is None
            assert requests == []
            assert await broker.submit(ticket, lambda: True) == "7123"
            result = await broker.snapshot(ticket, None)
            assert result.fills[0].quantity == 25 and result.fills[0].price == Decimal(
                "100.10"
            )
            assert await broker.account() == ({("310", "MARGIN"): 25}, set())
            await broker.cancel("7123")
            quotes = await broker.quotes(["310", "311", "312", "313"], 30)
            assert set(quotes) == {"310", "312", "313"}
            assert quotes["310"].bid == Decimal("100")
            assert quotes["310"].ltp == Decimal("100.25")
            assert quotes["312"].ltp is None and quotes["313"].ltp is None
        finally:
            await broker.http.aclose()

    asyncio.run(run())
    assert requests.count(("POST", "orders")) == 1


@pytest.mark.parametrize("failure", ["timeout", "null"])
def test_dhan_unknown_submission_has_no_internal_retry(failure: str) -> None:
    calls = 0

    def respond(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if failure == "timeout":
            raise httpx.ReadTimeout("unavailable", request=request)
        return httpx.Response(200, content=b"null")

    async def run() -> None:
        broker = Dhan("mock-id", "mock-token", 1000, httpx.MockTransport(respond))
        try:
            with pytest.raises(BrokerError):
                await broker.submit(
                    Ticket("local", "310", Side.BUY, 25, Decimal(100), "MARGIN"),
                    lambda: True,
                )
        finally:
            await broker.http.aclose()

    asyncio.run(run())
    assert calls == 1
