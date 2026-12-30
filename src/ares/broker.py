"""Dhan v2 HTTP transport and advisory order-update WebSocket."""

import asyncio
import json
import re
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal, InvalidOperation
from ipaddress import ip_address
from time import perf_counter_ns
from typing import Any, Protocol

import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from ares.models import IST, Fill, Quote, Side, Snapshot, Ticket
from ares.pacing import NativePacer, StartResult
from ares.runtime_log import lifecycle

SEGMENT = "NSE_FNO"
TERMINAL = frozenset({"TRADED", "FILLED", "CANCELLED", "REJECTED", "EXPIRED"})
PENDING = frozenset({"TRANSIT", "PENDING", "PART_TRADED", "CONFIRM", "OPEN"})
ABORTED = object()


def broker_fill_time(value: object) -> datetime | None:
    """Dhan trade-book timestamps without an offset are exchange-local."""
    if not isinstance(value, str):
        return None
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    if "T" not in value and " " not in value:
        return None
    return stamp.replace(tzinfo=IST) if stamp.tzinfo is None else stamp.astimezone(IST)


def broker_units(value: object) -> int:
    """Require exact whole units before interpreting broker exposure or fills."""
    try:
        parsed = Decimal(str(value))
        if not parsed.is_finite() or parsed != parsed.to_integral_value():
            raise ValueError("invalid broker units")
        return int(parsed)
    except InvalidOperation:
        raise ValueError("invalid broker units") from None


class BrokerError(Exception):
    """Sanitized transport failure. A mutation can have succeeded."""


class DefinitiveRejection(BrokerError):
    """Dhan rejected the submitted mutation before accepting an order."""


class LiveBroker(Protocol):
    async def submit(
        self, ticket: Ticket, before: Callable[[], bool]
    ) -> str | None: ...
    async def snapshot(self, ticket: Ticket, broker_id: str | None) -> Snapshot: ...
    async def cancel(self, broker_id: str) -> None: ...
    async def account(self) -> tuple[dict[tuple[str, str], int], set[str]]: ...


class Dhan:
    def __init__(
        self,
        client_id: str,
        token: str,
        order_rps: float,
        transport: httpx.AsyncBaseTransport | None = None,
        *,
        read_only: bool = False,
        account_read: bool = False,
        account_read_rps: float | None = None,
        native_pacing: bool = False,
    ):
        self.client_id = client_id
        self.token = token
        self.read_only = read_only
        self.account_read = account_read
        self.interval = 1 / order_rps
        self.account_interval = (
            1 / account_read_rps if account_read_rps else self.interval
        )
        self.pacer = (
            NativePacer(order_rps, account_read_rps or order_rps)
            if native_pacing
            else None
        )
        self.last_failure_ns = 0
        self.scope_reads = 0
        self.next_request = 0.0
        self.next_account_read = 0.0
        self.http = httpx.AsyncClient(
            base_url="https://api.dhan.co/v2/",
            headers={"access-token": token, "client-id": client_id},
            timeout=4.0,
            limits=httpx.Limits(max_connections=8, max_keepalive_connections=8),
            transport=transport,
            trust_env=False,
        )

    async def request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        quote: bool = False,
        empty: bool = False,
        before: Callable[[], bool] | None = None,
        correlation: str | None = None,
        recovery: bool = False,
    ) -> Any:
        if self.read_only and (
            (method, path) not in {("GET", "profile"), ("POST", "marketfeed/quote")}
            and not (
                self.account_read
                and method == "GET"
                and (
                    path
                    in {"positions", "orders", "super/orders", "ip/getIP", "fundlimit"}
                    or re.fullmatch(
                        r"(?:orders|trades)/[0-9]+|orders/external/[A-Za-z0-9_-]+", path
                    )
                )
            )
        ):
            raise BrokerError(
                "connected SHADOW transport allows read-only endpoints only"
            )
        loop = asyncio.get_running_loop()
        queued = loop.time()
        waiter = (
            self.pacer.classify(
                method,
                path,
                quote,
                entry=method == "POST"
                and bool(body and body.get("transactionType") == "BUY"),
                recovery=recovery,
            )
            if self.pacer
            else None
        )
        pacing_ms = 0.0

        def send_fence() -> bool:
            nonlocal pacing_ms
            pacing_ms = (loop.time() - queued) * 1000
            return before is None or before()

        if self.pacer and waiter:
            grant = await self.pacer.acquire(waiter, send_fence)
            if grant is StartResult.EXHAUSTED:
                lifecycle("dhan_mutation_budget_exhausted", method=method)
            if grant is not StartResult.STARTED:
                return ABORTED
        elif not quote:
            if method == "GET" and path in {"positions", "orders", "super/orders"}:
                while (delay := self.next_account_read - loop.time()) > 0:
                    await asyncio.sleep(delay)
                # Read-only scope checks have their own conservative request budget.
                self.next_account_read = loop.time() + self.account_interval
            else:
                while (delay := self.next_request - loop.time()) > 0:
                    await asyncio.sleep(delay)
                self.next_request = loop.time() + self.interval
        if waiter is None and not send_fence():
            return ABORTED
        diagnostic_read = method == "GET" and path in {
            "positions",
            "orders",
            "super/orders",
            "profile",
            "ip/getIP",
            "fundlimit",
        }
        started = loop.time()
        status = None
        response_at = None
        transport_error = None
        try:
            result = await self.http.request(method, path, json=body)
            response_at = loop.time()
            status = result.status_code
            if result.status_code == 204 and empty:
                return None
            result.raise_for_status()
            return result.json()
        except httpx.HTTPStatusError as exc:
            if diagnostic_read:
                lifecycle(
                    "dhan_read_failure",
                    endpoint=path,
                    status=exc.response.status_code,
                    duration_ms=(asyncio.get_running_loop().time() - started) * 1000,
                )
            if (
                method in {"POST", "PUT"}
                and path.startswith("orders")
                and result.status_code in {400, 403, 422}
            ):
                try:
                    rejected = result.json()
                except ValueError:
                    rejected = None
                if (
                    isinstance(rejected, dict)
                    and rejected.get("errorCode")
                    and rejected.get("errorMessage")
                ):
                    raise DefinitiveRejection(
                        f"Dhan rejected order HTTP {result.status_code}"
                    ) from None
            raise BrokerError(f"Dhan HTTP {exc.response.status_code}") from None
        except (httpx.RequestError, ValueError) as exc:
            transport_error = type(exc).__name__
            if diagnostic_read:
                lifecycle(
                    "dhan_read_failure",
                    endpoint=path,
                    error=type(exc).__name__,
                    duration_ms=(asyncio.get_running_loop().time() - started) * 1000,
                )
            raise BrokerError("Dhan transport or response failure") from None
        finally:
            # Also catch failures outside the regular reconciliation loop, such
            # as a lost submission response or a concurrent order-access check.
            if transport_error or status in (408, 429) or (status and status >= 500):
                self.last_failure_ns = perf_counter_ns()
            if waiter:
                duration_ms = (
                    (response_at if response_at is not None else loop.time()) - started
                ) * 1000
                if waiter.lane == "scope":
                    self.scope_reads += 1
                if (
                    waiter.lane != "scope"
                    or self.scope_reads % 64 == 0
                    or duration_ms >= 200
                    or status is None
                    or status >= 400
                ):
                    # Do not record payloads, headers, raw URLs, or exception strings.
                    endpoint = path
                    if path.startswith("orders/external/"):
                        endpoint = "orders/external/{correlation}"
                    elif "/" in path and path.split("/")[0] in {"orders", "trades"}:
                        endpoint = path.split("/")[0] + "/{order}"
                    lifecycle(
                        "dhan_request_timing",
                        endpoint=endpoint,
                        method=method,
                        lane=waiter.lane,
                        priority=waiter.priority,
                        correlation=correlation,
                        pacing_ms=round(pacing_ms, 3),
                        http_ms=round(duration_ms, 3),
                        status=status,
                        error=transport_error,
                    )

    async def submit(self, ticket: Ticket, before: Callable[[], bool]) -> str | None:
        data = await self.request(
            "POST",
            "orders",
            {
                "dhanClientId": self.client_id,
                "correlationId": ticket.correlation,
                "transactionType": ticket.side,
                "exchangeSegment": SEGMENT,
                "productType": ticket.product,
                "orderType": "STOP_LOSS" if ticket.trigger is not None else "LIMIT",
                "validity": "IOC" if ticket.ioc else "DAY",
                "securityId": ticket.security_id,
                "quantity": ticket.quantity,
                "disclosedQuantity": 0,
                "price": float(ticket.price),
                "triggerPrice": float(ticket.trigger)
                if ticket.trigger is not None
                else 0,
                "afterMarketOrder": False,
            },
            before=before,
            correlation=ticket.correlation,
        )
        return None if data is ABORTED else order_id(data)

    async def available_balance(self) -> Decimal | None:
        """Read account-wide funds. A failed or invalid read authorizes zero lots."""
        try:
            data = await self.request("GET", "fundlimit")
            if (
                not isinstance(data, dict)
                or str(data.get("dhanClientId", self.client_id)) != self.client_id
            ):
                return None
            raw = data.get("availabelBalance", data.get("availableBalance"))
            if isinstance(raw, bool):
                return None
            amount = Decimal(str(raw))
            return amount if amount.is_finite() and amount > 0 else None
        except (BrokerError, InvalidOperation):
            return None

    async def modify_stop_loss(
        self,
        broker_id: str,
        quantity: int,
        price: Decimal,
        trigger: Decimal,
        before: Callable[[], bool],
    ) -> None:
        """Amend the existing regular stop. Verify the resulting terms separately."""
        if quantity <= 0 or not 0 < price < trigger:
            raise ValueError("invalid stop amendment")
        data = await self.request(
            "PUT",
            f"orders/{broker_id}",
            {
                "dhanClientId": self.client_id,
                "orderId": broker_id,
                "orderType": "STOP_LOSS",
                "legName": "ENTRY_LEG",
                "quantity": quantity,
                "price": float(price),
                "triggerPrice": float(trigger),
                "disclosedQuantity": 0,
                "validity": "DAY",
            },
            before=before,
        )
        if data is ABORTED:
            raise DefinitiveRejection("amendment retired before dispatch")
        if order_id(data) != broker_id:
            raise BrokerError("invalid amendment acknowledgement")
        if data.get("orderStatus") == "REJECTED":
            raise DefinitiveRejection("stop amendment rejected")

    async def snapshot(
        self,
        ticket: Ticket,
        broker_id: str | None,
        *,
        pending_terms: tuple[int, Decimal, Decimal] | None = None,
        original_stop_price: Decimal | None = None,
    ) -> Snapshot:
        path = (
            f"orders/{broker_id}"
            if broker_id
            else f"orders/external/{ticket.correlation}"
        )
        data = await self.request("GET", path, correlation=ticket.correlation)
        data = snapshot_order(data)
        try:
            remote = order_id(data)
            status = data["orderStatus"]
            terms = None
            quantity = broker_units(data["quantity"])
            if ticket.trigger is not None:
                terms = (
                    quantity,
                    Decimal(str(data["price"])),
                    Decimal(str(data["triggerPrice"])),
                )
                # Dhan can report a fully filled stop as a LIMIT on its original ID.
                if (
                    ticket.parity
                    and ticket.side == Side.SELL
                    and broker_id == remote
                    and status in {"TRADED", "FILLED"}
                    and data["orderType"] == "LIMIT"
                    and terms == (ticket.quantity, ticket.price, Decimal(0))
                ):
                    terms = (ticket.quantity, ticket.price, ticket.trigger)
                elif data["orderType"] != "STOP_LOSS" or terms not in (
                    (ticket.quantity, ticket.price, ticket.trigger),
                    pending_terms,
                ):
                    raise ValueError
                if ticket.parity and data["validity"] != "DAY":
                    raise ValueError
            if (
                (broker_id and remote != broker_id)
                or data["correlationId"] != ticket.correlation
                or str(data["securityId"]) != ticket.security_id
                or data["transactionType"] != ticket.side
                or data["exchangeSegment"] != SEGMENT
                or data["productType"] != ticket.product
                or (terms is None and quantity != ticket.quantity)
                or str(data.get("dhanClientId", self.client_id)) != self.client_id
                or (
                    ticket.parity
                    and terms is None
                    and (
                        data["orderType"] != "LIMIT"
                        or data["validity"] != "DAY"
                        or Decimal(str(data["price"])) != ticket.price
                    )
                )
                or (
                    ticket.day_exit
                    and (
                        data.get("orderType") != "LIMIT"
                        or data.get("validity") != "DAY"
                        or Decimal(str(data.get("price"))) != ticket.price
                    )
                )
                or status not in TERMINAL | PENDING
            ):
                raise ValueError
            count_value = data.get("filledQty", data.get("filled_qty"))
            count = broker_units(count_value) if count_value is not None else None
            note = ""
            if status == "REJECTED":
                detail = data.get("omsErrorDescription")
                note = (
                    " ".join(detail.split())[:240]
                    if isinstance(detail, str) and detail.strip()
                    else "Dhan rejected the order without a reason"
                )
            if count == 0 and status not in {"TRADED", "FILLED", "PART_TRADED"}:
                return Snapshot(
                    remote,
                    status,
                    observed_ns=perf_counter_ns(),
                    note=note,
                    terms=terms,
                )
            raw_fills = await self.request(
                "GET", f"trades/{remote}", correlation=ticket.correlation
            )
            if not isinstance(raw_fills, list):
                raise ValueError
            fills = []
            for item in raw_fills:
                if (
                    str(item["orderId"]) != remote
                    or str(item["securityId"]) != ticket.security_id
                    or item["transactionType"] != ticket.side
                    or item["exchangeSegment"] != SEGMENT
                    or item["productType"] != ticket.product
                ):
                    raise ValueError
                price = Decimal(str(item["tradedPrice"]))
                fill = Fill(
                    str(item["exchangeTradeId"]),
                    broker_units(item["tradedQuantity"]),
                    price,
                    broker_fill_time(item.get("exchangeTime")),
                )
                if (
                    not fill.id
                    or fill.id == "None"
                    or fill.quantity <= 0
                    or not price.is_finite()
                    or price <= 0
                    or (ticket.side == Side.BUY and price > ticket.price)
                    or (
                        ticket.side == Side.SELL
                        and price
                        < (
                            original_stop_price
                            if original_stop_price is not None
                            else ticket.price
                        )
                    )
                ):
                    raise ValueError
                fills.append(fill)
            total = sum(fill.quantity for fill in fills)
            if (
                len({fill.id for fill in fills}) != len(fills)
                or total > quantity
                or (count is not None and total != count)
                or (status in {"TRADED", "FILLED"} and total != quantity)
                or (status == "PART_TRADED" and not 0 < total < quantity)
            ):
                raise ValueError
            return Snapshot(
                remote,
                "TRADED" if status == "FILLED" else status,
                tuple(fills),
                perf_counter_ns(),
                note,
                terms,
            )
        except (KeyError, TypeError, ValueError, InvalidOperation):
            raise BrokerError(
                "Dhan order or fills failed ownership validation"
            ) from None

    async def cancel(
        self, broker_id: str, *, before: Callable[[], bool] | None = None
    ) -> None:
        await self.request("DELETE", f"orders/{broker_id}", empty=True, before=before)

    def in_account_scope(self, row: dict[str, Any], intraday_only: bool) -> bool:
        if str(row.get("dhanClientId", self.client_id)) != self.client_id:
            raise ValueError
        if row["exchangeSegment"] != SEGMENT:
            return False
        if not intraday_only:
            return True
        if row["productType"] not in {"INTRADAY", "MARGIN"}:
            raise ValueError
        return row["productType"] == "INTRADAY"

    async def account_positions(
        self, *, intraday_only: bool = False, recovery: bool = False
    ) -> dict[tuple[str, str], int]:
        rows = await self.request("GET", "positions", recovery=recovery)
        try:
            if not isinstance(rows, list):
                raise ValueError
            net: dict[tuple[str, str], int] = {}
            for row in rows:
                if self.in_account_scope(row, intraday_only):
                    units = broker_units(row["netQty"])
                    if units:
                        key = str(row["securityId"]), row["productType"]
                        net[key] = net.get(key, 0) + units
            return net
        except (AttributeError, KeyError, TypeError, ValueError):
            raise BrokerError("Dhan account snapshot invalid") from None

    async def account_orders(
        self, *, intraday_only: bool = False, recovery: bool = False
    ) -> set[str]:
        return set(
            await self.working_order_book(
                intraday_only=intraday_only, recovery=recovery
            )
        )

    async def working_order_book(
        self, *, intraday_only: bool = False, recovery: bool = False
    ) -> dict[str, dict[str, Any] | None]:
        rows = await self.request("GET", "orders", recovery=recovery)
        try:
            if not isinstance(rows, list):
                raise ValueError
            book: dict[str, dict[str, Any] | None] = {}
            for row in rows:
                if (
                    self.in_account_scope(row, intraday_only)
                    and row["orderStatus"] not in TERMINAL
                ):
                    remote = order_id(row)
                    # The ID still belongs to scope, but duplicate rows do not
                    # supply unambiguous terms for adaptive polling.
                    book[remote] = None if remote in book else row
            return book
        except (AttributeError, KeyError, TypeError, ValueError):
            raise BrokerError("Dhan account snapshot invalid") from None

    def same_working_stop(
        self, row: dict[str, Any], ticket: Ticket, remote: str, status: str
    ) -> bool:
        """Require complete, matching REST order-book evidence to defer a detail read."""
        try:
            return (
                ticket.trigger is not None
                and status in {"PENDING", "OPEN"}
                and row["orderStatus"] == status
                and order_id(row) == remote
                and str(row.get("dhanClientId", self.client_id)) == self.client_id
                and row["correlationId"] == ticket.correlation
                and str(row["securityId"]) == ticket.security_id
                and row["transactionType"] == ticket.side
                and row["exchangeSegment"] == SEGMENT
                and row["productType"] == ticket.product
                and row["orderType"] == "STOP_LOSS"
                and row["validity"] == "DAY"
                and broker_units(row["quantity"]) == ticket.quantity
                and broker_units(row.get("filledQty", row.get("filled_qty"))) == 0
                and Decimal(str(row["price"])) == ticket.price
                and Decimal(str(row["triggerPrice"])) == ticket.trigger
            )
        except (BrokerError, KeyError, TypeError, ValueError, InvalidOperation):
            return False

    async def account(
        self, *, intraday_only: bool = False, recovery: bool = False
    ) -> tuple[dict[tuple[str, str], int], set[str]]:
        net = await self.account_positions(
            intraday_only=intraday_only, recovery=recovery
        )
        return net, await self.account_orders(
            intraday_only=intraday_only, recovery=recovery
        )

    async def scoped_positions(self) -> dict[tuple[str, str], int]:
        rows = await self.request("GET", "positions", recovery=True)
        try:
            if not isinstance(rows, list):
                raise ValueError
            result: dict[tuple[str, str], int] = {}
            for row in rows:
                if self.in_account_scope(row, True):
                    key = str(row["securityId"]), row["productType"]
                    result[key] = result.get(key, 0) + broker_units(row["netQty"])
            return result
        except (AttributeError, KeyError, TypeError, ValueError):
            raise BrokerError("Dhan positions invalid") from None

    async def quote_book(self, security_ids: list[str]) -> dict[str, Any]:
        data = await self.request(
            "POST",
            "marketfeed/quote",
            {SEGMENT: [int(key) for key in security_ids]},
            quote=True,
        )
        try:
            if data["status"] != "success" or not isinstance(
                data["data"][SEGMENT], dict
            ):
                raise ValueError
            return data["data"][SEGMENT]
        except (KeyError, TypeError, ValueError):
            raise BrokerError("Dhan quote response invalid") from None

    async def verify_profile(self) -> None:
        profile = await self.request("GET", "profile")
        if (
            not isinstance(profile, dict)
            or str(profile.get("dhanClientId")) != self.client_id
        ):
            raise BrokerError("Dhan profile identity could not be verified")

    async def verify_order_access(self) -> None:
        """Require Dhan's own source-IP and order-admission verdict."""
        result = await self.request("GET", "ip/getIP")
        if not isinstance(result, dict) or result.get("ordersAllowed") is not True:
            raise BrokerError(
                "Dhan has not confirmed API orders are allowed from this source"
            )
        try:
            detected = result["detectedIP"]
            if not isinstance(detected, str):
                raise ValueError
            source = ip_address(detected.strip())
            registered = {
                ip_address(value.strip())
                for key in ("primaryIP", "secondaryIP")
                if isinstance(value := result.get(key), str)
                and value.strip()
                and not (key == "secondaryIP" and value.strip().casefold() == "na")
            }
        except (KeyError, TypeError, ValueError):
            raise BrokerError(
                "Dhan source-IP response is incomplete or invalid"
            ) from None
        if source not in registered:
            raise BrokerError("Dhan detected an unregistered source IP")

    async def quotes(
        self, security_ids: list[str], trade_age: float
    ) -> dict[str, Quote]:
        observed = perf_counter_ns()
        book = await self.quote_book(security_ids)
        quotes: dict[str, Quote] = {}
        now = datetime.now(IST)
        for key in security_ids:
            try:
                entry = book[key]
                traded = datetime.strptime(
                    entry["last_trade_time"], "%d/%m/%Y %H:%M:%S"
                ).replace(tzinfo=IST)
                if not -1 <= (now - traded).total_seconds() <= trade_age:
                    continue
                depth = entry["depth"]
                bid, ask = depth["buy"][0], depth["sell"][0]
                try:
                    last_price = Decimal(str(entry.get("last_price")))
                    ltp = (
                        last_price
                        if last_price.is_finite() and last_price > 0
                        else None
                    )
                except InvalidOperation:
                    ltp = None
                quotes[key] = Quote(
                    Decimal(str(bid["price"])),
                    Decimal(str(ask["price"])),
                    int(bid["quantity"]),
                    int(ask["quantity"]),
                    observed,
                    ltp=ltp,
                )
            except (KeyError, IndexError, TypeError, ValueError, InvalidOperation):
                continue
        return quotes

    async def order_updates(
        self,
        notify: Callable[[str | None, int], None],
        status: Callable[[str], None],
    ) -> None:
        while True:
            try:
                async with connect(
                    "wss://api-order-update.dhan.co", proxy=None
                ) as socket:
                    await socket.send(
                        json.dumps(
                            {
                                "LoginReq": {
                                    "MsgCode": 42,
                                    "ClientId": self.client_id,
                                    "Token": self.token,
                                },
                                "UserType": "SELF",
                            }
                        )
                    )
                    status("connected; awaiting a broker order update")
                    observed = False
                    async for message in socket:
                        received = perf_counter_ns()
                        data = json.loads(message)
                        if isinstance(data, dict) and data.get("Type") == "order_alert":
                            if not observed:
                                status("receiving broker order updates")
                                observed = True
                            notify(order_alert_id(data), received)
            except (OSError, TimeoutError, WebSocketException, ValueError):
                pass
            finally:
                status("disconnected; REST reconciliation continues")
            await asyncio.sleep(3)


def order_alert_id(data: dict[str, Any]) -> str | None:
    body = data.get("Data")
    if not isinstance(body, dict):
        return None
    value = body.get("OrderNo", body.get("orderNo"))
    return (
        value
        if isinstance(value, str) and value.isascii() and value.isdigit()
        else None
    )


def snapshot_order(data: Any) -> dict[str, Any]:
    """Unwrap one order from Dhan's detail endpoints."""
    if isinstance(data, list):
        if len(data) != 1 or not isinstance(data[0], dict):
            raise BrokerError("Dhan order snapshot must contain exactly one order")
        data = data[0]
    if not isinstance(data, dict):
        raise BrokerError("Dhan order acknowledgement invalid")
    return data


def order_id(data: Any) -> str:
    if not isinstance(data, dict):
        raise BrokerError("Dhan order acknowledgement invalid")
    value = str(data.get("orderId", ""))
    if not value or not value.isascii() or not value.isdigit():
        raise BrokerError("Dhan order ID missing or invalid")
    return value


class Shadow:
    """Simulate a single executable depth level with no broker transport."""

    @staticmethod
    def fill(ticket: Ticket, quote: Quote, lot: int) -> Snapshot:
        price = quote.ask if ticket.side == Side.BUY else quote.bid
        size = quote.ask_qty if ticket.side == Side.BUY else quote.bid_qty
        executable = (
            price <= ticket.price if ticket.side == Side.BUY else price >= ticket.price
        )
        quantity = min(ticket.quantity, size // lot * lot) if executable else 0
        fills = (Fill(ticket.correlation, quantity, price),) if quantity else ()
        status = "TRADED" if quantity == ticket.quantity else "CANCELLED"
        return Snapshot(
            f"shadow-{ticket.correlation}", status, fills, perf_counter_ns()
        )
