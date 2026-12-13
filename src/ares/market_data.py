"""Bounded quote cache and executable-side limit pricing."""

from dataclasses import replace
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from time import perf_counter_ns

from ares.models import MAX_OPTION_PRICE_INR, Contract, Quote, Side, elapsed_ms


class Quotes:
    def __init__(self, max_age: float, capacity: int):
        self.max_age = max_age
        self.capacity = capacity
        self.values: dict[str, Quote] = {}
        self.simulated: dict[str, Quote] = {}

    def discard(self, security: str) -> None:
        self.values.pop(security, None)
        self.simulated.pop(security, None)

    def clear(self) -> None:
        self.values.clear()
        self.simulated.clear()

    def put(self, security: str, quote: Quote) -> None:
        if (
            quote.bid.is_finite()
            and quote.ask.is_finite()
            and 0 < quote.bid <= quote.ask <= MAX_OPTION_PRICE_INR
            and min(quote.bid_qty, quote.ask_qty) > 0
        ):
            self.discard(security)
            self.values[security] = quote
            if len(self.values) > self.capacity:
                self.discard(next(iter(self.values)))
        else:
            self.discard(security)

    def get(self, security: str) -> Quote | None:
        quote = self.values.get(security)
        if quote and 0 <= elapsed_ms(quote.received_ns) <= self.max_age * 1000:
            return quote
        return None

    def age_ms(self) -> float | None:
        if not self.values:
            return None
        return elapsed_ms(
            max(q.received_ns for q in self.values.values()), perf_counter_ns()
        )

    def for_shadow(self, security: str) -> Quote | None:
        book = self.get(security)
        return self.simulated.get(security, book) if book is not None else None

    def simulate_consumption(self, security: str, side: Side, quantity: int) -> None:
        book = self.simulated.get(security) or self.values[security]
        if side == Side.BUY:
            self.simulated[security] = replace(book, ask_qty=book.ask_qty - quantity)
        else:
            self.simulated[security] = replace(book, bid_qty=book.bid_qty - quantity)


def limit_price(
    contract: Contract,
    side: Side,
    quote: Quote,
    buffer_ticks: int,
    *,
    entry_buffer_inr: Decimal | None = None,
) -> Decimal:
    reference = quote.ask if side == Side.BUY else quote.bid
    if not reference.is_finite() or not 0 < reference <= MAX_OPTION_PRICE_INR:
        raise ValueError("option quote outside supported price range")
    # Round toward the observed price so the configured buffer remains a hard cap.
    if side == Side.BUY and entry_buffer_inr is not None:
        ticks = (reference + entry_buffer_inr) / contract.tick
        price = ticks.to_integral_value(rounding=ROUND_FLOOR) * contract.tick
    else:
        ticks = reference / contract.tick
        if side == Side.BUY:
            price = (
                ticks.to_integral_value(rounding=ROUND_FLOOR) + buffer_ticks
            ) * contract.tick
        else:
            price = (
                ticks.to_integral_value(rounding=ROUND_CEILING) - buffer_ticks
            ) * contract.tick
    if not price.is_finite() or not 0 < price <= MAX_OPTION_PRICE_INR:
        raise ValueError("option limit outside supported price range")
    return price
