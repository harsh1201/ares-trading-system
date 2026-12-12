"""Provisional parser for the supplied ARES message examples."""

import re
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from ares.models import IST, Event, Kind

NUMBER = r"[0-9]{1,9}(?:\.[0-9]{1,6})?"
HEADER = re.compile(
    r"^[\W]*(?:#(?P<id>[0-9]{1,20})[ \t]+)?"
    r"(?P<type>SIGNAL DETECTED|TRADE UPDATE):[ \t]+"
    r"(?P<strategy>[A-Z][A-Z0-9_]{0,63})[ \t]+\((?P<bias>BULLISH|BEARISH)\)$"
)
FIELD = re.compile(r"^[^\w\r\n]*(?P<name>[A-Za-z][A-Za-z .]*?)\s*:\s*(?P<value>.+)$")
RANGE = re.compile(rf"({NUMBER})\s*-\s*({NUMBER})")
STOP = re.compile(rf"({NUMBER})(?:\s*\(Spot Ref\))?")
TARGETS = re.compile(rf"T1=({NUMBER})\s*\|\s*T2=({NUMBER})")
TRADE = re.compile(r"([0-9]{1,8})\s+(CE|PE)")
PARTIAL = re.compile(r"Partial Exit: ([1-9][0-9]{0,7}) units\.?", re.I)
CLOSED = frozenset(
    {"stop loss hit. trade closed.", "trade closed.", "exit full position."}
)
INFO = frozenset({"T1_HIT", "T2_HIT"})
MONTHS = {
    name: index
    for index, name in enumerate(
        "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(), 1
    )
}
PROVIDER_TIME = re.compile(r"(\d{2})-([A-Za-z]{3})-(\d{4}) (\d{2}):(\d{2}):(\d{2}) IST")


def provider_time(value: str | None) -> datetime | None:
    match = PROVIDER_TIME.fullmatch(value or "")
    if not match:
        return None
    day, month, year, hour, minute, second = match.groups()
    try:
        return datetime(
            int(year),
            MONTHS[month],
            int(day),
            int(hour),
            int(minute),
            int(second),
            tzinfo=IST,
        )
    except (KeyError, ValueError):
        return None


def provisional(text: str) -> Event:
    if len(text) > 8192:
        return Event(Kind.UNSUPPORTED, "message exceeds parser limit")
    lines = text.strip().splitlines()
    header = HEADER.fullmatch(lines[0].strip()) if lines else None
    if not header:
        return Event(Kind.IGNORED, "unrecognized header")
    fields: dict[str, str] = {}
    for line in lines[1:]:
        if not line.strip():
            continue
        match = FIELD.fullmatch(line.strip())
        if not match or match["name"] in fields:
            return Event(Kind.UNSUPPORTED, "invalid or duplicate field")
        fields[match["name"]] = match["value"]
    timestamp = provider_time(fields.get("Time"))
    base = Event(
        Kind.UNSUPPORTED,
        signal=header["id"],
        strategy=header["strategy"],
        bias=header["bias"],
        provider_at=timestamp,
    )
    if "Time" in fields and timestamp is None:
        return replace(base, reason="invalid provider timestamp")
    if header["type"] == "SIGNAL DETECTED":
        try:
            if fields.keys() - {
                "Time",
                "Entry",
                "SL",
                "Target",
                "Spot",
                "Trade",
                "Conf.",
                "Expiry",
            }:
                raise ValueError("unexpected entry field")
            return entry(fields, base)
        except (KeyError, ValueError, InvalidOperation):
            return replace(base, reason="invalid entry fields")
    if fields.keys() - {"Time", "Spot", "Action", "Entry", "New SL", "Status"}:
        return replace(base, reason="unexpected update field")
    status, action = fields.get("Status"), fields.get("Action", "")
    stop_match = STOP.fullmatch(fields.get("New SL", ""))
    stop = Decimal(stop_match[1]) if stop_match else None
    base = replace(base, status=status, stop=stop)
    if status == "CLOSED" and action.casefold() in CLOSED:
        return replace(base, kind=Kind.EXIT)
    partial = PARTIAL.fullmatch(action)
    if status == "PARTIAL_EXIT" and partial:
        return replace(base, kind=Kind.PARTIAL, units=int(partial[1]))
    if status in INFO and action:
        return replace(base, kind=Kind.INFO)
    if (
        status == "SL_UPDATED"
        and action.casefold() == "stop loss updated."
        and stop
        and stop > 0
    ):
        return replace(base, kind=Kind.STOP)
    return replace(base, reason="unrecognized update instruction")


def required(pattern: re.Pattern[str], value: str) -> tuple[str, ...]:
    match = pattern.fullmatch(value)
    if match is None:
        raise ValueError("malformed field")
    return match.groups()


def entry(fields: dict[str, str], base: Event) -> Event:
    strike, option = required(TRADE, fields["Trade"])
    low, high = map(Decimal, required(RANGE, fields["Entry"]))
    (stop,) = map(Decimal, required(STOP, fields["SL"]))
    t1, t2 = map(Decimal, required(TARGETS, fields["Target"]))
    expiry = date.fromisoformat(fields["Expiry"]) if "Expiry" in fields else None
    if min(low, stop, t1, t2, Decimal(strike)) <= 0 or low > high:
        raise ValueError("nonpositive or inverted price")
    expected = "CE" if base.bias == "BULLISH" else "PE"
    if option != expected:
        raise ValueError("option and bias disagree")
    return replace(
        base,
        kind=Kind.ENTRY,
        strike=Decimal(strike),
        option=option,
        expiry=expiry,
        entry=(low, high),
        stop=stop,
        targets=(t1, t2),
    )


PARSERS = {"ares_provisional": provisional}
