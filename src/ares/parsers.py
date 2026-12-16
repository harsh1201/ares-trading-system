"""Provisional parser for the supplied ARES message examples."""

import re
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from ares.models import IST, Event, Kind

NUMBER = r"[0-9]{1,9}(?:\.[0-9]{1,6})?"
SETUP_PATTERN = r"(?P<strategy>[A-Z][A-Z0-9_]{0,63})[ \t]+\((?P<bias>BULLISH|BEARISH)\)"
SETUP = re.compile(SETUP_PATTERN)
HEADER = re.compile(
    r"^[^\w#]*(?:#(?P<id>[A-Za-z0-9](?:[A-Za-z0-9-]{0,62}[A-Za-z0-9])?)[ \t]+)?"
    rf"(?P<type>SIGNAL DETECTED|TRADE UPDATE)(?::(?:[ \t]*{SETUP_PATTERN})?)?$"
)
FIELD = re.compile(r"^[^\w\r\n]*(?P<name>[A-Za-z][A-Za-z0-9 .]*?)\s*:\s*(?P<value>.+)$")
RANGE = re.compile(rf"({NUMBER})\s*-\s*({NUMBER})")
PRICE = re.compile(rf"({NUMBER})")
STOP = re.compile(rf"({NUMBER})(?:\s*\(Spot Ref\))?")
TARGETS = re.compile(rf"T1=({NUMBER})\s*\|\s*T2=({NUMBER})")
OPTION_PRICE = re.compile(rf"₹\s*({NUMBER})")
T2_OPTION_STOP = re.compile(
    rf"₹\s*({NUMBER})(?: \((?:Moved to T1; ATR above|ATR Trailing retained)\))?"
)
OPTION_ENTRY = re.compile(rf"₹\s*({NUMBER})(?:\s*\(LTP:\s*₹\s*({NUMBER})\))?")
OPTION_TARGETS = re.compile(rf"T1=₹\s*({NUMBER})\s*\|\s*T2=₹\s*({NUMBER})")
ESTIMATED_EXIT = re.compile(rf"₹\s*({NUMBER})(?:\s*\(₹\s*([+-]?{NUMBER})\s*/\s*lot\))?")
ESTIMATED_PNL = re.compile(
    rf"₹\s*([+-]?{NUMBER})(?:\s*\(reference accounting[:;]\s*([1-9][0-9]{{0,7}}) lots?\))?"
    r"(?:\.(?: Spot break-even does not guarantee option break-even\.)?)?"
)
TRADE = re.compile(r"([0-9]{1,8})\s+(CE|PE)")
PARTIAL = re.compile(r"Partial Exit: ([1-9][0-9]{0,7}) units\.?", re.I)
CLOSED = frozenset(
    {"stop loss hit. trade closed.", "trade closed.", "exit full position."}
)
INFO = frozenset({"T1_HIT", "T2_HIT", "T2_REACHED"})
ATR_ACTIONS = {
    "option atr protection activated.",
    "option atr stop loss tightened.",
    "atr trailing stop tightened.",
}
SCORED_CLOSE = re.compile(
    r"(?:Option Stop Loss Hit(?: on 5-Minute Close)?|Option SL Floor Hit(?: on 5-Minute Close)?|"
    r"Completed 5-minute close crossed Option ATR Stop|Trailing Stop Loss Hit at Entry|"
    r"Option-premium break-even stop hit)\. "
    r"(?:Remaining ([1-9][0-9]{0,2})% Closed|Final ([1-9][0-9]{0,2})% Runner Closed)"
    r" \(Score: [0-9]+ retained\)\.",
    re.I,
)
TARGET_ACTION = re.compile(r"Target ([12]) Reached!", re.I)
MODEL_BOOKED = re.compile(r"\b([1-9][0-9]{0,2})% model-booked\b", re.I)
MODEL_RUNNER = re.compile(r"\b([1-9][0-9]{0,2})% Runner active\b", re.I)
RUNNER_CLOSED = re.compile(
    r"(?:Option Stop Loss Hit|T1 Trailing Stop Loss Hit)\. Final "
    r"([1-9][0-9]{0,2})% Runner Closed(?: \(Score: [0-9]+ retained\))?\.",
    re.I,
)
INITIAL_OPTION_STOP_CLOSED = re.compile(
    r"Initial option-premium SL hit\. Trade Closed \(Score: [0-9]+\)\.", re.I
)
INDEX_STOP_BEFORE_T1_CLOSED = re.compile(
    r"Index Stop Loss Hit before T1\. 100% Closed \(Score: [0-9]+\)\.", re.I
)
TRAILING_AT_ENTRY_CLOSED = re.compile(
    r"Trailing Stop Loss Hit at Entry\. Remaining ([1-9][0-9]{0,2})% Closed"
    r" \(Score: [0-9]+ retained\)\.",
    re.I,
)
MONTHS = {
    name: index
    for index, name in enumerate(
        "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(), 1
    )
}
PROVIDER_TIME = re.compile(r"(\d{2})-([A-Za-z]{3})-(\d{4}) (\d{2}):(\d{2}):(\d{2}) IST")
PACKED_ENTRY_TIME = re.compile(
    rf"(?P<time>{PROVIDER_TIME.pattern})[ \t]+📍[ \t]+Spot:[ \t]+(?P<spot>{NUMBER})"
    r"[ \t]+⚡[ \t]+Trade:[ \t]+(?P<trade>[0-9]{1,8} (?:CE|PE))"
)
PACKED_SPOT_TRADE = re.compile(
    rf"(?P<spot>{NUMBER})[ \t]+\u26a1[ \t]+Trade:[ \t]+(?P<trade>[0-9]{{1,8}} (?:CE|PE))"
)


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
    details = [line.strip() for line in lines[1:] if line.strip()]
    setup = SETUP.fullmatch(details[0]) if details and not header["strategy"] else None
    signal = header["id"]
    strategy = setup["strategy"] if setup else header["strategy"]
    bias = setup["bias"] if setup else header["bias"]
    if not signal and not strategy:
        return Event(Kind.IGNORED, "unrecognized header")
    fields: dict[str, str] = {}
    for line in details[1:] if setup else details:
        folded = line.casefold()
        if folded == "stop loss moved to entry." and "Action" in fields:
            continue
        if (
            folded.startswith("option figures are model estimates")
            and "Estimated Option Exit" in fields
        ):
            continue
        match = FIELD.fullmatch(line)
        if not match or match["name"] in fields:
            return Event(Kind.UNSUPPORTED, "invalid or duplicate field")
        if header["type"] == "SIGNAL DETECTED" and match["name"] == "Time":
            if packed := PACKED_ENTRY_TIME.fullmatch(match["value"]):
                if "Spot" in fields or "Trade" in fields:
                    return Event(Kind.UNSUPPORTED, "invalid or duplicate field")
                fields.update(
                    Time=packed["time"], Spot=packed["spot"], Trade=packed["trade"]
                )
                continue
        if (
            header["type"] == "SIGNAL DETECTED"
            and match["name"] == "Spot"
            and (packed_spot := PACKED_SPOT_TRADE.fullmatch(match["value"]))
        ):
            if "Trade" in fields:
                return Event(Kind.UNSUPPORTED, "invalid or duplicate field")
            fields.update(Spot=packed_spot["spot"], Trade=packed_spot["trade"])
            continue
        fields[match["name"]] = match["value"]
    timestamp = provider_time(fields.get("Time"))
    base = Event(
        Kind.UNSUPPORTED,
        signal=signal.upper() if signal else None,
        strategy=strategy,
        bias=bias,
        provider_at=timestamp,
    )
    if "Time" in fields and timestamp is None:
        return replace(base, reason="invalid provider timestamp")
    if header["type"] == "SIGNAL DETECTED":
        if fields.get("Option", "").startswith("Option prices unavailable ("):
            return replace(base, reason="option prices unavailable")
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
                "Option Entry",
                "Option SL",
                "Option Target",
            }:
                raise ValueError("unexpected entry field")
            return entry(fields, base)
        except (KeyError, ValueError, InvalidOperation):
            return replace(base, reason="invalid entry fields")
    if fields.keys() - {
        "Time",
        "Spot",
        "Action",
        "Entry",
        "New SL",
        "Status",
        "Trigger Source",
        "Spot T2",
        "Time reference",
        "Active Option SL",
        "Option SL",
        "Estimated Option Exit",
        "Estimated Trade PnL",
    }:
        return replace(base, reason="unexpected update field")
    try:
        return update(fields, base)
    except (ValueError, InvalidOperation):
        return replace(base, reason="invalid update fields")


def update(fields: dict[str, str], base: Event) -> Event:
    status, action = fields.get("Status"), fields.get("Action", "")
    stop_match = STOP.fullmatch(fields.get("New SL", ""))
    stop = Decimal(stop_match[1]) if stop_match else None
    active_stop = optional_price(fields, "Active Option SL", OPTION_PRICE)
    estimated_exit = ESTIMATED_EXIT.fullmatch(fields.get("Estimated Option Exit", ""))
    estimated_pnl = ESTIMATED_PNL.fullmatch(fields.get("Estimated Trade PnL", ""))
    base = replace(
        base,
        status=status,
        provider_status=status,
        action=action or None,
        trigger_source=fields.get("Trigger Source"),
        stop=stop,
        spot=optional_price(fields, "Spot", PRICE),
        active_option_stop=active_stop,
        estimated_option_exit=Decimal(estimated_exit[1]) if estimated_exit else None,
        estimated_pnl_per_lot=Decimal(estimated_exit[2])
        if estimated_exit and estimated_exit[2]
        else None,
        estimated_trade_pnl=Decimal(estimated_pnl[1]) if estimated_pnl else None,
        estimated_reference_lots=int(estimated_pnl[2])
        if estimated_pnl and estimated_pnl[2]
        else None,
    )
    runner = RUNNER_CLOSED.fullmatch(action) or TRAILING_AT_ENTRY_CLOSED.fullmatch(
        action
    )
    scored_close = SCORED_CLOSE.fullmatch(action)
    if status == "T2_TOUCHED":
        return replace(base, kind=Kind.INFO)
    if status in {"SL_HIT", "ATR_SL_HIT", "OPTION_SL_FLOOR_HIT"} or (
        status is not None and re.fullmatch(r"STOPPED_OUT(?:_[A-Z0-9_]{1,40})?", status)
    ):
        return replace(base, kind=Kind.EXIT)
    if status == "CLOSED" and (
        action.casefold() in CLOSED
        or INITIAL_OPTION_STOP_CLOSED.fullmatch(action)
        or INDEX_STOP_BEFORE_T1_CLOSED.fullmatch(action)
        or (runner and int(runner[1]) <= 100)
        or (scored_close and int(scored_close[1] or scored_close[2]) <= 100)
    ):
        return replace(base, kind=Kind.EXIT)
    partial = PARTIAL.fullmatch(action)
    if status == "PARTIAL_EXIT" and partial:
        return replace(base, kind=Kind.PARTIAL, units=int(partial[1]))
    target = TARGET_ACTION.match(action)
    if target and status == "T2_REACHED" and target[1] != "2":
        return replace(base, reason="target action disagrees with status")
    if "Option SL" in fields:
        if status not in {"T2_HIT", "T2_REACHED"} or not target or target[1] != "2":
            return replace(base, reason="unexpected update field")
        base = replace(
            base, option_stop=optional_price(fields, "Option SL", T2_OPTION_STOP)
        )
    if action.casefold() in ATR_ACTIONS and active_stop:
        return replace(base, kind=Kind.STOP, status="OPTION_SL_UPDATED")
    if (status in INFO and action) or (
        status == "T2_REACHED" and target and target[1] == "2"
    ):
        if target:
            booked = MODEL_BOOKED.search(action)
            running = MODEL_RUNNER.search(action)
            booked_pct = int(booked[1]) if booked else None
            runner_pct = int(running[1]) if running else None
            if (
                (booked_pct is not None and booked_pct > 100)
                or (runner_pct is not None and runner_pct > 100)
                or (
                    booked_pct is not None
                    and runner_pct is not None
                    and booked_pct + runner_pct != 100
                )
            ):
                raise ValueError("invalid model-booking allocation")
            return replace(
                base,
                kind=Kind.INFO,
                status=f"T{target[1]}_HIT",
                protection_mode=(
                    "ATR"
                    if "ATR Trailing retained" in fields.get("Option SL", "")
                    else "T1_FLOOR"
                    if "Moved to T1; ATR above" in fields.get("Option SL", "")
                    else None
                ),
                model_booked_pct=booked_pct,
                model_runner_pct=runner_pct,
            )
        if action.casefold() == "option atr protection activated." and active_stop:
            return replace(base, kind=Kind.STOP, status="OPTION_SL_UPDATED")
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


def optional_price(
    fields: dict[str, str], key: str, pattern: re.Pattern[str]
) -> Decimal | None:
    if key not in fields:
        return None
    price = Decimal(required(pattern, fields[key])[0])
    if price <= 0:
        raise ValueError("price must be positive")
    return price


def entry(fields: dict[str, str], base: Event) -> Event:
    strike, option = required(TRADE, fields["Trade"])
    spot_entry = fields["Entry"]
    match = PRICE.fullmatch(spot_entry)
    low, high = (
        (Decimal(match[1]), Decimal(match[1]))
        if match
        else map(Decimal, required(RANGE, spot_entry))
    )
    (stop,) = map(Decimal, required(STOP, fields["SL"]))
    t1, t2 = map(Decimal, required(TARGETS, fields["Target"]))
    expiry = date.fromisoformat(fields["Expiry"]) if "Expiry" in fields else None
    if min(low, stop, t1, t2, Decimal(strike)) <= 0 or low > high:
        raise ValueError("nonpositive or inverted price")
    bias = "BULLISH" if option == "CE" else "BEARISH"
    if base.bias is not None and bias != base.bias:
        raise ValueError("option and bias disagree")
    option_entry = OPTION_ENTRY.fullmatch(fields.get("Option Entry", ""))
    if "Option Entry" in fields and option_entry is None:
        raise ValueError("malformed option entry")
    premium = Decimal(option_entry[1]) if option_entry else None
    ltp = Decimal(option_entry[2]) if option_entry and option_entry[2] else None
    option_targets = None
    if "Option Target" in fields:
        first, second = map(Decimal, required(OPTION_TARGETS, fields["Option Target"]))
        option_targets = (first, second)
    if any(
        value is not None and value <= 0
        for value in (premium, ltp, *(option_targets or ()))
    ):
        raise ValueError("option price must be positive")
    return replace(
        base,
        kind=Kind.ENTRY,
        strike=Decimal(strike),
        option=option,
        bias=bias,
        expiry=expiry,
        entry=(low, high),
        stop=stop,
        targets=(t1, t2),
        spot=optional_price(fields, "Spot", PRICE),
        option_entry=premium,
        option_ltp=ltp,
        option_stop=optional_price(fields, "Option SL", OPTION_PRICE),
        option_targets=option_targets,
    )


PARSERS = {"ares_provisional": provisional}
