"""Verified NSE F&O sessions used to admit new native LIVE orders."""

import json
from dataclasses import replace
from datetime import date, datetime, time, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

import httpx

from ares.config import ROOT, Settings
from ares.instruments import Instruments
from ares.models import IST

# NSE/FAOP/71777 and the official F&O holiday master, verified 21 December 2026.
HOLIDAYS = {
    2026: frozenset(
        date.fromisoformat(f"2026-{month_day}")
        for month_day in (
            "01-15",
            "01-26",
            "02-15",
            "03-03",
            "03-21",
            "03-26",
            "03-31",
            "04-03",
            "04-14",
            "05-01",
            "05-28",
            "06-26",
            "08-15",
            "09-14",
            "10-02",
            "10-20",
            "11-08",
            "11-10",
            "11-24",
            "12-25",
        )
    ),
}
# NSE/FAOP/76940: F&O continuous trading 14:20–15:40 IST.
SPECIAL_OPENS = {date(2026, 11, 8): time(14, 20)}
NSE_HOLIDAY_URL = "https://www.nseindia.in/api/holiday-master"


def calendar_path(year: int) -> Path:
    return ROOT / "data" / f"nse-fo-calendar-{year}.json"


def complete_year(dates: frozenset[date], year: int) -> bool:
    return (
        len(dates) >= 10
        and all(day.year == year for day in dates)
        and min(dates) <= date(year, 3, 31)
        and max(dates) >= date(year, 10, 1)
    )


def holidays_for(year: int) -> frozenset[date] | None:
    if year in HOLIDAYS:
        return HOLIDAYS[year]
    try:
        stored = json.loads(calendar_path(year).read_text(encoding="utf-8"))
        if stored["source"] == NSE_HOLIDAY_URL:
            dates = frozenset(date.fromisoformat(d) for d in stored["holidays"])
            if complete_year(dates, year):
                return dates
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None


def refresh_calendar(now: datetime) -> None:
    """Load the next published annual F&O calendar without extrapolating it."""
    year = now.year
    if holidays_for(year) is not None:
        return
    target = calendar_path(year)
    try:
        cached = json.loads(target.read_text(encoding="utf-8"))
        age = now - datetime.fromisoformat(cached["checked_at"])
        if timedelta(0) <= age < timedelta(minutes=5):
            return
    except (OSError, ValueError, KeyError, TypeError):
        pass
    dates: frozenset[date] = frozenset()
    try:
        response = httpx.get(
            NSE_HOLIDAY_URL,
            params={"type": "trading", "year": year},
            headers={
                "User-Agent": "Mozilla/5.0",
                "Accept": "application/json",
                "Referer": "https://www.nseindia.in/",
            },
            timeout=5,
            follow_redirects=False,
        )
        response.raise_for_status()
        candidate = frozenset(
            datetime.strptime(row["tradingDate"], "%d-%b-%Y").date()
            for row in response.json()["FO"]
        )
        if complete_year(candidate, year):
            dates = candidate
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        pass
    target.parent.mkdir(exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=target.parent, delete=False
    ) as stream:
        temporary = Path(stream.name)
        json.dump(
            {
                "source": NSE_HOLIDAY_URL,
                "checked_at": now.isoformat(),
                "holidays": sorted(day.isoformat() for day in dates),
            },
            stream,
        )
    try:
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)


def trading_open(day: date) -> time | None:
    if day in SPECIAL_OPENS:
        return SPECIAL_OPENS[day]
    holidays = holidays_for(day.year)
    if holidays is None or day.weekday() >= 5 or day in holidays:
        return None
    return time(9, 15)


def resolve_session(
    settings: Settings, instruments: Instruments, day: date
) -> Settings:
    """Bind the standing authorization to verified instruments and one exchange session."""
    policy = settings.live
    if not settings.native_unattended or not policy:
        return settings
    opening = trading_open(day)
    expiry = instruments.nearest_expiry(
        day,
        lambda expiry: holidays_for(expiry.year) is None
        or trading_open(expiry) is not None,
    )
    if opening is None or expiry is None:
        return settings
    assert policy.session_start and policy.session_end and policy.entry_cutoff
    start = max(opening, policy.session_start)
    if start >= min(policy.session_end, policy.entry_cutoff):
        return settings
    return replace(
        settings,
        live=replace(policy, session_day=day, expiry=expiry, session_start=start),
    )


if __name__ == "__main__":
    now = datetime.now(IST)
    day = now.date()
    if time(8, 30) <= now.time() < time(15, 35):
        refresh_calendar(now)
    print(
        "open"
        if trading_open(day) is not None
        else "closed"
        if holidays_for(day.year) is not None
        else "unverified"
    )
