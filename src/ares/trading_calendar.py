"""Verified NSE F&O sessions used to admit new native LIVE orders."""

import json
from dataclasses import dataclass, replace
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
CALENDAR_REFRESH_INTERVAL = timedelta(hours=1)
CALENDAR_RETRY_INTERVAL = timedelta(minutes=5)
CALENDAR_MAX_AGE = timedelta(hours=24)
BUNDLED_VERIFIED_AT = datetime(2026, 12, 21, 20, tzinfo=IST)


@dataclass(frozen=True)
class Calendar:
    holidays: frozenset[date] | None = None
    verified_at: datetime | None = None
    checked_at: datetime | None = None


def calendar_path(year: int) -> Path:
    return ROOT / "data" / f"nse-fo-calendar-{year}.json"


def complete_year(dates: frozenset[date], year: int) -> bool:
    return (
        len(dates) >= 10
        and all(day.year == year for day in dates)
        and min(dates) <= date(year, 3, 31)
        and max(dates) >= date(year, 10, 1)
    )


def load_calendar(year: int) -> Calendar:
    calendar = Calendar(
        HOLIDAYS.get(year), BUNDLED_VERIFIED_AT if year in HOLIDAYS else None
    )
    try:
        stored = json.loads(calendar_path(year).read_text(encoding="utf-8"))
        if stored["source"] == NSE_HOLIDAY_URL:
            checked = datetime.fromisoformat(stored["checked_at"])
            raw_verified = stored.get("verified_at", stored["checked_at"])
            verified = datetime.fromisoformat(raw_verified) if raw_verified else None
            dates = frozenset(date.fromisoformat(d) for d in stored["holidays"])
            if checked.utcoffset() is None:
                return calendar
            if (
                verified is not None
                and verified.utcoffset() is not None
                and verified <= checked
                and (calendar.verified_at is None or verified >= calendar.verified_at)
                and complete_year(dates, year)
            ):
                return Calendar(dates, verified, checked)
            return replace(calendar, checked_at=checked)
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return calendar


def holidays_for(year: int, *, now: datetime | None = None) -> frozenset[date] | None:
    calendar = load_calendar(year)
    if now is None or (
        calendar.verified_at is not None
        and timedelta(0) <= now - calendar.verified_at < CALENDAR_MAX_AGE
    ):
        return calendar.holidays
    return None


def refresh_calendar(now: datetime) -> None:
    """Revalidate the current annual list and retain the last verified response."""
    year = now.year
    calendar = load_calendar(year)
    interval = (
        CALENDAR_REFRESH_INTERVAL
        if calendar.checked_at == calendar.verified_at
        else CALENDAR_RETRY_INTERVAL
    )
    if (
        calendar.checked_at is not None
        and timedelta(0) <= now - calendar.checked_at < interval
    ):
        return
    target = calendar_path(year)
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
            calendar = Calendar(candidate, now, now)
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
                "verified_at": calendar.verified_at.isoformat()
                if calendar.verified_at
                else None,
                "holidays": sorted(day.isoformat() for day in calendar.holidays or ()),
            },
            stream,
        )
    try:
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)


def trading_open(day: date, *, now: datetime | None = None) -> time | None:
    holidays = holidays_for(day.year, now=now)
    if holidays is None:
        return None
    if day in SPECIAL_OPENS:
        return SPECIAL_OPENS[day]
    if day.weekday() >= 5 or day in holidays:
        return None
    return time(9, 15)


def expiry_eligible(expiry: date, day: date, *, now: datetime | None = None) -> bool:
    if expiry.year > day.year and holidays_for(expiry.year) is None:
        # The broker master can list a next-year expiry before the annual calendar is published.
        return expiry.weekday() < 5
    return trading_open(expiry, now=now) is not None


def eligible_expiry(
    instruments: Instruments, day: date, *, now: datetime | None = None
) -> date | None:
    if holidays_for(day.year, now=now) is None:
        return None
    return instruments.nearest_expiry(
        day, lambda expiry: expiry_eligible(expiry, day, now=now)
    )


def resolve_session(
    settings: Settings,
    instruments: Instruments,
    day: date,
    *,
    now: datetime | None = None,
) -> Settings:
    """Bind the standing authorization to verified instruments and one exchange session."""
    policy = settings.live
    if not settings.native_unattended or not policy:
        return settings
    opening = trading_open(day, now=now)
    expiry = eligible_expiry(instruments, day, now=now) if opening else None
    if opening is None or expiry is None:
        return replace(settings, live=replace(policy, session_day=None, expiry=None))
    assert policy.session_start and policy.session_end and policy.entry_cutoff
    start = max(opening, policy.session_start)
    if start >= min(policy.session_end, policy.entry_cutoff):
        return replace(settings, live=replace(policy, session_day=None, expiry=None))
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
        if trading_open(day, now=now) is not None
        else "closed"
        if holidays_for(day.year, now=now) is not None
        else "unverified"
    )
