"""Fetch and validate the official Dhan detailed instrument master."""

import argparse
import asyncio
from collections.abc import Callable
from datetime import datetime
from decimal import InvalidOperation
from pathlib import Path
from tempfile import NamedTemporaryFile

import httpx

from ares.config import ROOT
from ares.instruments import Instruments
from ares.locks import exclusive
from ares.models import IST
from ares.session import session_state
from ares.trading_calendar import eligible_expiry

MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"


def validate(path: Path) -> Instruments:
    instruments = Instruments.load(path)
    now = datetime.now(IST)
    if eligible_expiry(instruments, now.date(), now=now) is None:
        raise ValueError(
            "current NIFTY CE and PE contracts are required in the Dhan master"
        )
    return instruments


def refresh(
    target: Path, *, before_replace: Callable[[], bool] | None = None
) -> Instruments:
    with NamedTemporaryFile(
        dir=target.parent, prefix="dhan-refresh-", suffix=".csv", delete=False
    ) as file:
        partial = Path(file.name)
        try:
            with httpx.stream(
                "GET", MASTER_URL, timeout=35, follow_redirects=False
            ) as response:
                response.raise_for_status()
                for chunk in response.iter_bytes():
                    file.write(chunk)
        except BaseException:
            file.close()
            partial.unlink(missing_ok=True)
            raise
    try:
        result = validate(partial)
        if before_replace is not None and not before_replace():
            raise RuntimeError("ARES must reconcile flat before replacing its master")
        partial.replace(target)
        return result
    finally:
        partial.unlink(missing_ok=True)


def refresh_while_flat(target: Path) -> Instruments:
    # The collector takes this lock around durable LIVE admission. Any earlier
    # BUY has a ledger intent and fences replacement until it is resolved.
    with exclusive(target.with_suffix(".lock")):
        return refresh(
            target,
            before_replace=lambda: not (ROOT / "data/ares-native.sqlite3").exists()
            or all(asyncio.run(session_state("native")).values()),
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Validate the existing master without a download",
    )
    options = parser.parse_args()
    target = ROOT / "data/instruments.csv"
    try:
        result = validate(target) if options.verify else refresh_while_flat(target)
    except (
        httpx.HTTPError,
        OSError,
        RuntimeError,
        InvalidOperation,
        ValueError,
    ) as exc:
        parser.exit(
            1, f"Dhan master preparation failed ({type(exc).__name__}): {exc}\n"
        )
    print(f"Dhan master indexed {len(result.by_id):,} NIFTY options")


if __name__ == "__main__":
    main()
