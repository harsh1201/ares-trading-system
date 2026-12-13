"""Fetch and validate the official Dhan detailed instrument master."""

import argparse
from datetime import datetime
from decimal import InvalidOperation
from pathlib import Path
from tempfile import NamedTemporaryFile

import httpx

from ares.config import ROOT
from ares.instruments import Instruments
from ares.main import exclusive
from ares.models import IST

MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"


def validate(path: Path) -> Instruments:
    instruments = Instruments.load(path)
    today = datetime.now(IST).date()
    options = {
        contract.option
        for contract in instruments.by_id.values()
        if contract.expiry >= today
    }
    if options != {"CE", "PE"}:
        raise ValueError(
            "current NIFTY CE and PE contracts are required in the Dhan master"
        )
    return instruments


def refresh(target: Path) -> Instruments:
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
        partial.replace(target)
        return result
    finally:
        partial.unlink(missing_ok=True)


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
        with exclusive(ROOT / "data/instruments.lock"):
            result = validate(target) if options.verify else refresh(target)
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
