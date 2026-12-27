"""Startup-only Dhan detailed CSV index."""

import csv
from collections.abc import Callable
from datetime import date
from decimal import Decimal
from pathlib import Path

from ares.models import Contract


class Instruments:
    def __init__(self, contracts: list[Contract]):
        self.by_contract: dict[tuple[date, Decimal, str], Contract] = {}
        self.by_id: dict[str, Contract] = {}
        for contract in contracts:
            key = (contract.expiry, contract.strike, contract.option)
            if key in self.by_contract or contract.security_id in self.by_id:
                raise ValueError("instrument master contains duplicate NIFTY contract")
            if (
                not contract.security_id.isascii()
                or not contract.security_id.isdigit()
                or contract.lot <= 0
                or not contract.tick.is_finite()
                or contract.tick <= 0
                or not contract.strike.is_finite()
                or contract.strike <= 0
                or contract.option not in {"CE", "PE"}
            ):
                raise ValueError("invalid NIFTY contract metadata")
            self.by_contract[key] = contract
            self.by_id[contract.security_id] = contract

    @classmethod
    def load(
        cls,
        path: Path,
        *,
        default_nifty_lot_size: int | None = None,
        sensex: bool = False,
    ) -> "Instruments":
        contracts = []
        with path.open(encoding="utf-8-sig", newline="") as stream:
            rows = csv.DictReader(stream)
            required = {
                "EXCH_ID",
                "SEGMENT",
                "INSTRUMENT",
                "UNDERLYING_SYMBOL",
                "SM_EXPIRY_DATE",
                "SECURITY_ID",
                "STRIKE_PRICE",
                "OPTION_TYPE",
                "LOT_SIZE",
                "TICK_SIZE",
            }
            if not required.issubset(rows.fieldnames or []):
                raise ValueError("Dhan detailed instrument master columns are missing")
            for row in rows:
                if (
                    row["EXCH_ID"],
                    row["SEGMENT"],
                    row["INSTRUMENT"],
                    row["UNDERLYING_SYMBOL"],
                ) != (
                    ("BSE", "D", "OPTIDX", "SENSEX")
                    if sensex
                    else ("NSE", "D", "OPTIDX", "NIFTY")
                ):
                    continue
                if any(row[key] is None for key in required):
                    raise ValueError("incomplete NIFTY contract metadata")
                raw_expiry = (
                    row["SM_EXPIRY_DATE"].strip().partition(" ")[0].split("T")[0]
                )
                raw_lot = row["LOT_SIZE"].strip()
                lot = Decimal(raw_lot or str(default_nifty_lot_size or 0))
                if not lot.is_finite() or lot != lot.to_integral_value() or lot <= 0:
                    raise ValueError("invalid NIFTY lot size")
                contracts.append(
                    Contract(
                        row["SECURITY_ID"],
                        date.fromisoformat(raw_expiry),
                        Decimal(row["STRIKE_PRICE"]),
                        row["OPTION_TYPE"],
                        int(lot),
                        Decimal(row["TICK_SIZE"]) / 100,  # Dhan quotes ticks in paise.
                    )
                )
        if not contracts:
            raise ValueError("instrument master contains no NIFTY contracts")
        return cls(contracts)

    def resolve(
        self,
        expiry: date | None,
        strike: Decimal | None,
        option: str | None,
        today: date,
    ) -> Contract | None:
        if expiry is None or expiry < today or strike is None or option is None:
            return None
        return self.by_contract.get((expiry, strike, option))

    def nearest_expiry(
        self, today: date, is_session: Callable[[date], bool]
    ) -> date | None:
        """Keep expiry-day contracts eligible until the session cutoff."""
        sides: dict[date, set[str]] = {}
        for contract in self.by_id.values():
            if contract.expiry >= today:
                sides.setdefault(contract.expiry, set()).add(contract.option)
        return min(
            (
                expiry
                for expiry, options in sides.items()
                if len(options) == 2 and is_session(expiry)
            ),
            default=None,
        )
