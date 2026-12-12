"""Local SHADOW fixtures and a durable dispatch latency benchmark."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns

from ares.config import ROOT, Policy, Settings
from ares.execution import Engine
from ares.instruments import Instruments
from ares.ledger import Ledger
from ares.market_data import Quotes
from ares.models import IST, Contract, Message, Quote, elapsed_ms
from ares.parsers import provisional
from ares.statistics import distribution

FIXTURES = ROOT / "tests/fixtures"
ENTRY = "bullish.txt"
EXIT = "closed.txt"
SECURITY = "910001"
SOURCE = -100100


def fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def message(number: int, text: str, source: int = SOURCE) -> Message:
    now = datetime.now(UTC)
    local = now.astimezone(IST)
    month = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()[local.month - 1]
    stamp = local.strftime(f"%d-{month}-%Y %H:%M:%S IST")
    text = text.replace("24-Jun-2026 13:16:11 IST", stamp).replace(
        "24-Jun-2026 15:12:42 IST", stamp
    )
    return Message(
        source,
        number,
        "new",
        "new",
        text,
        now,
        now,
        perf_counter_ns(),
        sender=source,
    )


def demo_engine(path: Path) -> Engine:
    expiry = datetime.now(IST).date() + timedelta(days=7)
    contract = Contract(SECURITY, expiry, Decimal(24050), "CE", 25, Decimal("0.05"))
    settings = Settings(
        {SOURCE: "ares_provisional"}, Policy(1, expiry, 0, "MARGIN", Decimal("2"))
    )
    return Engine(settings, Ledger(path), Instruments([contract]), Quotes(3, 100))


def seed_quote(engine: Engine) -> None:
    engine.quotes.put(
        SECURITY,
        Quote(Decimal("99.95"), Decimal("100.05"), 500, 500, perf_counter_ns()),
    )


async def replay_demo(engine: Engine) -> None:
    row = engine.ledger.one("SELECT coalesce(max(message),0) AS latest FROM messages")
    number = (row["latest"] if row else 0) + 1
    seed_quote(engine)
    engine.ingest(message(number, fixture(ENTRY).replace("#0803", f"#{number:08d}")))
    await engine.dispatch_once()
    engine.ingest(message(number + 1, fixture(EXIT).replace("#0803", f"#{number:08d}")))
    await engine.dispatch_once()


async def benchmark(path: Path, samples: int) -> dict[str, dict[str, float | int]]:
    engine = demo_engine(path)
    engine.recover()
    db = engine.ledger
    # Run bursts of four signals against one warm book. Drop fixture wall timestamps.
    entry, closed = (
        "\n".join(line for line in fixture(name).splitlines() if "Time " not in line)
        for name in (ENTRY, EXIT)
    )
    expiry = engine.settings.shadow.expiry
    today = datetime.now(IST).date()
    lookup: list[float] = []
    parsing: list[float] = []
    try:
        for first in range(1, samples + 1, 4):
            batch = range(first, min(first + 4, samples + 1))
            seed_quote(engine)
            for i in batch:
                entry_text = entry.replace("#0803", f"#{i:08d}")
                start = perf_counter_ns()
                event = provisional(entry_text)
                parsing.append(elapsed_ms(start))
                start = perf_counter_ns()
                engine.instruments.resolve(expiry, event.strike, event.option, today)
                lookup.append(elapsed_ms(start))
                assert engine.ingest(message(i * 2, entry_text)) == "entry prepared"
            for _ in batch:
                await engine.dispatch_once()
            for i in batch:
                text = closed.replace("#0803", f"#{i:08d}")
                assert engine.ingest(message(i * 2 + 1, text)) == "full exit requested"
            for _ in batch:
                await engine.dispatch_once()
        results = {
            "parser_only": distribution(parsing),
            "instrument_lookup": distribution(lookup),
        }
        for row in db.all("SELECT DISTINCT stage FROM latency"):
            stage = row["stage"]
            results[stage] = distribution(
                [
                    sample["ms"]
                    for sample in db.all(
                        "SELECT ms FROM latency WHERE stage=?", (stage,)
                    )
                ]
            )
        return results
    finally:
        db.db.close()
