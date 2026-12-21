"""Join one market capture partition to native ledger identifiers offline."""

import argparse
import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import date
from pathlib import Path

from ares.config import PRIVATE, ROOT
from ares.ledger import connect_db
from ares.market_recorder import SEGMENT_NAME


def records(folder: Path) -> Iterator[dict[str, object]]:
    for path in sorted(folder.iterdir()):
        if (
            path.is_symlink()
            or not path.is_file()
            or not SEGMENT_NAME.fullmatch(path.name)
        ):
            continue
        with path.open("rb") as stream:
            offset = 0
            for line in stream:
                try:
                    row = json.loads(line) if line.endswith(b"\n") else None
                except ValueError:
                    row = None
                yield (
                    row
                    if isinstance(row, dict)
                    else {
                        "kind": "capture_corruption",
                        "segment": path.name,
                        "offset": offset,
                    }
                )
                offset += len(line)


def trade_link(db: sqlite3.Connection, key: str) -> dict[str, object]:
    trade = db.execute(
        """SELECT id AS trade_id,source,message,signal,security,day
           FROM trades WHERE id=? AND mode='LIVE'""",
        (key,),
    ).fetchone()
    if trade is None:
        return {"kind": "unmatched_trade", "trade_id": key}
    orders = [
        dict(row)
        for row in db.execute(
            """SELECT id AS order_id,side,sent_at
               FROM orders WHERE trade=? ORDER BY created_at,id""",
            (key,),
        )
    ]
    fills = [
        dict(row)
        for row in db.execute(
            """SELECT f.order_id,f.fill_id,f.quantity,f.price,f.observed_at,e.exchange_at
               FROM orders o JOIN fills f ON f.order_id=o.id
               LEFT JOIN fill_exchange_times e ON e.order_id=f.order_id AND e.fill_id=f.fill_id
               WHERE o.trade=? ORDER BY f.observed_at,f.fill_id""",
            (key,),
        )
    ]
    return {"kind": "trade_link", **dict(trade), "orders": orders, "fills": fills}


def join(folder: Path, ledger: Path) -> Iterator[dict[str, object]]:
    seen: set[str] = set()
    with closing(connect_db(ledger, read_only=True)) as db:
        db.execute("BEGIN")
        for row in records(folder):
            ids = row.get("trade_ids", [row.get("trade_id")])
            if isinstance(ids, list):
                for key in ids:
                    if isinstance(key, str) and key not in seen:
                        yield trade_link(db, key)
                        seen.add(key)
            yield row


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=date.fromisoformat)
    parser.add_argument("--capture", type=Path, default=PRIVATE / "market-capture")
    parser.add_argument(
        "--ledger", type=Path, default=ROOT / "data/ares-native.sqlite3"
    )
    args = parser.parse_args()
    folder = args.capture / args.session.isoformat()
    if not folder.is_dir():
        parser.error(f"no capture partition for {args.session}")
    for row in join(folder, args.ledger):
        print(json.dumps(row, separators=(",", ":")))


if __name__ == "__main__":
    main()
