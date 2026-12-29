"""Passive market research capture with one nonblocking producer."""

import json
import os
import re
import sqlite3
from collections import defaultdict, deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from threading import Thread
from time import perf_counter_ns, sleep
from typing import BinaryIO
from uuid import uuid4

from ares.models import IST, Quote

SEGMENT_NAME = re.compile(r"capture-[0-9]{23}-[0-9a-f]{32}-[0-9]+\.jsonl")
PARTITION = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
MIB = 1024 * 1024


@dataclass(frozen=True, slots=True)
class Stamp:
    utc: datetime
    ns: int

    @classmethod
    def now(cls) -> "Stamp":
        return cls(datetime.now(UTC), perf_counter_ns())


@dataclass(frozen=True, slots=True)
class Record:
    sequence: int
    stamp: Stamp
    kind: str
    fields: dict[str, object]


class CaptureFiles:
    """Append to new segments. Only the background writer touches disk."""

    def __init__(
        self,
        root: Path,
        run: str,
        *,
        segment_bytes: int = 8 * MIB,
        total_bytes: int = 512 * MIB,
        retention_days: int = 30,
    ):
        if not 0 < segment_bytes <= total_bytes or retention_days < 1:
            raise ValueError("invalid market capture limits")
        self.root = root
        self.run = run
        self.segment_bytes = segment_bytes
        self.total_bytes = total_bytes
        self.retention_days = retention_days
        self.stream: BinaryIO | None = None
        self.date: date | None = None
        self.size = 0
        self.used = 0
        self.part = 0

    def segments(self) -> list[Path]:
        if self.root.is_symlink() or self.root.is_junction():
            raise OSError("market capture root is redirected")
        if not self.root.is_dir():
            return []
        return sorted(
            path
            for folder in self.root.iterdir()
            if PARTITION.fullmatch(folder.name)
            and folder.is_dir()
            and not folder.is_symlink()
            and not folder.is_junction()
            for path in folder.iterdir()
            if SEGMENT_NAME.fullmatch(path.name)
            and path.is_file()
            and not path.is_symlink()
        )

    def previous(self) -> tuple[dict[str, object], bool] | None:
        """Read the last complete record without altering any earlier segment."""
        files = self.segments()
        torn = False
        for segment in reversed(files):
            with segment.open("rb") as stream:
                length = segment.stat().st_size
                stream.seek(max(0, length - 65536))
                tail = stream.read()
            lines = tail.split(b"\n")
            torn |= bool(lines[-1])
            for line in reversed(lines[:-1]):
                if line:
                    try:
                        row = json.loads(line)
                    except ValueError:
                        torn = True
                        continue
                    if isinstance(row, dict):
                        return row, torn
        return None

    def close(self) -> None:
        if self.stream is not None:
            stream, self.stream = self.stream, None
            stream.close()

    def _prune(self, day: date, needed: int) -> None:
        files = [(path, path.stat().st_size) for path in self.segments()]
        self.used = sum(size for _, size in files)
        earliest = (day - timedelta(days=self.retention_days - 1)).isoformat()
        for path, size in files:
            if path.parent.name < earliest or self.used + needed > self.total_bytes:
                path.unlink()
                self.used -= size
                if path.parent.name < earliest:
                    try:
                        path.parent.rmdir()
                    except OSError:
                        pass

    def append(self, stamp: Stamp, payload: bytes) -> None:
        day = stamp.utc.astimezone(IST).date()
        today = datetime.now(IST).date()
        if day < today - timedelta(days=self.retention_days - 1):
            raise ValueError("market capture record is outside retention")
        length = len(payload)
        if length > self.segment_bytes:
            raise ValueError("market capture record exceeds segment size")
        if (
            self.stream is None
            or self.date != day
            or self.size + length > self.segment_bytes
            or self.used + length > self.total_bytes
        ):
            self.close()
            # Use the wall-clock date as well when draining an old batch.
            self._prune(max(day, today), length)
            folder = self.root / day.isoformat()
            folder.mkdir(parents=True, exist_ok=True)
            if folder.is_symlink() or folder.is_junction():
                raise OSError("market capture partition is redirected")
            self.part += 1
            clock = datetime.now(UTC).strftime("%Y%m%d%H%M%S%f") + "000"
            self.stream = (
                folder / f"capture-{clock}-{self.run}-{self.part}.jsonl"
            ).open("xb", buffering=0)
            self.date, self.size = day, 0
        if self.stream.write(payload) != length:
            raise OSError("short market capture write")
        self.size += length
        self.used += length


class MarketRecorder:
    """The collector thread only updates scope and appends references to a deque."""

    def __init__(
        self,
        root: Path,
        *,
        queue_size: int = 8192,
        segment_bytes: int = 8 * MIB,
        total_bytes: int = 512 * MIB,
        retention_days: int = 30,
        retry_seconds: float = 1.0,
    ):
        if queue_size < 1:
            raise ValueError("invalid market capture queue size")
        self.run = uuid4().hex
        self.files = CaptureFiles(
            root,
            self.run,
            segment_bytes=segment_bytes,
            total_bytes=total_bytes,
            retention_days=retention_days,
        )
        self.capacity = queue_size
        self.retry_seconds = retry_seconds
        self.queue: deque[Record] = deque()
        self.owned: dict[str, tuple[str, ...]] = {}
        self.first: dict[str, Stamp] = {}
        self.last: dict[str, Stamp] = {}
        self.sequence = 0
        self.stopping = False
        self.failed = False
        self.index: str | None = None
        self.disconnected_at: Stamp | None = None
        self.fresh_ns = 3_000_000_000
        self.started = Stamp.now()
        self.worker = Thread(
            target=self._write, name="ares-market-recorder", daemon=True
        )
        self.worker.start()

    def _offer(self, stamp: Stamp, kind: str, **fields: object) -> None:
        if self.stopping or self.failed:
            return
        self.sequence += 1
        # One producer, and the consumer only removes. No mutex or wait on this path.
        if len(self.queue) < self.capacity:
            self.queue.append(Record(self.sequence, stamp, kind, fields))

    def stop(self) -> None:
        if not self.stopping:
            stamp = Stamp.now()
            for key in self.first:
                self._missing(key, stamp)
            self.stopping = True

    def _scope(self, security: str, ids: tuple[str, ...], stamp: Stamp) -> None:
        if ids:
            self.owned[security] = ids
            self.first.setdefault(security, stamp)
        else:
            self._missing(security, stamp)
            self.owned.pop(security)
            self.first.pop(security, None)
            self.last.pop(security, None)
        self._offer(stamp, "scope", security_id=security, trade_ids=ids)

    def entry(self, security: str, trade: str, order: str, observed_ns: int) -> None:
        stamp = Stamp(datetime.now(UTC), observed_ns)
        ids = self.owned.get(security, ())
        if trade not in ids:
            self._scope(security, (*ids, trade), stamp)
        self._offer(
            stamp, "entry_intent", security_id=security, trade_id=trade, order_id=order
        )

    def sync(self, rows: Iterable[sqlite3.Row]) -> None:
        projected: dict[str, list[str]] = defaultdict(list)
        for row in rows:
            if row["live_trade"] is not None:
                projected[row["security"]].append(row["live_trade"])
        stamp = Stamp.now()
        for security in self.owned.keys() - projected.keys():
            self._scope(security, (), stamp)
        for security, trades in projected.items():
            ids = tuple(sorted(trades))
            if ids != self.owned.get(security):
                self._scope(security, ids, stamp)

    def connected(self, index: str | None, quote_age: float) -> None:
        stamp = Stamp.now()
        self.fresh_ns = int(quote_age * 1_000_000_000)
        if self.disconnected_at is not None:
            self._interval("feed_gap", self.disconnected_at, stamp)
        self.disconnected_at = None
        self.index = index
        if index is not None:
            self.first.setdefault(index, stamp)
        self._offer(stamp, "feed_connected", nifty_security_id=index)

    def disconnected(self) -> None:
        if self.disconnected_at is not None:
            return
        stamp = Stamp.now()
        self.disconnected_at = stamp
        for security in self.owned:
            self._missing(security, stamp)
            self.last.pop(security, None)
            self.first[security] = stamp
        if self.index is not None:
            self._missing(self.index, stamp)
            self.first.pop(self.index, None)
            self.last.pop(self.index, None)
            self.index = None
        self._offer(stamp, "feed_disconnected")

    def _interval(self, kind: str, start: Stamp, end: Stamp, **fields: object) -> None:
        self._offer(
            end,
            kind,
            from_utc=start.utc.isoformat(),
            from_monotonic_ns=start.ns,
            **fields,
        )

    def _missing(self, security: str, end: Stamp) -> None:
        last = self.last.get(security)
        start = self.first.get(security)
        if last is not None:
            if end.ns - last.ns <= self.fresh_ns:
                return
            start = Stamp(
                last.utc + timedelta(microseconds=self.fresh_ns / 1000),
                last.ns + self.fresh_ns,
            )
        if start is not None and end.ns > start.ns:
            self._interval("missing_quote", start, end, security_id=security)

    def quote(self, security: str, now: datetime, quote: Quote, usable: bool) -> None:
        if security not in self.owned:
            return
        stamp = Stamp(now, quote.received_ns)
        if not usable:
            if security in self.last:
                self._missing(security, stamp)
                self.last.pop(security)
                self.first[security] = stamp
                self._offer(stamp, "book_unusable", security_id=security)
            return
        self._missing(security, stamp)
        self.last[security] = stamp
        self._offer(
            stamp,
            "option_book",
            security_id=security,
            trade_ids=self.owned[security],
            bid=quote.bid,
            ask=quote.ask,
            bid_qty=quote.bid_qty,
            ask_qty=quote.ask_qty,
            ltp=quote.ltp,
        )

    def jitu_quote(
        self,
        segment: str,
        security: str,
        now: datetime,
        q: Quote,
        trade_time: int | None,
        usable: bool,
    ) -> None:
        capture(
            lambda: self._offer(
                Stamp(now, q.received_ns),
                "jitu_quote",
                segment=segment,
                security_id=security,
                exchange_epoch=trade_time,
                ltp=q.ltp,
                bid=q.bid,
                ask=q.ask,
                bid_qty=q.bid_qty,
                ask_qty=q.ask_qty,
                usable=usable,
            ),
            self,
        )

    def jitu_bar(
        self,
        root: int,
        now: datetime,
        start: int,
        first: int,
        last: int,
        opening: Decimal,
        low: Decimal,
        close: Decimal,
        continuous: bool,
        entry: bool,
        accepted: bool,
    ) -> None:
        capture(
            lambda: self._offer(
                Stamp(now, perf_counter_ns()),
                "jitu_bar",
                root=root,
                start=start,
                first=first,
                last=last,
                opening=opening,
                low=low,
                close=close,
                continuous=continuous,
                entry=entry,
                accepted=accepted,
            ),
            self,
        )

    def ticker(
        self,
        security: str,
        now: datetime,
        spot: Decimal,
        exchange_s: int,
        received_ns: int,
    ) -> None:
        stamp = Stamp(now, received_ns)
        self._missing(security, stamp)
        self.last[security] = stamp
        self._offer(
            stamp,
            "nifty_tick",
            security_id=security,
            ltp=spot,
            exchange_time_s=exchange_s,
        )

    def _emit(self, stamp: Stamp, kind: str, fields: dict[str, object]) -> None:
        row = {
            "kind": kind,
            "run": self.run,
            "at_utc": stamp.utc.isoformat(),
            "monotonic_ns": stamp.ns,
            **fields,
        }
        payload = (json.dumps(row, default=str, separators=(",", ":")) + "\n").encode()
        self.files.append(stamp, payload)

    def _write(self) -> None:
        seq = 0
        failed_writes = 0
        last = self.started
        started = False

        def report_drops(next_sequence: int, at: Stamp) -> None:
            nonlocal seq, failed_writes
            if next_sequence > seq + 1:
                self._emit(
                    at,
                    "recorder_drop",
                    {
                        "first_sequence": seq + 1,
                        "last_sequence": next_sequence - 1,
                        "count": next_sequence - seq - 1,
                        "storage_failures": failed_writes,
                        "from_utc": last.utc.isoformat(),
                        "from_monotonic_ns": last.ns,
                    },
                )
                seq = next_sequence - 1
                failed_writes = 0

        try:
            while self.queue or not self.stopping:
                try:
                    if not started:
                        previous = self.files.previous()
                        if previous is not None and previous[0].get("run") != self.run:
                            row, torn = previous
                            self._emit(
                                self.started,
                                "restart_gap",
                                {
                                    "previous_run": row.get("run"),
                                    "from_utc": row.get("at_utc"),
                                    "torn_tail": torn,
                                    "previous_clean": row.get("kind") == "run_end"
                                    and not torn,
                                },
                            )
                        self._emit(
                            self.started, "run_start", {"schema": 1, "pid": os.getpid()}
                        )
                        started = True
                    try:
                        record = self.queue.popleft()
                    except IndexError:
                        sleep(0.025)
                        continue
                    try:
                        report_drops(record.sequence, record.stamp)
                        self._emit(
                            record.stamp,
                            record.kind,
                            {"sequence": record.sequence, **record.fields},
                        )
                    except (OSError, ValueError):
                        failed_writes += 1
                        raise
                    seq, last = record.sequence, record.stamp
                except (OSError, ValueError):
                    self.files.close()
                    if self.stopping:
                        return
                    sleep(self.retry_seconds)
            if started:
                ended = Stamp.now()
                report_drops(self.sequence + 1, ended)
                self._emit(ended, "run_end", {})
        except Exception:
            # Stop accepting data if this independent writer cannot recover.
            self.failed = True
        finally:
            try:
                self.files.close()
            except OSError:
                pass


def capture(action: Callable[[], None], recorder: MarketRecorder) -> None:
    """Suppress faults in optional producer-side instrumentation."""
    if not recorder.failed:
        try:
            action()
        except Exception:
            recorder.failed = True
            recorder.stopping = True
