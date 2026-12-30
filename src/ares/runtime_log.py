"""Bounded private runtime evidence from the existing execution process."""

import json
import logging
import os
import subprocess
from functools import cache
from logging.handlers import TimedRotatingFileHandler

from ares.config import ROOT
from ares.ledger import utc

LOGGER = logging.getLogger("ares.lifecycle")
LOGGER.propagate = False


@cache
def runtime_identity() -> dict[str, str | int]:
    revision = "unavailable"
    try:
        result = subprocess.run(
            ["git", "-c", f"safe.directory={ROOT.as_posix()}", "rev-parse", "HEAD"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=2,
            check=True,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        revision = result.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return {"revision": revision, "pid": os.getpid(), "started": utc()}


def configure() -> None:
    directory = ROOT / "logs"
    directory.mkdir(exist_ok=True)
    LOGGER.addHandler(
        TimedRotatingFileHandler(
            directory / "execution.jsonl",
            when="midnight",
            utc=True,  # 05:30 IST, before the next scheduled start.
            backupCount=3,
            encoding="utf-8",
            delay=True,
        )
    )
    LOGGER.setLevel(logging.INFO)


def lifecycle(event: str, level: int = logging.INFO, **fields: object) -> None:
    if LOGGER.handlers:
        LOGGER.log(
            level,
            json.dumps(
                {
                    "at": utc(),
                    "level": logging.getLevelName(level),
                    "event": event,
                    **runtime_identity(),
                    **fields,
                },
                default=str,
            ),
        )
