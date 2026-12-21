"""Run the ARES scheduler action without allocating a Windows console."""

import argparse
import subprocess
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryFile


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("shell", type=Path)
    parser.add_argument(
        "action", choices=("dashboard-start", "recover", "market-start", "monday-start")
    )
    parser.add_argument("--native", action="store_true")
    parser.add_argument("--session-managed", action="store_true")
    args = parser.parse_args()
    script = Path(__file__).resolve().with_name("connected.ps1")
    command = [str(args.shell), "-NoProfile", "-NonInteractive"]
    if args.action != "dashboard-start":
        command += ["-ExecutionPolicy", "Bypass"]
    command += ["-File", str(script), "-Action", args.action]
    if args.native:
        command.append("-Native")
    if args.session_managed:
        command.append("-SessionManaged")
    logs = script.parent.parent / "logs"
    logs.mkdir(exist_ok=True)
    marker = None
    if args.action in {"market-start", "monday-start"}:
        marker = logs / "scheduled-startup-state.log"
        marker.write_text(
            f"{datetime.now().astimezone().isoformat()} {args.action} started\n",
            encoding="utf-8",
        )
    try:
        # A detached collector or dashboard can retain its launcher's output handle.
        # A file lets the task return when PowerShell exits without waiting for pipe EOF.
        with TemporaryFile(dir=logs) as console:
            result = subprocess.run(
                command,
                cwd=script.parent.parent,
                stdin=subprocess.DEVNULL,
                stdout=console,
                stderr=subprocess.STDOUT,
                creationflags=subprocess.CREATE_NO_WINDOW,
                check=False,
            )
            code = result.returncode
            output = ""
            if code:
                console.seek(0)
                output = console.read().decode(errors="replace")
    except OSError as exc:
        code, output = 1, f"Unable to start ARES PowerShell ({exc.winerror})."
    if marker:
        with marker.open("a", encoding="utf-8") as evidence:
            evidence.write(
                f"{datetime.now().astimezone().isoformat()} {args.action} returned {code}\n"
            )
    if code:
        log = logs / f"scheduled-{args.action}.err.log"
        log.write_text(
            f"{datetime.now().astimezone().isoformat()} ({code})\n{output}",
            encoding="utf-8",
        )
    return code


if __name__ == "__main__":
    raise SystemExit(main())
