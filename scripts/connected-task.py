"""Run the ARES scheduler action without allocating a Windows console."""

import argparse
import subprocess
from datetime import datetime
from pathlib import Path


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
    marker = None
    if args.action in {"market-start", "monday-start"}:
        marker = script.parent.parent / "logs" / "scheduled-startup-state.log"
        marker.parent.mkdir(exist_ok=True)
        marker.write_text(
            f"{datetime.now().astimezone().isoformat()} {args.action} started\n",
            encoding="utf-8",
        )
    try:
        result = subprocess.run(
            command,
            cwd=script.parent.parent,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            creationflags=subprocess.CREATE_NO_WINDOW,
            check=False,
        )
        code, output = result.returncode, result.stdout.decode(errors="replace")
    except OSError as exc:
        code, output = 1, f"Unable to start ARES PowerShell ({exc.winerror})."
    if marker:
        with marker.open("a", encoding="utf-8") as evidence:
            evidence.write(
                f"{datetime.now().astimezone().isoformat()} {args.action} returned {code}\n"
            )
    if code:
        log = script.parent.parent / "logs" / f"scheduled-{args.action}.err.log"
        log.parent.mkdir(exist_ok=True)
        log.write_text(
            f"{datetime.now().astimezone().isoformat()} ({code})\n{output}",
            encoding="utf-8",
        )
    return code


if __name__ == "__main__":
    raise SystemExit(main())
