"""Reproduce a specific failure or the complete set of recordings."""

import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

from .ledger import MODES, POINTS
from .replay import matrix, reference, replay


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path, help="JSON array of deliveries in offset order")
    parser.add_argument("--mode", choices=MODES)
    parser.add_argument("--point", choices=POINTS)
    parser.add_argument("--offset", type=int)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--matrix", action="store_true", help="emit all crash scenarios")
    action.add_argument("--check", type=Path, metavar="REPORT", help="verify a recorded matrix")
    args = parser.parse_args()
    try:
        events = json.loads(args.log.read_text(encoding="utf-8"))
        if args.matrix or args.check:
            if any(value is not None for value in (args.point, args.offset, args.mode)):
                parser.error("select one crash or the complete matrix")
            report = matrix(events)
            if args.check:
                if report != json.loads(args.check.read_text(encoding="utf-8")):
                    sys.exit("the recorded matrix differs from the replay")
                print(f"Verified {len(report['runs'])} worker crashes and restarts.")
                return
        else:
            offset = args.offset if args.offset is not None else 0
            expected = reference(events)
            report = replay(events, args.mode or "atomic", offset, args.point or "after_write")
            report["expected"] = expected
            report["matches"] = report["recovered"] == expected
        print(json.dumps(report, indent=2))
        if report.get("matches") is False:
            sys.exit(1)
    except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.TimeoutExpired) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
