"""Compare naive and idempotent delivery across two independent SQLite stores."""

import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

from ._store import MODES
from .lab import SCENARIOS, matrix, replay


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--check", type=Path, metavar="REPORT", help="reproduce the full report")
    selection.add_argument("--scenario", choices=SCENARIOS, help="show one pair of trials")
    args = parser.parse_args()
    try:
        if args.scenario:
            print(json.dumps([replay(mode, args.scenario) for mode in MODES], indent=2))
            return
        report = matrix()
        if args.check:
            stored = json.loads(args.check.read_text(encoding="utf-8"))
            if json.dumps(stored, sort_keys=True) != json.dumps(report, sort_keys=True):
                sys.exit("Stored outbox evidence differs from the replay")
            runs = report["runs"]
            crashes = sum(len(r["crashes"]) for r in runs)
            print(f"Verified {len(runs)} trials with {crashes} process interruptions.")
        else:
            print(json.dumps(report, indent=2))
    except (OSError, ValueError, sqlite3.Error, RuntimeError, subprocess.TimeoutExpired) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
