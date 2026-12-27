"""Compare restart rules on identical snapshots of one interrupted tool call."""

import argparse
import json
import multiprocessing
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from ._store import CRASH, SINK, TARGET, _receive, connect
from .lab import PAYMENTS

PAYMENT = PAYMENTS[TARGET]
SCENARIOS = {
    "after_progress": ("after_progress", True),
    "after_posting": ("after_sink_commit", True),
    "completed_null": ("after_completion", False),
    "completed_value": ("after_completion", True),
}
RULES = ("any_event", "non_null_output", "completion_record")
JOURNAL = """
CREATE TABLE events (
    seq INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK(kind IN ('progress', 'completed')),
    output TEXT,
    CHECK(kind = 'completed' OR output IS NULL)
) STRICT;
"""


def _invoke(log, ledger, returns_receipt, cut=None):
    with log:
        log.execute("INSERT INTO events(kind) VALUES ('progress')")
    if cut == "after_progress":
        os._exit(CRASH)

    # The existing receiver deduplicates a retry after a lost acknowledgement.
    if _receive(ledger, TARGET, PAYMENT, "idempotent", cut) != "accepted":
        raise RuntimeError("Payment conflicts with an existing receipt")
    output = PAYMENT.event_id if returns_receipt else None
    with log:
        log.execute("INSERT INTO events(kind, output) VALUES ('completed', ?)", (output,))
    if cut == "after_completion":
        os._exit(CRASH)
    return output


def _interrupt(directory, scenario):
    cut, returns_receipt = SCENARIOS[scenario]
    with connect(directory / "events.db") as log, connect(directory / "ledger.db") as ledger:
        log.executescript(JOURNAL)
        ledger.executescript(SINK)
        _invoke(log, ledger, returns_receipt, cut)


def _recover(log, ledger, rule, returns_receipt):
    last = log.execute("SELECT kind, output FROM events ORDER BY seq DESC LIMIT 1").fetchone()
    if rule not in RULES:
        raise ValueError(f"Unknown restart rule: {rule}")
    if last is not None:
        kind, saved = last
        if (
            rule == "any_event"
            or (rule == "non_null_output" and saved is not None)
            or (rule == "completion_record" and kind == "completed")
        ):
            return saved
    return _invoke(log, ledger, returns_receipt)


def _observe(log, ledger):
    rows = log.execute("SELECT kind, output FROM events ORDER BY seq").fetchall()
    postings = ledger.execute(
        "SELECT event_id, account, cents FROM postings ORDER BY entry"
    ).fetchall()
    duplicates = ledger.execute(
        "SELECT count(*) FROM refusals WHERE reason = 'duplicate'"
    ).fetchone()[0]
    return {
        "events": [list(row) for row in rows],
        "postings": [list(row) for row in postings],
        "duplicate_requests": duplicates,
    }


def replay(scenario):
    """Crash once, then branch the saved state before trying each rule."""
    _, returns_receipt = SCENARIOS[scenario]
    with TemporaryDirectory() as tmp:
        directory = Path(tmp)
        child = multiprocessing.get_context("spawn").Process(
            target=_interrupt, args=(directory, scenario)
        )
        child.start()
        child.join(timeout=15)
        if child.is_alive():
            child.kill()
            child.join()
            raise TimeoutError("Worker failed to reach the interruption point")
        if child.exitcode != CRASH:
            raise RuntimeError(f"Expected worker exit {CRASH}, got {child.exitcode}")

        results = {}
        with connect(directory / "events.db") as log, connect(directory / "ledger.db") as ledger:
            before = _observe(log, ledger)
            for rule in RULES:
                with connect(":memory:") as journal, connect(":memory:") as receiver:
                    log.backup(journal)
                    ledger.backup(receiver)
                    value = _recover(journal, receiver, rule, returns_receipt)
                    results[rule] = dict(_observe(journal, receiver), downstream_input=value)
        return {"before_restart": before, "rules": results}


def matrix():
    return {case: replay(case) for case in SCENARIOS}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="Include the original and replayed journals")
    args = parser.parse_args()
    runs = matrix()
    if args.json:
        print(json.dumps(runs, indent=2))
        return
    print("Synthetic tool call · one $25.00 posting expected")
    print(f"{'Snapshot':18} {'Rule':18} {'Posts':>5} {'Duplicates':>10}  Next input")
    for case, run in runs.items():
        for rule, outcome in run["rules"].items():
            print(
                f"{case:18} {rule:18} {len(outcome['postings']):5} "
                f"{outcome['duplicate_requests']:10}  {outcome['downstream_input']}"
            )


if __name__ == "__main__":
    main()
