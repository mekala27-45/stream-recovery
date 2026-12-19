"""Interrupt the dispatcher and audit both stores from fresh connections."""

from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from ._store import CRASH, CUTS, MODES, Event, connect, seed

# The fixed five-event ledger is the independent business expectation. A duplicate
# delivery or a contradictory payload never creates a sixth legitimate payment.
PAYMENTS = (
    Event("pay-01", "A", 4000),
    Event("pay-02", "B", 2500),
    Event("pay-03", "A", 1600),
    Event("refund-01", "A", -600),
    Event("pay-04", "B", 750),
)
EXPECTED = {"A": 5000, "B": 3250}
EXTRA = {"duplicate": PAYMENTS[1], "conflict": Event("pay-02", "B", 9900)}
SCENARIOS = ("clean", *CUTS, "repeat_crash", "duplicate", "conflict")


def _worker(directory, mode, point):
    child = subprocess.run(
        [sys.executable, "-m", "stream_recovery.outbox._worker", str(directory), mode, point],
        capture_output=True,
        timeout=30,
    )
    expected = 0 if point == "finish" else CRASH
    if child.returncode != expected:
        raise RuntimeError(
            f"{mode}/{point} expected exit {expected}, got {child.returncode}. "
            + child.stderr.decode(errors="replace")
        )


def _inspect(directory, mode, events):
    with connect(directory / "source.db") as source:
        offset = source.execute("SELECT next_seq FROM cursor").fetchone()[0]
        pending = source.execute("SELECT seq FROM outbox ORDER BY seq").fetchall()
        states = [r[0] for r in source.execute("SELECT state FROM requests ORDER BY seq")]
        if (
            len(states) != len(events)
            or not 0 <= offset <= len(events)
            or pending != [(i,) for i in range(offset, len(events))]
            or any((s == "queued") != (i >= offset) for i, s in enumerate(states))
        ):
            raise RuntimeError("Request status, pending outbox and checkpoint disagree")

    with connect(directory / "ledger.db") as sink:
        journal = sink.execute(
            "SELECT event_id, account, cents FROM postings ORDER BY entry"
        ).fetchall()
        receipts = sink.execute(
            "SELECT event_id, account, cents FROM receipts ORDER BY event_id"
        ).fetchall()
        if receipts != (sorted(journal) if mode == "idempotent" else []):
            raise RuntimeError("Receipt and posting committed separately")
        counts = dict(sink.execute("SELECT reason, COUNT(*) FROM refusals GROUP BY reason"))
        balances = dict.fromkeys(EXPECTED, 0)
        balances.update(sink.execute("SELECT account, SUM(cents) FROM postings GROUP BY account"))

    snapshot = {
        "checkpoint": offset,
        "balances": balances,
        "postings": len(journal),
        "duplicates": counts.get("duplicate", 0),
        "conflicts": counts.get("conflict", 0),
    }
    return snapshot, journal, states


def replay(mode, scenario):
    """Use clean stores per trial. Each termination and restart gets a new process."""
    if mode not in MODES or scenario not in SCENARIOS:
        raise ValueError("Unknown mode or scenario")
    extra = EXTRA.get(scenario)
    events = PAYMENTS + ((extra,) if extra else ())
    cuts = [scenario] if scenario in CUTS else []
    if scenario == "repeat_crash":
        cuts = ["after_sink_commit"] * 3
    crashes = []
    with TemporaryDirectory(prefix="outbox-replay-") as folder:
        directory = Path(folder)
        seed(directory, events)
        for point in cuts:
            _worker(directory, mode, point)
            crashes.append(_inspect(directory, mode, events)[0])
        _worker(directory, mode, "finish")
        final, journal, states = _inspect(directory, mode, events)

    if final["checkpoint"] != len(events):
        raise RuntimeError("Dispatcher exited with outstanding work")
    required = ["accepted"] * len(events)
    if scenario == "conflict":
        required[-1] = "conflict"
    return {
        "mode": mode,
        "scenario": scenario,
        "deliveries": len(events),
        "extra": extra._asdict() if extra else None,
        "crashes": crashes,
        "final": final,
        "matches": (
            journal == list(PAYMENTS)
            and final["balances"] == EXPECTED
            and states == required
            and final["conflicts"] == int(scenario == "conflict")
        ),
    }


def matrix():
    return {
        "version": 1,
        "events": [event._asdict() for event in PAYMENTS],
        "expected": EXPECTED.copy(),
        "runs": [replay(mode, scenario) for mode in MODES for scenario in SCENARIOS],
    }
