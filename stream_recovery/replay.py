"""Run an expendable writer, inspect the durable state, then restart."""

from collections import defaultdict
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from .ledger import EXIT_CRASH, MODES, POINTS, consume, snapshot, validate


def reference(events):
    """Fold each unique business event once, independent of SQLite and offsets."""
    validate(events)
    totals = defaultdict(int)
    for event in {row["event_id"]: row for row in events}.values():
        totals[event["account"]] += event["cents"]
    return dict(totals)


def replay(events, mode, offset, point):
    validate(events)
    if mode not in MODES or point not in POINTS:
        raise ValueError("unknown mode or crash point")
    if type(offset) is not int or not 0 <= offset < len(events):
        raise ValueError("crash offset outside input")
    with TemporaryDirectory(prefix="stream-recovery-") as tmp:
        db = Path(tmp) / "ledger.sqlite"
        child = subprocess.run(
            [sys.executable, "-m", "stream_recovery._worker", str(db),
             mode, str(offset), point],
            input=json.dumps(events).encode(),
            capture_output=True,
            timeout=30,
        )
        if child.returncode != EXIT_CRASH:
            detail = child.stderr.decode(errors="replace")
            raise RuntimeError(f"unexpected worker exit {child.returncode}: {detail}")
        checkpoint, at_crash = snapshot(db)
        resumed = consume(db, events, mode)
        final, recovered = snapshot(db)
        if final != len(events) or resumed != len(events) - checkpoint:
            raise RuntimeError("worker failed to finish from the durable checkpoint")
        return dict(
            mode=mode, offset=offset, point=point, checkpoint=checkpoint,
            at_crash=at_crash, recovered=recovered, resumed=resumed,
        )


def matrix(events):
    """Replay one crash per run, in a clean database for each experiment."""
    expected = reference(events)
    runs = [
        replay(events, mode, offset, point)
        for mode in MODES
        for offset in range(len(events))
        for point in POINTS
    ]
    return {"events": events, "expected": expected, "runs": runs}
