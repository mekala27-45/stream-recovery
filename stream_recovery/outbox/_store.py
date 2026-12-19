"""The source and the receiver never participate in the same transaction."""

from contextlib import closing, contextmanager
import os
import sqlite3
from typing import NamedTuple


class Event(NamedTuple):
    event_id: str
    account: str
    cents: int


MODES = ("naive", "idempotent")
CUTS = ("before_sink_commit", "after_sink_commit", "before_ack_commit", "after_ack_commit")
CRASH = 86
TARGET = 1

SOURCE = """
CREATE TABLE requests (
    seq INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL, account TEXT NOT NULL, cents INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued' CHECK(state IN ('queued', 'accepted', 'conflict'))
) STRICT;
CREATE TABLE outbox (seq INTEGER PRIMARY KEY REFERENCES requests(seq)) STRICT;
CREATE TABLE cursor (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), next_seq INTEGER NOT NULL) STRICT;
INSERT INTO cursor VALUES (1, 0);
"""

SINK = """
CREATE TABLE receipts (
    event_id TEXT PRIMARY KEY, account TEXT NOT NULL, cents INTEGER NOT NULL
) STRICT;
CREATE TABLE postings (
    entry INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL, account TEXT NOT NULL, cents INTEGER NOT NULL
) STRICT;
CREATE TABLE refusals (
    attempt INTEGER PRIMARY KEY,
    seq INTEGER NOT NULL, event_id TEXT NOT NULL, account TEXT NOT NULL, cents INTEGER NOT NULL,
    reason TEXT NOT NULL CHECK(reason IN ('duplicate', 'conflict'))
) STRICT;
"""


@contextmanager
def connect(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("PRAGMA synchronous = FULL")
        yield db


def seed(directory, events):
    with connect(directory / "ledger.db") as sink:
        sink.executescript(SINK)
    with connect(directory / "source.db") as source:
        source.executescript(SOURCE)
        # Each business request and its pending delivery share one local commit.
        for seq, event in enumerate(events):
            with source:
                source.execute(
                    "INSERT INTO requests(seq, event_id, account, cents) VALUES (?,?,?,?)",
                    (seq, *event),
                )
                source.execute("INSERT INTO outbox VALUES (?)", (seq,))


def _cut(target, point, seq):
    if seq == TARGET and target == point:
        # Child process only. No application rollback or connection cleanup.
        os._exit(CRASH)


def _receive(sink, seq, event, mode, target):
    # The identity check and the corresponding effect commit together.
    with sink:
        sink.execute("BEGIN IMMEDIATE")
        previous = None
        if mode == "idempotent":
            previous = sink.execute(
                "SELECT account, cents FROM receipts WHERE event_id = ?", (event.event_id,)
            ).fetchone()
        if previous is None:
            if mode == "idempotent":
                sink.execute("INSERT INTO receipts VALUES (?,?,?)", event)
            sink.execute("INSERT INTO postings(event_id, account, cents) VALUES (?,?,?)", event)
            result = "accepted"
        else:
            same = previous == (event.account, event.cents)
            sink.execute(
                """INSERT INTO refusals(seq, event_id, account, cents, reason)
                   VALUES (?,?,?,?,?)""",
                (seq, *event, "duplicate" if same else "conflict"),
            )
            # A matching retry receives the original acknowledgement. A conflict
            # goes to review and never replaces the first payment.
            result = "accepted" if same else "conflict"
        _cut(target, "before_sink_commit", seq)
    _cut(target, "after_sink_commit", seq)
    return result


def dispatch(directory, mode, target):
    if mode not in MODES or target not in (*CUTS, "finish"):
        raise ValueError("Unknown delivery strategy or interruption point")
    with connect(directory / "source.db") as source, connect(directory / "ledger.db") as sink:
        while True:
            seq = source.execute("SELECT next_seq FROM cursor").fetchone()[0]
            row = source.execute(
                """SELECT event_id, account, cents FROM requests JOIN outbox USING(seq)
                   WHERE seq = ? AND state = 'queued'""",
                (seq,),
            ).fetchone()
            if row is None:
                if source.execute("SELECT 1 FROM outbox LIMIT 1").fetchone():
                    raise RuntimeError("Checkpoint does not point to the next pending request")
                return
            result = _receive(sink, seq, Event(*row), mode, target)
            with source:
                source.execute("UPDATE requests SET state = ? WHERE seq = ?", (result, seq))
                source.execute("DELETE FROM outbox WHERE seq = ?", (seq,))
                source.execute("UPDATE cursor SET next_seq = ?", (seq + 1,))
                _cut(target, "before_ack_commit", seq)
            _cut(target, "after_ack_commit", seq)
