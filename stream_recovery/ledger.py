"""A single-writer, single-partition ledger for replay experiments."""

from contextlib import closing
import hashlib
import json
import os
import sqlite3

POINTS = ("before_write", "after_write", "after_commit")
MODES = ("atomic", "split")
EXIT_CRASH = 86

SCHEMA = """
CREATE TABLE IF NOT EXISTS progress (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    fingerprint TEXT NOT NULL,
    next_offset INTEGER NOT NULL CHECK (next_offset >= 0)
) STRICT;
CREATE TABLE IF NOT EXISTS applied (
    event_id TEXT PRIMARY KEY,
    account TEXT NOT NULL,
    cents INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS balances (
    account TEXT PRIMARY KEY,
    cents INTEGER NOT NULL
) STRICT;
"""


def validate(events):
    """Reject ambiguous inputs before either implementation touches disk."""
    if not isinstance(events, list) or not events:
        raise ValueError("expected a nonempty JSON array of deliveries")
    seen = {}
    for i, event in enumerate(events):
        if not isinstance(event, dict) or set(event) != {"event_id", "account", "cents"}:
            raise ValueError(f"offset {i}: expected event_id, account and cents")
        for field in ("event_id", "account"):
            value = event[field]
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"offset {i}: invalid {field}")
        cents = event["cents"]
        if type(cents) is not int or not -(2**63) <= cents < 2**63:
            raise ValueError(f"offset {i}: expected signed 64-bit integer cents")
        if seen.setdefault(event["event_id"], event) != event:
            raise ValueError(f"offset {i}: conflicting payload for {event['event_id']}")


def _interrupt(target, offset, point):
    if target == (offset, point):
        # Child process only. No exception handler or close() can tidy the journal.
        os._exit(EXIT_CRASH)


def _apply(db, event, offset, mode, target):
    db.execute("BEGIN IMMEDIATE")
    previous = db.execute(
        "SELECT 1 FROM applied WHERE event_id = ?", (event["event_id"],)
    ).fetchone()
    _interrupt(target, offset, "before_write")
    if not previous:
        db.execute(
            """INSERT INTO balances VALUES (:account, :cents)
               ON CONFLICT(account) DO UPDATE SET cents = cents + excluded.cents""",
            event,
        )
    if mode == "split":
        # The deliberately unsafe control makes the balance durable too soon.
        db.commit()
        db.execute("BEGIN IMMEDIATE")
    _interrupt(target, offset, "after_write")
    if not previous:
        db.execute(
            "INSERT INTO applied VALUES (:event_id, :account, :cents)", event
        )
    db.execute("UPDATE progress SET next_offset = ?", (offset + 1,))
    db.commit()
    _interrupt(target, offset, "after_commit")


def consume(path, events, mode="atomic", *, _target=None):
    """Resume a fixed input log. The stored offset points to the next delivery."""
    validate(events)
    if mode not in MODES:
        raise ValueError("unknown commit mode")
    raw = json.dumps([mode, events], sort_keys=True, separators=(",", ":"))
    fingerprint = hashlib.sha256(raw.encode()).hexdigest()
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("PRAGMA synchronous = FULL")
        db.executescript(SCHEMA)
        db.execute(
            "INSERT OR IGNORE INTO progress VALUES (1, ?, 0)", (fingerprint,)
        )
        stored, start = db.execute(
            "SELECT fingerprint, next_offset FROM progress"
        ).fetchone()
        if stored != fingerprint:
            raise ValueError("database belongs to a different log or commit mode")
        if not 0 <= start <= len(events):
            raise ValueError("checkpoint outside input")
        for offset in range(start, len(events)):
            _apply(db, events[offset], offset, mode, _target)
    return len(events) - start


def snapshot(path):
    with closing(sqlite3.connect(path)) as db:
        checkpoint = db.execute("SELECT next_offset FROM progress").fetchone()[0]
        balances = dict(db.execute("SELECT account, cents FROM balances ORDER BY account"))
        return checkpoint, balances
