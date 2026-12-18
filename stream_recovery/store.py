"""Transactional SQLite checkpoint, idempotency dedup, aggregate sink, and DLQ store."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Dict, List, Optional


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS offsets (
    partition_id INTEGER PRIMARY KEY,
    next_offset INTEGER NOT NULL,
    watermark_ms INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS seen_events (
    event_id TEXT PRIMARY KEY,
    partition_id INTEGER NOT NULL,
    event_offset INTEGER NOT NULL,
    event_time_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS account_totals (
    account_id TEXT PRIMARY KEY,
    event_count INTEGER NOT NULL,
    total_cents INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dead_letters (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    partition_id INTEGER NOT NULL,
    event_offset INTEGER NOT NULL,
    reason TEXT NOT NULL,
    raw_payload TEXT NOT NULL
);
"""


class CheckpointStore:
    """Atomic sink where data writes, dedup markers, DLQ rows, and offsets commit together."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self.conn = sqlite3.connect(self.db_path, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        if self.db_path != ":memory:":
            self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        self.conn.close()

    def get_offset(self, partition_id: int) -> tuple[int, int]:
        row = self.conn.execute(
            "SELECT next_offset, watermark_ms FROM offsets WHERE partition_id = ?",
            (partition_id,),
        ).fetchone()
        if row is None:
            return 0, 0
        return int(row["next_offset"]), int(row["watermark_ms"])

    def commit_batch(
        self,
        *,
        partition_id: int,
        next_offset: int,
        watermark_ms: int,
        applied: List[Dict[str, object]],
        dlq: List[Dict[str, object]],
        fail_before_commit: bool = False,
    ) -> tuple[int, int]:
        """Apply events, dedup markers, DLQ rows, and offset checkpoint in one ACID transaction."""
        accepted = 0
        duplicates = 0
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            for ev in applied:
                cur = self.conn.execute(
                    "INSERT OR IGNORE INTO seen_events (event_id, partition_id, event_offset, event_time_ms) "
                    "VALUES (?, ?, ?, ?)",
                    (
                        str(ev["event_id"]),
                        partition_id,
                        int(ev["offset"]),
                        int(ev["event_time_ms"]),
                    ),
                )
                if cur.rowcount == 0:
                    duplicates += 1
                    continue
                self.conn.execute(
                    "INSERT INTO account_totals (account_id, event_count, total_cents) "
                    "VALUES (?, 1, ?) "
                    "ON CONFLICT(account_id) DO UPDATE SET "
                    "event_count = event_count + 1, "
                    "total_cents = total_cents + excluded.total_cents",
                    (str(ev["account_id"]), int(ev["amount_cents"])),
                )
                accepted += 1

            for item in dlq:
                self.conn.execute(
                    "INSERT INTO dead_letters (partition_id, event_offset, reason, raw_payload) "
                    "VALUES (?, ?, ?, ?)",
                    (
                        partition_id,
                        int(item["offset"]),
                        str(item["reason"]),
                        json.dumps(item["raw"], sort_keys=True),
                    ),
                )

            if fail_before_commit:
                raise RuntimeError("injected_crash_before_commit")

            self.conn.execute(
                "INSERT INTO offsets (partition_id, next_offset, watermark_ms) "
                "VALUES (?, ?, ?) "
                "ON CONFLICT(partition_id) DO UPDATE SET "
                "next_offset = excluded.next_offset, "
                "watermark_ms = excluded.watermark_ms",
                (partition_id, next_offset, watermark_ms),
            )
            self.conn.execute("COMMIT")
            return accepted, duplicates
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def snapshot_totals(self) -> Dict[str, tuple[int, int]]:
        rows = self.conn.execute(
            "SELECT account_id, event_count, total_cents FROM account_totals ORDER BY account_id"
        ).fetchall()
        return {
            str(r["account_id"]): (int(r["event_count"]), int(r["total_cents"]))
            for r in rows
        }

    def dlq_count(self) -> int:
        row = self.conn.execute("SELECT COUNT(*) AS n FROM dead_letters").fetchone()
        return int(row["n"]) if row else 0

    def seen_count(self) -> int:
        row = self.conn.execute("SELECT COUNT(*) AS n FROM seen_events").fetchone()
        return int(row["n"]) if row else 0
