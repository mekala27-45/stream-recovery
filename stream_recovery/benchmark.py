"""Synthetic crash, duplicate, out-of-order, and poison-pill replay benchmark."""

from __future__ import annotations

import json
import random
import tempfile
import time
from pathlib import Path
from typing import Dict, List

from .engine import StreamProcessor, compute_expected_totals
from .store import CheckpointStore


def generate_stream_log(n_unique: int = 2000, seed: int = 20261220) -> List[Dict[str, object]]:
    rng = random.Random(seed)
    accounts = [f"acct-{i:02d}" for i in range(1, 21)]
    log: List[Dict[str, object]] = []
    base_ts = 1_766_000_000_000

    for i in range(n_unique):
        ts = base_ts + i * 100
        # Slight normal jitter within allowed lateness (5s).
        jitter = rng.randint(-1200, 1200)
        ev = {
            "event_id": f"ev-{i:06d}",
            "account_id": rng.choice(accounts),
            "amount_cents": rng.randint(50, 5000),
            "event_time_ms": ts + jitter,
        }
        log.append(ev)

        # Inject duplicate delivery (~15%).
        if rng.random() < 0.15:
            log.append(dict(ev))

        # Inject poison-pill malformed records (~2%).
        if rng.random() < 0.02:
            log.append({"event_id": f"bad-{i}", "account_id": "acct-01", "amount_cents": -10, "event_time_ms": ts})

        # Inject late event beyond watermark (~1%).
        if i > 100 and rng.random() < 0.01:
            log.append(
                {
                    "event_id": f"late-{i:06d}",
                    "account_id": rng.choice(accounts),
                    "amount_cents": 250,
                    "event_time_ms": ts - 20_000,
                }
            )

    return log


def run_benchmark(n_unique: int = 2000) -> Dict[str, object]:
    log = generate_stream_log(n_unique=n_unique)
    expected_totals, expected_dlq = compute_expected_totals(log, allowed_lateness_ms=5000)

    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "checkpoint.db"
        t0 = time.perf_counter()

        store = CheckpointStore(db_path)
        proc = StreamProcessor(store, allowed_lateness_ms=5000, batch_size=150)
        first = proc.run_partition(0, log, crash_on_batch=4)
        store.close()

        # Reopen from disk WAL checkpoint and replay cleanly to completion.
        store2 = CheckpointStore(db_path)
        proc2 = StreamProcessor(store2, allowed_lateness_ms=5000, batch_size=150)
        second = proc2.run_partition(0, log)
        actual_totals = store2.snapshot_totals()
        actual_dlq = store2.dlq_count()
        seen_events = store2.seen_count()
        store2.close()

        elapsed_ms = (time.perf_counter() - t0) * 1000.0

    exact_match = (actual_totals == expected_totals) and (actual_dlq == expected_dlq)
    return {
        "log_records": len(log),
        "unique_accepted": seen_events,
        "duplicates_skipped": first.duplicates + second.duplicates,
        "dlq_records": actual_dlq,
        "late_dropped": first.late_dropped + second.late_dropped,
        "crashes_recovered": first.crashes_simulated,
        "resume_offset": second.start_offset,
        "end_offset": second.end_offset,
        "exact_once_parity": exact_match,
        "elapsed_ms": round(elapsed_ms, 2),
        "throughput_records_per_sec": round(len(log) / (elapsed_ms / 1000.0), 1),
    }


if __name__ == "__main__":
    print(json.dumps(run_benchmark(), indent=2))
