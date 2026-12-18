import tempfile
import unittest
from pathlib import Path

from stream_recovery.engine import StreamProcessor, compute_expected_totals
from stream_recovery.store import CheckpointStore


class TestStreamRecovery(unittest.TestCase):
    def test_crash_rollback_and_exact_once_replay(self):
        log = [
            {"event_id": "e1", "account_id": "a1", "amount_cents": 100, "event_time_ms": 1000},
            {"event_id": "e2", "account_id": "a1", "amount_cents": 200, "event_time_ms": 2000},
            {"event_id": "e2", "account_id": "a1", "amount_cents": 200, "event_time_ms": 2000},  # dup
            {"event_id": "e3", "account_id": "a2", "amount_cents": 500, "event_time_ms": 3000},
            {"event_id": "e4", "account_id": "a2", "amount_cents": -5, "event_time_ms": 3500},   # poison
            {"event_id": "e5", "account_id": "a1", "amount_cents": 300, "event_time_ms": 4000},
        ]
        expected, exp_dlq = compute_expected_totals(log, allowed_lateness_ms=5000)

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "state.db"
            s1 = CheckpointStore(db)
            p1 = StreamProcessor(s1, batch_size=2, allowed_lateness_ms=5000)
            r1 = p1.run_partition(0, log, crash_on_batch=2)
            self.assertEqual(r1.crashes_simulated, 1)
            self.assertEqual(r1.end_offset, 2)
            s1.close()

            s2 = CheckpointStore(db)
            p2 = StreamProcessor(s2, batch_size=2, allowed_lateness_ms=5000)
            r2 = p2.run_partition(0, log)
            self.assertEqual(r2.start_offset, 2)
            self.assertEqual(r2.end_offset, len(log))
            self.assertEqual(s2.snapshot_totals(), expected)
            self.assertEqual(s2.dlq_count(), exp_dlq)
            s2.close()

    def test_late_event_routed_to_dlq(self):
        log = [
            {"event_id": "e1", "account_id": "a1", "amount_cents": 100, "event_time_ms": 20000},
            {"event_id": "e2", "account_id": "a1", "amount_cents": 50, "event_time_ms": 10000},
        ]
        store = CheckpointStore(":memory:")
        proc = StreamProcessor(store, allowed_lateness_ms=5000, batch_size=10)
        stats = proc.run_partition(0, log)
        self.assertEqual(stats.accepted, 1)
        self.assertEqual(stats.late_dropped, 1)
        self.assertEqual(store.dlq_count(), 1)
        store.close()

    def test_replay_from_offset_zero_is_idempotent(self):
        log = [
            {"event_id": "e1", "account_id": "a1", "amount_cents": 250, "event_time_ms": 1000},
            {"event_id": "e2", "account_id": "a2", "amount_cents": 750, "event_time_ms": 1500},
        ]
        store = CheckpointStore(":memory:")
        proc = StreamProcessor(store, batch_size=10)
        proc.run_partition(0, log)
        # Simulate external offset rewind without wiping seen_events table.
        store.conn.execute("UPDATE offsets SET next_offset = 0 WHERE partition_id = 0")
        stats = proc.run_partition(0, log)
        self.assertEqual(stats.accepted, 0)
        self.assertEqual(stats.duplicates, 2)
        self.assertEqual(store.snapshot_totals(), {"a1": (1, 250), "a2": (1, 750)})
        store.close()


if __name__ == "__main__":
    unittest.main()
