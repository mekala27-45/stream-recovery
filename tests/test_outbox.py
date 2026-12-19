"""Exercise real process exits and check outcomes independently of the saved replay."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

from stream_recovery.outbox._store import Event, _receive, connect, dispatch, seed
from stream_recovery.outbox.lab import PAYMENTS, _inspect, matrix


REPORT = Path(__file__).resolve().parents[1] / "docs/dual-store/results.json"


class OutboxReplayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = matrix()
        cls.runs = {(r["mode"], r["scenario"]): r for r in cls.report["runs"]}

    def test_reproduces_complete_recording(self):
        recorded = json.loads(REPORT.read_text(encoding="utf-8"))
        self.assertEqual(json.dumps(self.report, sort_keys=True), json.dumps(recorded, sort_keys=True))
        self.assertEqual(len(self.report["runs"]), 16)
        self.assertEqual(len(self.runs), 16)
        self.assertEqual(sum(len(r["crashes"]) for r in self.runs.values()), 14)

    def test_independent_oracle_for_every_trial(self):
        # Additional cents, additional entries if every delivery is blindly applied.
        excess = {
            "clean": (0, 0),
            "before_sink_commit": (0, 0),
            "after_sink_commit": (2500, 1),
            "before_ack_commit": (2500, 1),
            "after_ack_commit": (0, 0),
            "repeat_crash": (7500, 3),
            "duplicate": (2500, 1),
            "conflict": (9900, 1),
        }
        for scenario, (cents, count) in excess.items():
            for mode in ("naive", "idempotent"):
                with self.subTest(mode=mode, scenario=scenario):
                    row = self.runs[mode, scenario]
                    naive = mode == "naive"
                    conflict = scenario == "conflict"
                    length = 6 if scenario in {"duplicate", "conflict"} else 5
                    self.assertEqual(row["deliveries"], length)
                    self.assertEqual(row["matches"], not naive or count == 0)
                    self.assertEqual(row["final"], {
                        "checkpoint": length,
                        "balances": {"A": 5000, "B": 3250 + (cents if naive else 0)},
                        "postings": 5 + (count if naive else 0),
                        "duplicates": 0 if naive or conflict else count,
                        "conflicts": int(conflict and not naive),
                    })

    def test_interrupted_transactions_are_observed_before_restart(self):
        for mode in ("naive", "idempotent"):
            for scenario, offset, paid in [
                ("before_sink_commit", 1, False),
                ("after_sink_commit", 1, True),
                ("before_ack_commit", 1, True),
                ("after_ack_commit", 2, True),
            ]:
                with self.subTest(mode=mode, scenario=scenario):
                    self.assertEqual(self.runs[mode, scenario]["crashes"], [{
                        "checkpoint": offset,
                        "balances": {"A": 4000, "B": 2500 if paid else 0},
                        "postings": 2 if paid else 1,
                        "duplicates": 0,
                        "conflicts": 0,
                    }])

    def test_repeated_crashes_leave_the_same_checkpoint_and_different_journals(self):
        unsafe = self.runs["naive", "repeat_crash"]["crashes"]
        safe = self.runs["idempotent", "repeat_crash"]["crashes"]
        self.assertEqual([s["checkpoint"] for s in unsafe + safe], [1] * 6)
        self.assertEqual([s["balances"]["B"] for s in unsafe], [2500, 5000, 7500])
        self.assertEqual([s["balances"]["B"] for s in safe], [2500, 2500, 2500])
        self.assertEqual([s["duplicates"] for s in safe], [0, 1, 2])


class ReceiverTests(unittest.TestCase):
    def test_concurrent_retries_share_one_receipt(self):
        # Separate SQLite connections contend for the same ID. The outbox
        # dispatcher itself remains a single writer to its source checkpoint.
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            seed(directory, PAYMENTS)
            start = Barrier(8, timeout=15)

            def send(seq):
                with connect(directory / "ledger.db") as db:
                    start.wait()
                    return _receive(db, seq, PAYMENTS[1], "idempotent", "finish")

            with ThreadPoolExecutor(max_workers=8) as pool:
                self.assertEqual(list(pool.map(send, range(8))), ["accepted"] * 8)
            with connect(directory / "ledger.db") as db:
                self.assertEqual(db.execute("SELECT cents FROM postings").fetchall(), [(2500,)])
                self.assertEqual(db.execute("SELECT COUNT(*) FROM receipts").fetchone(), (1,))
                reasons = db.execute("SELECT reason FROM refusals").fetchall()
                self.assertEqual(reasons, [("duplicate",)] * 7)

    def test_conflict_is_durable_and_later_deliveries_continue(self):
        events = (PAYMENTS[1], Event("pay-02", "A", 2500), PAYMENTS[1], PAYMENTS[3])
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            seed(directory, events)
            dispatch(directory, "idempotent", "finish")
            result = _inspect(directory, "idempotent", events)
            final, postings, states = result
            self.assertEqual(states, ["accepted", "conflict", "accepted", "accepted"])
            self.assertEqual(postings, [PAYMENTS[1], PAYMENTS[3]])
            self.assertEqual(final["balances"], {"A": -600, "B": 2500})
            with connect(directory / "ledger.db") as db:
                refused = db.execute(
                    "SELECT seq, account, cents, reason FROM refusals ORDER BY attempt"
                ).fetchall()
                self.assertEqual(refused, [(1, "A", 2500, "conflict"), (2, "B", 2500, "duplicate")])
            dispatch(directory, "idempotent", "finish")
            self.assertEqual(_inspect(directory, "idempotent", events), result)
