import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from stream_recovery.ledger import consume, snapshot, validate
from stream_recovery.replay import matrix, reference, replay


ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "examples" / "deliveries.json"
EVENTS = json.loads(SAMPLE.read_text(encoding="utf-8"))


class LedgerTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = Path(folder.name) / "test.sqlite"

    def test_end_of_log_is_idempotent(self):
        self.assertEqual(consume(self.db, EVENTS), 6)
        self.assertEqual(consume(self.db, EVENTS), 0)
        self.assertEqual(snapshot(self.db), (6, {"A": 5000, "B": 3250}))

    def test_new_id_with_identical_amount_is_not_a_duplicate(self):
        events = [EVENTS[0], dict(EVENTS[0], event_id="new"), EVENTS[0]]
        consume(self.db, events)
        self.assertEqual(snapshot(self.db), (3, {"A": 8000}))

    def test_changed_event_payload_fails_before_any_write(self):
        for change in [{"cents": 11}, {"account": "new"}]:
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "conflict"):
                consume(self.db, [*EVENTS, {**EVENTS[0], **change}])
            self.assertFalse(self.db.exists())

    def test_validate_rejects_ambiguous_records(self):
        for value in [None, {}, [], [None], [{}], [{**EVENTS[0], "currency": "EUR"}]]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate(value)
        for name, value in [("cents", True), ("cents", 1.0), ("cents", 2**63),
                            ("cents", "2"), ("event_id", " "), ("account", 0)]:
            with self.subTest(field=name, value=value), self.assertRaises(ValueError):
                validate([{**EVENTS[0], name: value}])

    def test_database_is_bound_to_mode_and_ordered_input(self):
        consume(self.db, EVENTS)
        with self.assertRaisesRegex(ValueError, "different"):
            consume(self.db, EVENTS, "split")
        with self.assertRaisesRegex(ValueError, "different"):
            consume(self.db, EVENTS[::-1])
        self.assertEqual(snapshot(self.db), (6, {"A": 5000, "B": 3250}))

    def test_overflow_does_not_advance_the_checkpoint(self):
        maximum = 2**63 - 1
        with self.assertRaises(sqlite3.IntegrityError):
            consume(self.db, [dict(EVENTS[0], cents=maximum), EVENTS[2]])
        self.assertEqual(snapshot(self.db), (1, {"A": maximum}))

    def test_invalid_crash_specs_fail_without_launching_worker(self):
        for values in [("other", 0, "after_write"), ("atomic", 6, "after_commit"),
                       ("split", -1, "after_write"), ("atomic", 1, "other")]:
            with self.subTest(values=values), self.assertRaises(ValueError):
                replay(EVENTS, *values)


class ProcessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = matrix(EVENTS)
        cls.runs = cls.report["runs"]

    def test_reference_uses_integer_cents_and_unique_event_ids(self):
        self.assertEqual(reference(EVENTS), {"A": 5000, "B": 3250})

    def test_full_matrix_matches_frozen_evidence(self):
        stored = json.loads((ROOT / "docs" / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(self.report, stored)
        self.assertEqual(len(self.runs), 36)

    def test_atomic_replay_always_preserves_each_account(self):
        atomic = [run for run in self.runs if run["mode"] == "atomic"]
        self.assertEqual(len(atomic), 18)
        for run in atomic:
            self.assertEqual(run["recovered"], {"A": 5000, "B": 3250}, run)

    def test_split_fails_only_for_new_ids_between_commits(self):
        errors = {
            (r["offset"], r["point"]): r["recovered"]
            for r in self.runs
            if r["mode"] == "split" and r["recovered"] != self.report["expected"]
        }
        self.assertEqual(errors, {
            (0, "after_write"): {"A": 9000, "B": 3250},
            (1, "after_write"): {"A": 5000, "B": 5750},
            (2, "after_write"): {"A": 6600, "B": 3250},
            (4, "after_write"): {"A": 4400, "B": 3250},
            (5, "after_write"): {"A": 5000, "B": 4000},
        })

    def test_checkpoint_and_durable_prefix_at_every_crash(self):
        for run in self.runs:
            with self.subTest(run=run):
                checkpoint = run["offset"] + (run["point"] == "after_commit")
                self.assertEqual(run["checkpoint"], checkpoint)
                self.assertEqual(run["resumed"], 6 - checkpoint)
                gap = run["mode"] == "split" and run["point"] == "after_write"
                prefix = EVENTS[:checkpoint + gap]
                self.assertEqual(run["at_crash"], reference(prefix) if prefix else {})

    def test_cli_exposes_mismatch_to_automation(self):
        for mode, code in [("atomic", 0), ("split", 1)]:
            result = subprocess.run(
                [sys.executable, "-m", "stream_recovery", str(SAMPLE),
                 "--offset", "1", "--mode", mode],
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(result.returncode, code, result.stderr)
            self.assertEqual(json.loads(result.stdout)["matches"], code == 0)
