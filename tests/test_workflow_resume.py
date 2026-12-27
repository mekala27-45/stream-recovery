"""Check journal events, downstream values and ledger effects independently."""

import unittest

from stream_recovery.outbox._store import SINK, connect
from stream_recovery.outbox.resume import JOURNAL, _observe, _recover, matrix


class WorkflowResumeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runs = matrix()

    def test_progress_is_not_proof_of_a_posting(self):
        run = self.runs["after_progress"]
        self.assertEqual(run["before_restart"]["events"], [["progress", None]])
        self.assertEqual(run["before_restart"]["postings"], [])
        self.assertEqual(run["rules"]["any_event"]["postings"], [])
        self.assertIsNone(run["rules"]["any_event"]["downstream_input"])
        for rule in ("non_null_output", "completion_record"):
            outcome = run["rules"][rule]
            self.assertEqual(outcome["postings"], [["pay-02", "B", 2500]])
            self.assertEqual(outcome["downstream_input"], "pay-02")
            self.assertEqual(outcome["duplicate_requests"], 0)

    def test_lost_receipt_requires_retry_but_only_one_posting(self):
        run = self.runs["after_posting"]
        before = run["before_restart"]
        self.assertEqual(before["events"], self.runs["after_progress"]["before_restart"]["events"])
        self.assertEqual(before["postings"], [["pay-02", "B", 2500]])
        self.assertIsNone(run["rules"]["any_event"]["downstream_input"])
        for rule in ("non_null_output", "completion_record"):
            outcome = run["rules"][rule]
            self.assertEqual(outcome["duplicate_requests"], 1)
            self.assertEqual(outcome["postings"], before["postings"])
            self.assertEqual(outcome["events"][-1], ["completed", "pay-02"])
            self.assertEqual(outcome["downstream_input"], "pay-02")

    def test_completed_null_does_not_require_another_call(self):
        run = self.runs["completed_null"]
        before = run["before_restart"]
        self.assertEqual(before["events"], [["progress", None], ["completed", None]])
        self.assertEqual(before["postings"], [["pay-02", "B", 2500]])
        self.assertEqual(run["rules"]["non_null_output"]["duplicate_requests"], 1)
        self.assertEqual(run["rules"]["non_null_output"]["postings"], before["postings"])
        self.assertEqual(run["rules"]["completion_record"], dict(before, downstream_input=None))

    def test_completed_receipt_is_replayed_without_another_write(self):
        run = self.runs["completed_value"]
        self.assertEqual(run["before_restart"]["events"][-1], ["completed", "pay-02"])
        for outcome in run["rules"].values():
            self.assertEqual(outcome, dict(run["before_restart"], downstream_input="pay-02"))

    def test_first_start_and_second_resume_leave_one_delivery(self):
        with connect(":memory:") as log, connect(":memory:") as ledger:
            log.executescript(JOURNAL)
            ledger.executescript(SINK)
            for _ in range(2):
                self.assertIsNone(_recover(log, ledger, "completion_record", False))
            self.assertEqual(_observe(log, ledger), {
                "events": [["progress", None], ["completed", None]],
                "postings": [["pay-02", "B", 2500]],
                "duplicate_requests": 0,
            })


if __name__ == "__main__":
    unittest.main()
