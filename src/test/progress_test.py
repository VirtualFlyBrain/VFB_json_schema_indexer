import concurrent.futures
import json
import os
import tempfile
import threading
import time
import unittest

from src.progress import ProgressTracker, STATUS_COMPLETED, STATUS_FAILED, STATUS_IN_PROGRESS


class MarkWhenDoneTest(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "indexer_progress.json")
        self.tracker = ProgressTracker(self.path)
        self.tracker.load()
        self.tracker.set_total_pairs(2)

    def tearDown(self):
        self.dir.cleanup()

    def on_disk(self, key):
        with open(self.path, encoding="utf-8") as f:
            return json.load(f)["pairs"][key]

    def test_pair_is_completed_on_disk_as_soon_as_its_write_resolves(self):
        release = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            self.tracker.mark_in_progress("stale", "First", 1, 2)
            future = executor.submit(release.wait, 5)
            self.tracker.mark_when_done(future, "stale", "First", 1, 2, time.time())
            self.tracker.mark_in_progress("stale", "Second", 2, 2)       # the run has moved on to the next pair
            self.assertEqual(STATUS_IN_PROGRESS, self.on_disk("stale::First")["status"])
            release.set()
            future.result(timeout=5)
        self.assertEqual(STATUS_COMPLETED, self.on_disk("stale::First")["status"])
        self.assertEqual(STATUS_IN_PROGRESS, self.on_disk("stale::Second")["status"])

        resumed = ProgressTracker(self.path)                              # what a restarted job sees
        resumed.load()
        self.assertTrue(resumed.should_skip("stale", "First"))
        self.assertFalse(resumed.should_skip("stale", "Second"))

    def test_failed_write_is_recorded_as_failed(self):
        def boom():
            raise RuntimeError("solr down")

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            self.tracker.mark_in_progress("stale", "First", 1, 2)
            future = executor.submit(boom)
            self.tracker.mark_when_done(future, "stale", "First", 1, 2, time.time())
        pair = self.on_disk("stale::First")
        self.assertEqual(STATUS_FAILED, pair["status"])
        self.assertIn("solr down", pair["error"])
        self.assertFalse(self.tracker.should_skip("stale", "First"))

    def test_marks_from_many_threads_leave_a_readable_file(self):
        def mark(i):
            self.tracker.mark_in_progress("stale", f"I{i}", i, 40)
            self.tracker.mark_completed("stale", f"I{i}", i, 40, 0.1)

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(mark, range(40)))
        with open(self.path, encoding="utf-8") as f:
            pairs = json.load(f)["pairs"]
        self.assertEqual(40, len(pairs))
        self.assertTrue(all(p["status"] == STATUS_COMPLETED for p in pairs.values()))


if __name__ == "__main__":
    unittest.main()
