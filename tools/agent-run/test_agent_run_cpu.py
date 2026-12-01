import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from agent_run import Budget, cpu_budget, exclusive_turn, select
from agent_run_cpu import Anchor, measure_cpu


class CpuSampleTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    @staticmethod
    def anchor(now, busy, idle, ids=(0, 1, 2, 3), boot="boot"):
        return Anchor(now, boot, ids, (busy, 0, 0, idle, 0, 0, 0, 0))

    def observe(self, anchor, running=False, write=True):
        with patch("agent_run_cpu.read_anchor", return_value=anchor):
            return measure_cpu(self.root, running, write=write)

    def test_shared_anchors_survive_frequent_polls_and_readers_do_not_write(self):
        self.assertEqual(self.observe(self.anchor(10, 1000, 1000)).source, "sampling")
        path = self.root / "cpu-sample.json"
        original = path.read_bytes()
        self.assertEqual(self.observe(self.anchor(10.5, 1025, 1175)).source, "sampling")
        self.assertEqual(path.read_bytes(), original)
        ready = self.observe(self.anchor(11, 1100, 1300), write=False)
        self.assertEqual((ready.busy, ready.window), (1, 1))
        self.assertEqual(path.read_bytes(), original)

    def test_invalid_and_changed_counter_snapshots_do_not_reuse_busy_sample(self):
        for anchor in (self.anchor(16, 1100, 1300),
                       self.anchor(11, 1100, 1300, ids=(0, 1, 2, 4)),
                       self.anchor(11, 1100, 1300, boot="new boot"),
                       self.anchor(11, 999, 1300)):
            with self.subTest(anchor=anchor):
                self.observe(self.anchor(10, 1000, 1000))
                self.assertEqual(self.observe(anchor, write=False).source, "sampling")
                (self.root / "cpu-sample.json").unlink()
        self.assertEqual(self.observe(None).source, "load average fallback")

    def test_post_drain_retry_prioritizes_aged_cpu_job_and_expires(self):
        self.observe(self.anchor(10, 1000, 1000), running=True)
        self.observe(self.anchor(11, 1300, 1100), running=True)
        reading = self.observe(self.anchor(11.25, 1300, 1200))
        base = Budget(4, 8, 0, 8, 5, 0, 0)
        large = dict(id="large", cores=4, mem=2, queued=0)
        small = dict(id="small", cores=1, mem=1, queued=11)
        waiting = [large, small]

        def choose(reading, now):
            budget = cpu_budget(base, reading, [], now)
            return select(waiting, [], budget, now, True, exclusive_turn(waiting, [], budget))

        self.assertTrue(reading.settling)
        self.assertIsNone(choose(reading, 11.25))
        self.assertEqual(choose(self.observe(self.anchor(12.25, 1300, 1600)), 12.25), "large")

        # External CPU pressure persists after the next drain. Backfill resumes.
        self.observe(self.anchor(13, 1400, 1800), running=True)
        self.observe(self.anchor(13.25, 1425, 1875))
        self.assertEqual(choose(self.observe(self.anchor(14.25, 1525, 2175)), 14.25), "small")

    def test_recent_reservations_are_charged_against_the_sample(self):
        self.observe(self.anchor(10, 1000, 1000))
        reading = self.observe(self.anchor(11, 1200, 1200), running=True)
        base = Budget(4, 8, 0, 8, 5, 0, 0)
        new = dict(cores=2, started=10.9)
        old = dict(cores=2, started=9)
        self.assertEqual(cpu_budget(base, reading, [new], 11).live_cores, 0)
        self.assertEqual(cpu_budget(base, reading, [old], 11).live_cores, 2)
