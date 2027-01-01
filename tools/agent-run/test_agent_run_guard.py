import signal
import subprocess
import unittest

import agent_run_guard as guard
from agent_run_guard import GIB
from agent_run_usage import Process, process_rows


def row(pid, name, parent):
    return Process(pid, name, parent, pid, pid * 10, 0, 0, 0)


class FakeScanner(guard.Scanner):
    """Real ancestry rules over made-up command lines."""
    def __init__(self, commands):
        self.proc, self.commands = None, commands


ROWS = {r.pid: r for r in (
    row(1, "systemd", 0), row(2, "claude", 1),
    row(10, "zsh", 2), row(11, "python", 10), row(12, "ffmpeg", 11),   # skipped the queue
    row(20, "zsh", 2), row(21, "python3", 20), row(22, "python", 21),  # queued
    row(13, "python3", 11), row(14, "python", 13),                     # queued by the job that skipped it
    row(30, "kwin_wayland", 1), row(31, "game", 1))}                   # the user's own
COMMANDS = {pid: ["python3", "/home/u/.local/bin/agent-run"] for pid in (13, 21)}


class GuardTest(unittest.TestCase):
    def setUp(self):
        self.stopped, self.free = [], 1 * GIB
        self.held = {11: 6 * GIB, 22: 8 * GIB, 30: 9 * GIB, 31: 9 * GIB}
        for name, fake in (("argv", lambda proc, pid: COMMANDS.get(pid, [ROWS[pid].name] if pid in ROWS else [])),
                           ("tags", lambda proc, pid: {})):
            for module in (guard, guard.Scanner.job.__globals__):
                target = module if isinstance(module, dict) else vars(module)
                self.addCleanup(target.__setitem__, name, target[name])
                target[name] = fake
        self.addCleanup(setattr, guard, "report", guard.report)
        guard.report = lambda *args: None

    def make(self, **options):
        return guard.Guard(FakeScanner(COMMANDS), gpu=lambda: ("card", 16 * GIB, 16 * GIB - self.free),
                           rows=lambda: ROWS, halt=self.stopped.append,
                           measure=lambda proc, members, device: sum(self.held.get(p, 0) for p in members),
                           **options)

    def test_stops_only_the_unqueued_agent_job_and_its_children(self):
        watcher = self.make(enforce=True)
        self.assertEqual([watcher.step() for _ in range(3)], [None, None, (11, 6 * GIB)])
        self.assertEqual([sorted(pid for pid, _ in members) for members in self.stopped], [[11, 12]])

    def test_queued_and_desktop_work_is_never_a_candidate(self):
        self.assertEqual({pid for pid, _ in guard.unqueued_jobs(ROWS, FakeScanner(COMMANDS))}, {11})

    def test_queued_work_under_a_wrapper_is_not_counted_or_stopped(self):
        self.held = {11: 1 * GIB, 14: 12 * GIB}
        watcher = self.make(enforce=True)
        self.assertEqual([watcher.step() for _ in range(6)], [None] * 6)

    def test_brief_dips_and_small_jobs_are_left_alone(self):
        watcher = self.make(enforce=True)
        for free in (1, 1, 5, 1, 1):
            self.free = free * GIB
            watcher.step()
        self.assertEqual(self.stopped, [])
        self.held[11] = GIB
        for _ in range(5):
            watcher.step()
        self.assertEqual(self.stopped, [])

    def test_reports_once_without_enforce(self):
        watcher = self.make()
        self.assertEqual(sum(watcher.step() is not None for _ in range(12)), 1)
        self.assertEqual(self.stopped, [])

    def test_stop_ends_a_real_process_and_kills_one_that_ignores_sigterm(self):
        for command in (["sleep", "60"], ["sh", "-c", "trap '' TERM; echo up; while :; do sleep 1; done"]):
            child = subprocess.Popen(command, stdout=subprocess.PIPE)
            if command[0] == "sh":
                child.stdout.readline()
            start = process_rows(guard.PROC)[child.pid].start
            guard.stop([(child.pid, start + 1)], grace=0)
            self.assertIsNone(child.poll())  # A reused pid is not touched.
            guard.stop([(child.pid, start)], grace=.3)
            self.assertEqual(child.wait(5), -(signal.SIGTERM if command[0] == "sleep" else signal.SIGKILL))
            child.stdout.close()


if __name__ == "__main__":
    unittest.main()
