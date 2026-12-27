"""Priority policy, mixed launchers and real background child lifetimes."""

from dataclasses import replace
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import unittest

import agent_run as queue
from agent_run_priority import Policy
import agent_run_scope as scope
from test_agent_run import ROOT, RunnerFixture


class SchedulingTests(unittest.TestCase):
    def setUp(self):
        self.budget = queue.Budget(8, 24, 8, 24, 5, 0, 0, vram=15, live_vram=15,
                                   policy=Policy(8, 4, 7, 4, 15))

    def job(self, name, **overrides):
        job = dict(id=name, priority="background" if name.startswith("bg") else "normal",
                   cores=2, mem=2, vram=0, estimate=10, queued=0)
        return dict(job, **overrides)

    def choose(self, waiting, running=(), now=0, claim=None):
        ordered = queue.ordered_waiters(waiting, now, self.budget.aging, claim,
                                        budget=self.budget, running=running)
        picked = queue.admission_reasons(ordered, running, self.budget, now, True)
        self.reasons = {job["id"]: job["admission"] for job in ordered}
        return picked

    def test_normal_first_even_if_background_shorter_older_or_exclusive(self):
        for exclusive in (False, True):
            low = self.job("bg", estimate=1, exclusive=exclusive)
            self.assertEqual(self.choose([low, self.job("next", queued=9)], now=10), "next")
            self.assertEqual(self.choose([low], now=10), "bg")
        running = [self.job("bg-active", started=0, cores=8)]
        self.assertEqual(self.choose([self.job("all", cores=8)], running), "all")
        self.assertIsNone(self.choose([self.job("bg")], running))

    def test_backfill_protects_a_blocked_normal_and_an_exclusive_drain(self):
        running = [self.job("run", started=0, cores=4)]
        normal = self.job("blocked", cores=8, mem=21)
        low = self.job("bg")
        self.assertIsNone(self.choose([normal, low], running))
        self.assertIn("blocked normal", self.reasons["bg"])
        self.assertEqual(self.choose([dict(normal, mem=20), low], running), "bg")
        bench = self.job("bench", exclusive=True)
        self.assertEqual(self.choose([bench, low], running), "bg")
        self.assertIsNone(self.choose([bench, low], running, now=1))
        self.assertIsNone(self.choose([bench, low], [self.job("bg-active", started=0, estimate=50)]))
        self.assertIsNone(self.choose([low], [dict(bench, started=0)], now=100))

    def test_memory_vram_caps_reserves_and_gpu_conflicts(self):
        job = self.job("bg", vram=4)
        for running, reason in ((self.job("bg-one", mem=7), "memory ceiling"),
                                (self.job("bg-one", vram=1), "VRAM ceiling"),
                                (self.job("running", mem=16), "Keeping memory"),
                                (self.job("running", vram=8), "Keeping VRAM"),
                                (self.job("running", gpu_exclusive=True), "Exclusive GPU")):
            active = [dict(running, started=0)]
            self.assertIsNone(self.choose([job], active))
            self.assertIn(reason, self.reasons["bg"])
            self.assertEqual(self.choose([job], active, now=15), "bg" if "Keeping" in reason else None)
        self.budget = replace(self.budget, live_mem=8)
        self.assertIsNone(self.choose([job]))
        self.budget = replace(self.budget, live_mem=24, live_vram=7)
        self.assertIsNone(self.choose([job]))
        self.assertEqual(self.choose([dict(job, vram=0)]), "bg")
        self.budget = replace(self.budget, live_vram=15)
        waiting = self.job("gpu", cores=8, gpu_exclusive=True)
        self.assertIsNone(self.choose([waiting, job], [self.job("active", started=0)]))

    def test_bound_with_continuous_normal_arrivals_and_no_idle_machine(self):
        # A permanent CPU job survives both turns. From the age threshold
        # onward there is a fresh, runnable normal refill every tick.
        active = [self.job("load", started=0, cores=6, mem=1),
                  self.job("fill", started=0, cores=1, mem=22, end=18)]
        pending = [self.job("bg1"), self.job("bg2", queued=1)]
        turns = []
        ordinary = []
        for now in range(1, 26):
            active = [j for j in active if j.get("end", 100) > now]
            if now >= 15:
                pending.append(self.job(f"n{now}", mem=1, cores=1, queued=now))
            while picked := self.choose(pending, active, now):
                job = next(j for j in pending if j["id"] == picked)
                pending.remove(job)
                if queue.background(job):
                    self.assertFalse(any(j.get("protected") for j in active))
                    turns.append((picked, now))
                    active.append(dict(job, started=now, end=now + 7, protected=True))
                    self.budget = replace(self.budget, policy=replace(self.budget.policy, last_turn=now))
                else:
                    ordinary.append(picked)
                    active.append(dict(job, started=now, end=now + 2))
            if now == 15:
                self.assertIn("background turn", self.reasons["n15"])
        # First start <= age + remaining drain. Second <= max(previous
        # finish, previous start + aging, second eligibility), no older heads.
        self.assertEqual(turns, [("bg1", 18), ("bg2", 25)])
        self.assertEqual(ordinary, [f"n{t}" for t in range(15, 23)])

    def test_protected_job_yields_to_older_aged_normals_and_pinned_drains(self):
        low = self.job("bg")
        self.assertEqual(self.choose([low, self.job("older", queued=2)], now=15), "older")
        self.assertEqual(self.choose([low, self.job("bench", queued=14, exclusive=True)],
                                     now=15, claim="bench"), "bench")
        self.budget = replace(self.budget, policy=replace(self.budget.policy, last_turn=20))
        self.assertEqual(self.choose([low, self.job("next", queued=19)], now=25), "next")
        # GPU work waits for its turn without stopping unrelated CPU work.
        self.assertEqual(self.choose([dict(low, gpu_exclusive=True), self.job("new", queued=25)],
                                     [self.job("gpu", started=23, vram=2)], 25), "new")


class PriorityRunnerTests(RunnerFixture):
    low = ("--priority", "background")

    def setUp(self):
        super().setUp()
        self.using_budget(log_bypasses=False)
        (self.state / "priorities.json").write_text('{"keep_mem":"0","max_mem":"1G"}')

    def test_project_precedence_worktrees_and_inherited_environment(self):
        pattern = str(self.root / "product*")
        original = (self.state / "config.json").read_bytes()
        self.assertEqual(self.cli("--set-priority", pattern, "background").returncode, 0)
        self.assertIn(pattern, self.cli("--list-priorities").stdout)
        directory = self.root / "product-feature" / "src"
        directory.mkdir(parents=True)

        def check(priority, *options):
            command = self.command("--cores", "1", "--mem", "16M", *options, "--", sys.executable, "-c",
                                   "import os; print(os.environ['AGENT_RUN_PRIORITY'])")
            result = subprocess.run(command, cwd=directory, env=self.env, capture_output=True, text=True, timeout=5)
            self.assertEqual(result.stdout.strip(), priority, result.stderr)
        check("background")
        self.env["AGENT_RUN_PRIORITY"] = "normal"
        check("normal")
        check("background", *self.low)
        del self.env["AGENT_RUN_PRIORITY"]
        self.assertEqual(self.cli("--remove-priority", pattern).returncode, 0)
        self.assertNotIn(pattern, self.cli("--list-priorities").stdout)
        check("normal")
        self.assertEqual(original, (self.state / "config.json").read_bytes())
        self.assertEqual(self.cli("--set-priority", pattern, "urgent").returncode, 2)
        self.assertIn("background ceiling", self.cli(*self.low, "--mem", "2G", "--", "true").stderr)

    def test_mixed_original_launchers_never_elect_background_but_count_slots(self):
        # Pin the actual pre-priority revision even once main has advanced.
        original = self.root / "old"
        original.mkdir()
        baseline = "47a86a4ee0ef6a76d0016f0a4964fa5e6ef2da71"
        for file in ("agent_run.py", "agent_run_cpu.py", "agent_run_logs.py", "agent_run_usage.py",
                     "agent_run_bypass.py", "agent_run_net.py"):
            source = subprocess.run(["git", "show", f"{baseline}:tools/agent-run/{file}"],
                                    cwd=ROOT, capture_output=True)
            if source.returncode:
                self.skipTest("Pre-priority history unavailable in this checkout")
            (original / file).write_bytes(source.stdout)
        self.job("active", 4, "2G")
        self.started("active")
        self.runner = original
        old = self.job("legacy", 4, "2G")
        self.wait_for(lambda: self.status_has("waiting legacy"))
        self.runner = ROOT
        self.assertEqual(self.cli("--set-priority", str(self.root / "extra*"), "background").returncode, 0)
        low = self.job("extra", 3, "1G", "1s")
        self.wait_for(lambda: self.status_has("waiting extra"))
        self.runner = original
        self.assertFalse(self.status_has("waiting extra"))
        self.stop_job("active")
        self.started("legacy")
        self.assertFalse((self.root / "extra.pid").exists())
        self.stop_job("legacy")
        self.assertEqual(old.wait(timeout=5), 0)
        self.started("extra")
        self.assertTrue(self.status_has("running extra"))
        self.job("again", 4, "1G", "2s")
        self.wait_for(lambda: self.status_has("waiting again"))
        # With different CPU accounting the two launchers would each pick
        # the other. Both should see one available core until "extra" exits.
        self.runner = ROOT
        self.job("small", 1, "1M")
        self.started("small")
        self.assertFalse((self.root / "again.pid").exists())
        self.stop_job("small")
        self.stop_job("extra")
        self.assertEqual(low.wait(timeout=5), 0)
        self.started("again")

    def test_nested_launcher_inherits_class_without_a_project_rule(self):
        request = ("--cores", "1", "--mem", "1M", "--")
        child = self.command(*request, sys.executable, "-c", "pass")
        result = self.cli(*self.low, *request, *child)
        self.assertEqual(result.returncode, 0, result.stderr)
        events = map(json.loads, (self.state / "telemetry.jsonl").read_text().splitlines())
        self.assertEqual([event["priority"] for event in events], ["background", "background"])

    def test_background_ticket_retries_with_age_and_logs_reason_and_class(self):
        self.job("hold", 4, "2G")
        self.started("hold")
        job = self.job("repeat", 1, "1M", flags=self.low)
        self.wait_for(lambda: self.status_has("waiting repeat  |  background"))
        job.terminate()
        self.assertIn("background waiting for", job.communicate(timeout=5)[1])
        self.assertTrue(self.status_has("detached repeat  |  background"))
        retry = self.job("repeat", 1, "1M", flags=self.low)
        self.wait_for(lambda: self.status_has("waiting repeat"))
        self.stop_job("hold")
        self.started("repeat")
        self.stop_job("repeat")
        self.assertIn("re-attached", retry.communicate(timeout=5)[1])
        event = json.loads((self.state / "telemetry.jsonl").read_text().splitlines()[-1])
        self.assertEqual(event["priority"], "background")
        self.assertIn("Reserved memory capacity", next(iter(event["wait_reasons"])))
        stats = self.cli("--stats").stdout
        self.assertIn("background: 1 completed", stats)
        self.assertIn("background waited", stats)

    def test_scoped_command_preserves_group_lease_usage_and_exit_status(self):
        code = """
import os, sys
from pathlib import Path
assert os.getpid() == os.getsid(0) == os.getpgrp()
assert os.fstat(int(os.environ["AGENT_RUN_LEASE_FD"])).st_size
path = Path("/proc/self/cgroup").read_text().split("0::")[-1].strip()
if "/agent-run-" in path and os.nice(0) != 19:
    group = Path("/sys/fs/cgroup" + path)
    assert (group / "cpu.weight").read_text().strip() == "1"
    assert (group / "io.weight").read_text().split()[1] == "1"
    if (group / "cpu.idle").exists():
        assert (group / "cpu.idle").read_text().strip() == "1"
else:
    assert os.nice(0) >= 19
assert Path("/proc/self/oom_score_adj").read_text().strip() == "500"
assert sys.argv[1] == "$HOME"
sys.exit(47)
"""
        for path in (self.env["PATH"], str(self.root)):
            self.env["PATH"] = path
            result = self.cli(*self.low, "--mem", "1M", "--", sys.executable, "-c", code, "$HOME")
            self.assertEqual(result.returncode, 47, result.stderr)
            self.assertIn("used peak", result.stderr)
        self.assertIn("scope unavailable", result.stderr)

    def child_fd(self, name):
        fd = os.pidfd_open(int((self.root / (name + ".pid")).read_text()))
        self.addCleanup(os.close, fd)
        self.addCleanup(self.kill_child, fd)
        return fd

    def test_killed_background_launcher_leaves_child_accounted_for(self):
        low = self.job("heavy", 4, "1G", flags=self.low)
        self.started("heavy")
        fd = self.child_fd("heavy")
        low.kill()
        self.assertEqual(low.wait(timeout=5), -signal.SIGKILL)
        self.assertTrue(self.status_has("running heavy  |  background"))
        self.job("cpu", 4, "1M")
        self.started("cpu")
        self.job("mem", 1, "2G")
        self.wait_for(lambda: self.status_has("waiting mem"))
        self.stop_job("cpu")
        self.kill_child(fd)
        self.started("mem")

    def test_background_command_goes_with_the_unit_its_agent_ran_in(self):
        inside = ("systemd-run", "--user", "--scope", "--quiet")
        if not scope.quiet(*inside, "true"):
            self.skipTest("No systemd user manager")
        plain, agent = self.command, f"agent-run-test-{os.getpid()}.scope"
        self.command = lambda *args: [*inside, f"--unit={agent}", "--", *plain(*args)]
        self.job("bound", 1, "1M", flags=self.low)
        self.started("bound")
        fd = self.child_fd("bound")
        self.assertTrue(scope.quiet("systemctl", "--user", "kill", "--signal=KILL", agent))
        self.assertTrue(select.select([fd], [], [], 4)[0])

    def test_background_cancellation_cleans_up_scope_even_across_sessions(self):
        code = """
import os, signal, subprocess, sys
from pathlib import Path
name, root = sys.argv[1:]
signal.signal(signal.SIGTERM, lambda *_: sys.exit(47))
scoped = "/agent-run-" in Path("/proc/self/cgroup").read_text()
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(20)"], start_new_session=scoped)
(Path(root) / "worker.pid").write_text(str(child.pid))
signal.pause()
"""
        job = self.job("cancel", 1, "1M", code=code, flags=self.low)
        self.started("worker")
        worker = self.child_fd("worker")
        job.terminate()
        self.assertEqual(job.wait(timeout=5), 47)
        self.assertTrue(select.select([worker], [], [], 2)[0])
