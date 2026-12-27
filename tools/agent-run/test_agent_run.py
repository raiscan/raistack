import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parent
# Stub only the live host counters so these jobs can test admission even during
# an unrelated build. All processes use the real CLI, state files and flock.
ENTRY = """
import json, os, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv.pop(1))
import agent_run
import agent_run_cpu
agent_run.host_resources = lambda: json.loads(
    (Path(os.environ['XDG_STATE_HOME']) / 'host.json').read_text())
gpu = Path(os.environ['XDG_STATE_HOME']) / 'gpu.json'
agent_run.gpu_resources = lambda selector=None: json.loads(gpu.read_text()) if gpu.exists() else None
cpu = Path(os.environ['XDG_STATE_HOME']) / 'cpu.json'
def cpu_anchor():
    if not cpu.exists():
        return None
    epoch, change_at = json.loads(cpu.read_text())
    now = time.clock_gettime(time.CLOCK_BOOTTIME)
    total = round(max(0, now - epoch) * 3200)
    busy = round(max(0, min(now, change_at) - epoch) * 3200)
    return agent_run_cpu.Anchor(now, "test boot", tuple(range(32)),
                                (busy, 0, 0, total - busy, 0, 0, 0, 0))
agent_run_cpu.read_anchor = cpu_anchor
import agent_run_net
net = Path(os.environ['XDG_STATE_HOME']) / 'net.json'
agent_run_net.probe = lambda targets, timeout=2: json.loads(net.read_text()) if net.exists() else True
agent_run_net.REFRESH_SECONDS = .1
agent_run_net.GAP_SECONDS = 3
sys.exit(agent_run.main())
"""

JOB = """
from pathlib import Path
import os, sys, time
name, root = sys.argv[1:]
root = Path(root)
(root / (name + '.pid')).write_text(str(os.getpid()))
while not (root / (name + '.stop')).exists():
    time.sleep(.02)
"""

TREE_JOB = """
import subprocess, sys

worker = '''
import time
allocation = bytearray(24 << 20)
for i in range(0, len(allocation), 4096):
    allocation[i] = 1
wall = time.monotonic() + 1.2
cpu = time.process_time() + .12
while time.monotonic() < wall or time.process_time() < cpu:
    pass
'''
children = [subprocess.Popen([sys.executable, "-c", worker]) for _ in range(2)]
assert [child.wait() for child in children] == [0, 0]
"""


class BackfillTests(unittest.TestCase):
    """Admission decisions while an exclusive job drains the queue."""

    def setUp(self):
        sys.path.insert(0, str(ROOT))
        import agent_run
        self.agent_run = agent_run
        self.budget = agent_run.Budget(8, 8, 8, 8, 300, 0, 0)

    def choose(self, waiting, running, now):
        turn = self.agent_run.exclusive_turn(waiting, running, self.budget)
        return self.agent_run.select(waiting, running, self.budget, now, True, turn)

    def test_overdue_job_opens_a_window_as_long_as_its_overrun(self):
        # A 30m job is 1h overdue: the drain is expected to take about 1h more.
        running = [dict(id="slow", cores=2, mem=2, started=0, estimate=1800)]
        bench = dict(id="bench", cores=1, mem=1, queued=10, estimate=60, exclusive=True)
        hour = dict(id="hour", cores=1, mem=1, queued=20, estimate=3600)
        long = dict(id="long", cores=1, mem=1, queued=30, estimate=7200)
        self.assertEqual(self.choose([bench, hour, long], running, 5400), "hour")
        self.assertIsNone(self.choose([bench, long], running, 5400))
        # Just past its estimate, nothing backfills yet.
        self.assertIsNone(self.choose([bench, hour], running, 1801))

    def test_exclusive_waiters_never_backfill_and_exclusive_runs_alone(self):
        running = [dict(id="slow", cores=2, mem=2, started=0, estimate=1800)]
        bench = dict(id="bench", cores=1, mem=1, queued=10, estimate=60, exclusive=True)
        other = dict(id="other", cores=1, mem=1, queued=20, estimate=1, exclusive=True)
        self.assertIsNone(self.choose([bench, other], running, 100))
        held = [dict(bench, started=0)]
        quick = dict(id="quick", cores=1, mem=1, queued=20, estimate=1)
        self.assertIsNone(self.choose([quick], held, 100000))
        self.assertEqual(self.choose([bench, quick], [], 100), "bench")

    def test_reasons_mark_backfill_ready(self):
        running = [dict(id="slow", cores=2, mem=2, started=0, estimate=1800)]
        bench = dict(id="bench", label="bench", cores=1, mem=1, queued=10, estimate=60, exclusive=True)
        hour = dict(id="hour", label="hour", cores=1, mem=1, queued=20, estimate=3600, vram=0)
        long = dict(id="long", label="long", cores=1, mem=1, queued=30, estimate=7200, vram=0)
        waiting = [bench, hour, long]
        self.agent_run.admission_reasons(waiting, running, self.budget, 5400, True)
        self.assertEqual([job["admission"] for job in waiting],
                         ["Exclusive job bench draining", "Ready in this snapshot",
                          "Exclusive job bench draining"])


class RunnerFixture(unittest.TestCase):
    def setUp(self):
        # These fixtures are tiny, and live out of the source checkout.
        scratch = os.environ.get("TMPDIR") or "/var/tmp"
        directory = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.state = self.root / "agent-run"
        self.state.mkdir()
        self.env = dict(os.environ, XDG_STATE_HOME=str(self.root))
        self.env.pop("AGENT_RUN_PRIORITY", None)
        self.runner = ROOT
        self.using_budget()
        self.host()

    def host(self, available=32 << 30, load=0):
        # Atomically publish the sample to the parallel runners.
        sample = self.root / "host.next"
        sample.write_text(json.dumps([32, 32 << 30, available, load]))
        sample.replace(self.root / "host.json")

    def gpu(self, used=0, total=16 << 30):
        sample = self.root / "gpu.next"
        sample.write_text(json.dumps(["0000:03:00.0", total, used]))
        sample.replace(self.root / "gpu.json")

    def using_budget(self, **overrides):
        config = dict(max_cores=4, max_mem="2G", **overrides)
        (self.state / "config.json").write_text(json.dumps(config))

    def command(self, *args):
        return [sys.executable, "-c", ENTRY, str(self.runner), *args]

    def cli(self, *args):
        return subprocess.run(self.command(*args), env=self.env,
                              capture_output=True, text=True, timeout=5)

    def wait_for(self, predicate):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if result := predicate():
                return result
            time.sleep(.025)
        self.fail("Timed out waiting for synthetic job")

    def job(self, name, cores, mem, est="10m", code=JOB, flags=()):
        # Distinct working directories represent independent projects.
        cwd = self.root / name
        cwd.mkdir(exist_ok=True)  # A re-run reuses its directory.
        args = ("--cores", str(cores), "--mem", mem, "--est", est, "--label", name,
                *flags, "--", sys.executable, "-c", code, name, str(self.root))
        process = subprocess.Popen(self.command(*args), cwd=cwd, env=self.env,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        self.addCleanup(process.stderr.close)
        self.addCleanup(self.clean_job, name, process)
        return process

    def clean_job(self, name, process):
        self.stop_job(name)
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def started(self, name):
        return self.wait_for(lambda: (self.root / (name + ".pid")).is_file())

    def stop_job(self, name):
        (self.root / (name + ".stop")).touch()

    def status_has(self, line):
        status = self.cli("--status")
        self.assertEqual(status.returncode, 0, status.stderr)
        return line in status.stdout

    @staticmethod
    def kill_child(fd):
        try:
            signal.pidfd_send_signal(fd, signal.SIGKILL)
        except ProcessLookupError:
            pass


class RunnerTests(RunnerFixture):
    def test_short_cpu_sample_blocks_saturation_then_admits_despite_high_load_average(self):
        now = time.clock_gettime(time.CLOCK_BOOTTIME)
        (self.root / "cpu.json").write_text(json.dumps([now, now + 1.8]))
        self.host(load=31)
        job = self.job("sampled", 1, "512M")
        self.wait_for(lambda: self.status_has("0.0 cores"))
        self.assertFalse((self.root / "sampled.pid").exists())
        self.started("sampled")
        self.assertTrue(self.status_has("CPU: short window"))
        self.stop_job("sampled")
        self.assertEqual(job.wait(timeout=5), 0)

    def test_concurrent_admission_across_working_directories_and_memory_limit(self):
        first = self.job("first", 1, "1G")
        self.started("first")
        second = self.job("second", 1, "1G")
        self.started("second")
        third = self.job("third", 1, "1G")
        self.wait_for(lambda: self.status_has("waiting third"))
        self.assertFalse((self.root / "third.pid").exists())
        self.stop_job("first")
        self.assertEqual(first.wait(timeout=5), 0)
        self.started("third")
        self.stop_job("second")
        self.stop_job("third")
        self.assertEqual(second.wait(timeout=5), 0)
        self.assertEqual(third.wait(timeout=5), 0)
        self.assertIn("3 completed", self.cli("--stats").stdout)
        self.assertIn("waiting for 1 core / 1G", third.stderr.read())

    def test_completion_records_wait_reasons_and_launching_agent(self):
        self.env.update(T3CODE_THREAD_ID="thread-under-test", CLAUDE_CODE_SESSION_ID="session-under-test")
        first = self.job("first", 4, "1M")
        self.started("first")
        second = self.job("second", 4, "1M")
        self.wait_for(lambda: self.status_has("waiting second"))
        time.sleep(.6)
        self.stop_job("first")
        self.started("second")
        self.stop_job("second")
        self.assertEqual(first.wait(timeout=5), 0)
        self.assertEqual(second.wait(timeout=5), 0)
        events = {e["label"]: e for e in map(json.loads, (self.state / "telemetry.jsonl").read_text().splitlines())}
        waited = events["second"]
        self.assertEqual(waited["agent"]["thread"], "thread-under-test")
        self.assertGreater(waited["wait_reasons"]["Reserved CPU capacity"], .5)
        # Per-poll accounting covers the wait up to one poll interval.
        self.assertAlmostEqual(sum(waited["wait_reasons"].values()), waited["wait_seconds"], delta=.3)
        self.assertNotIn("wait_reasons", events["first"])

    def test_agent_logging_can_be_disabled(self):
        self.using_budget(log_agents=False)
        self.env.update(T3CODE_THREAD_ID="thread-under-test")
        job = self.job("quiet", 1, "1M")
        self.started("quiet")
        self.stop_job("quiet")
        self.assertEqual(job.wait(timeout=5), 0)
        event = json.loads((self.state / "telemetry.jsonl").read_text())
        self.assertNotIn("agent", event)

    def test_core_limit_and_short_job_preference(self):
        first = self.job("first", 4, "1M")
        self.started("first")
        self.job("long", 4, "1M")
        self.wait_for(lambda: self.status_has("waiting long"))
        short = self.job("short", 4, "1M", "1s")
        self.wait_for(lambda: self.status_has("waiting short"))
        self.stop_job("first")
        self.started("short")
        self.assertEqual(first.wait(timeout=5), 0)
        self.assertFalse((self.root / "long.pid").exists())
        self.stop_job("short")
        self.assertEqual(short.wait(timeout=5), 0)
        self.started("long")

    def test_aged_head_drains_before_small_waiter(self):
        self.using_budget(aging_seconds=1)
        first = self.job("first", 3, "1M")
        self.started("first")
        self.job("aged", 4, "1M")
        self.wait_for(lambda: self.status_has("waiting aged"))
        time.sleep(1.05)
        self.job("short", 1, "1M", "1s")
        self.wait_for(lambda: self.status_has("waiting short"))
        self.assertFalse((self.root / "short.pid").exists())
        self.stop_job("first")
        self.started("aged")
        self.assertEqual(first.wait(timeout=5), 0)

    def test_killed_launcher_keeps_child_lease_until_child_exits(self):
        first = self.job("first", 4, "1M")
        self.started("first")
        fd = os.pidfd_open(int((self.root / "first.pid").read_text()))
        self.addCleanup(os.close, fd)
        self.addCleanup(self.kill_child, fd)
        first.kill()
        self.assertEqual(first.wait(timeout=5), -signal.SIGKILL)
        self.assertTrue(self.status_has("running first"))
        self.job("next", 4, "1M")
        self.wait_for(lambda: self.status_has("waiting next"))
        self.kill_child(fd)
        self.started("next")

    def test_killed_waiter_cannot_block_queue(self):
        first = self.job("first", 4, "1M")
        self.started("first")
        waiter = self.job("dead", 4, "1M", "1s")
        self.wait_for(lambda: self.status_has("waiting dead"))
        waiter.kill()
        self.assertEqual(waiter.wait(timeout=5), -signal.SIGKILL)
        self.assertFalse(self.status_has("waiting dead"))
        self.job("next", 4, "1M")
        self.stop_job("first")
        self.started("next")

    def queued_then_killed(self, sig, flags=()):
        first = self.job("first", 4, "1M")
        self.started("first")
        waiter = self.job("retried", 4, "1M", flags=flags)
        self.wait_for(lambda: self.status_has("waiting retried"))
        later = self.job("later", 4, "1M", flags=flags)
        self.wait_for(lambda: self.status_has("waiting later"))
        waiter.send_signal(sig)
        self.assertEqual(waiter.wait(timeout=5), -sig if sig == signal.SIGKILL else 128 + sig)
        return first, later

    def check_rerun_keeps_place_and_age(self, sig):
        first, later = self.queued_then_killed(sig)
        self.assertTrue(self.status_has("detached retried"))
        self.assertTrue(self.status_has("1 waiting, 1 detached"))
        time.sleep(.5)
        resubmitted = time.monotonic()
        retry = self.job("retried", 4, "1M")
        self.wait_for(lambda: self.status_has("waiting retried"))
        self.stop_job("first")
        self.started("retried")
        since_retry = time.monotonic() - resubmitted
        self.assertFalse((self.root / "later.pid").exists())
        self.stop_job("retried")
        self.assertEqual(retry.wait(timeout=5), 0)
        self.assertIn("re-attached to its queued ticket", retry.stderr.read())
        self.started("later")
        self.stop_job("later")
        self.assertEqual(later.wait(timeout=5), 0)
        waits = {event["label"]: event["wait_seconds"] for event in
                 map(json.loads, (self.state / "telemetry.jsonl").read_text().splitlines())}
        # The retried job's wait counts from its first submission.
        self.assertGreater(waits["retried"], since_retry)

    def test_rerun_after_sigterm_timeout_keeps_place_and_age(self):
        self.check_rerun_keeps_place_and_age(signal.SIGTERM)

    def test_rerun_after_sigkill_timeout_keeps_place_and_age(self):
        self.check_rerun_keeps_place_and_age(signal.SIGKILL)

    def test_detached_ticket_expires_without_blocking(self):
        self.using_budget(ticket_seconds=1)
        first, later = self.queued_then_killed(signal.SIGTERM)
        # The waiting job observes connectivity, which starts the clock.
        self.wait_for(lambda: self.status_has("counting: online"))
        time.sleep(1.1)
        self.assertFalse(self.status_has("detached retried"))
        self.stop_job("first")
        self.started("later")
        self.assertFalse((self.root / "retried.pid").exists())  # It never takes a turn.
        self.stop_job("later")
        self.assertEqual(later.wait(timeout=5), 0)
        self.job("after", 4, "1M")
        self.started("after")
        self.assertEqual(list((self.state / "waiting").iterdir()), [])

    def test_detached_ticket_expiry_pauses_while_offline(self):
        self.using_budget(ticket_seconds=1)
        (self.root / "net.json").write_text("false")
        first, later = self.queued_then_killed(signal.SIGTERM)
        time.sleep(1.5)  # Longer than the lifetime, but offline throughout.
        self.assertTrue(self.status_has("paused: model APIs unreachable"))
        self.assertTrue(self.status_has("detached retried"))
        (self.root / "net.json").write_text("true")
        self.wait_for(lambda: self.status_has("counting: online"))
        self.assertTrue(self.status_has("detached retried"))  # A fresh full window.
        time.sleep(1.1)
        self.assertFalse(self.status_has("detached retried"))
        self.stop_job("first")
        self.started("later")
        self.assertEqual(list((self.state / "waiting").iterdir()), [])

    def check_reattach(self, flags, attached, **config):
        self.using_budget(**config)
        self.queued_then_killed(signal.SIGTERM, flags)
        retry = self.job("retried", 4, "1M", flags=flags)
        self.wait_for(lambda: self.status_has("waiting retried"))
        self.stop_job("first")
        self.wait_for(lambda: (self.root / "later.pid").exists() or (self.root / "retried.pid").exists())
        self.assertEqual((self.root / "retried.pid").exists(), attached)
        self.stop_job("later")
        self.stop_job("retried")
        self.assertEqual(retry.wait(timeout=5), 0)
        self.assertEqual("re-attached" in retry.stderr.read(), attached)

    def test_reattach_can_require_a_key(self):
        self.check_reattach((), False, reattach=False)

    def test_key_reattaches_when_automatic_reattach_is_off(self):
        self.check_reattach(("--key", "build"), True, reattach=False)

    def test_zero_ticket_lifetime_restores_old_behaviour(self):
        self.check_reattach((), False, ticket_seconds=0)

    def test_rerun_beside_a_live_waiter_queues_separately(self):
        self.job("first", 4, "1M")
        self.started("first")
        self.job("twin", 4, "1M")
        self.wait_for(lambda: self.status_has("waiting twin"))
        twin = self.job("twin", 4, "1M")
        self.wait_for(lambda: self.cli("--status").stdout.count("waiting twin") == 2)
        twin.terminate()
        self.assertIn("same command is already waiting", twin.communicate(timeout=5)[1])

    def test_signal_forwarding_and_child_exit_code(self):
        code = """
from pathlib import Path
import os, signal, sys
name, root = sys.argv[1:]
def received(*_):
    sys.exit(47)
signal.signal(signal.SIGTERM, received)
(Path(root) / (name + '.pid')).write_text(str(os.getpid()))
while True:
    signal.pause()
"""
        process = self.job("signal", 4, "1M", code=code)
        self.started("signal")
        process.terminate()
        self.assertEqual(process.wait(timeout=5), 47)
        result = self.cli("--", sys.executable, "-c", "raise SystemExit(37)")
        self.assertEqual(result.returncode, 37, result.stderr)

    def test_java_hint_is_opt_in_and_preserves_options(self):
        self.env["JAVA_TOOL_OPTIONS"] = "-Dexample=kept"
        command = ("--", sys.executable, "-c", "import os; print(os.environ['JAVA_TOOL_OPTIONS'])")
        self.assertEqual(self.cli(*command).stdout.strip(), "-Dexample=kept")
        self.assertEqual(self.cli("--cores", "2", "--java-cores", *command).stdout.strip(),
                         "-Dexample=kept -XX:ActiveProcessorCount=2")

    def test_live_memory_and_load_gate_even_when_budget_is_empty(self):
        self.host(available=6 << 30)
        job = self.job("live", 1, "1M")
        self.wait_for(lambda: self.status_has("waiting live"))
        self.host(load=30)
        time.sleep(.35)
        self.assertFalse((self.root / "live.pid").exists())
        self.host()
        self.started("live")
        self.stop_job("live")
        self.assertEqual(job.wait(timeout=5), 0)

    def test_defaults_for_maven_and_bench(self):
        from agent_run import defaults

        self.assertEqual((4, 4 << 30, 600), defaults(["./mvnw", "test"]))
        for worker_args in (["--jobs", "2"], ["--jobs=2"]):
            command = ["java", "-jar", "tool.jar", "bench", "run", *worker_args]
            self.assertEqual((2, 3 << 30, 600), defaults(command))

    def test_vram_reservations_serialize_gpu_jobs_only(self):
        self.gpu()
        first = self.job("first", 1, "1M", flags=("--vram", "10G"))
        self.started("first")
        second = self.job("second", 1, "1M", flags=("--vram", "10G"))
        self.wait_for(lambda: self.status_has("waiting second"))
        cpu = self.job("cpu", 1, "1M")
        self.started("cpu")
        self.assertTrue(self.status_has("GPU 0000:03:00.0 budget 15G VRAM"))
        self.assertFalse((self.root / "second.pid").exists())
        self.stop_job("first")
        self.assertEqual(first.wait(timeout=5), 0)
        self.started("second")
        for name, job in (("second", second), ("cpu", cpu)):
            self.stop_job(name)
            self.assertEqual(job.wait(timeout=5), 0)
        self.assertIn("waiting for 1 core / 1M / 10G VRAM", second.stderr.read())

    def test_live_vram_gates_gpu_jobs_but_not_cpu_jobs(self):
        self.gpu(used=16 << 30)
        cpu = self.job("cpu", 1, "1M")
        self.started("cpu")
        gpu = self.job("gpu", 1, "1M", flags=("--vram", "4G"))
        self.wait_for(lambda: self.status_has("waiting gpu"))
        self.gpu(used=4 << 30)
        self.started("gpu")
        for name, job in (("cpu", cpu), ("gpu", gpu)):
            self.stop_job(name)
            self.assertEqual(job.wait(timeout=5), 0)

    def test_exclusive_gpu_job_waits_for_and_blocks_gpu_jobs(self):
        self.gpu()
        small = self.job("small", 1, "1M", flags=("--vram", "1G"))
        self.started("small")
        exclusive = self.job("exclusive", 1, "1M", flags=("--gpu-exclusive",))
        self.wait_for(lambda: self.status_has("waiting exclusive"))
        self.stop_job("small")
        self.assertEqual(small.wait(timeout=5), 0)
        self.started("exclusive")
        self.assertTrue(self.status_has("1 core / 1M / exclusive GPU"))
        later = self.job("later", 1, "1M", flags=("--vram", "1G"))
        self.wait_for(lambda: self.status_has("waiting later"))
        cpu = self.job("cpu", 1, "1M")
        self.started("cpu")
        self.assertFalse((self.root / "later.pid").exists())
        self.stop_job("exclusive")
        self.assertEqual(exclusive.wait(timeout=5), 0)
        self.started("later")
        for name, job in (("later", later), ("cpu", cpu)):
            self.stop_job(name)
            self.assertEqual(job.wait(timeout=5), 0)

    def test_machine_exclusive_head_drains_and_blocks_new_jobs(self):
        first = self.job("first", 1, "1M")
        self.started("first")
        bench = self.job("bench", 1, "1M", flags=("--exclusive",))
        self.wait_for(lambda: (self.state / "exclusive-drain").is_symlink())
        self.assertTrue(self.status_has("Exclusive job bench draining"))
        later = self.job("later", 1, "1M", "1h")
        self.wait_for(lambda: self.status_has("waiting later"))
        # A job that should end before the running job does fills the drain.
        short = self.job("short", 1, "1M", "1s")
        self.started("short")
        self.assertFalse((self.root / "bench.pid").exists())
        self.assertFalse((self.root / "later.pid").exists())

        self.stop_job("first")
        self.assertEqual(first.wait(timeout=5), 0)
        self.assertFalse((self.root / "bench.pid").exists())
        self.stop_job("short")
        self.assertEqual(short.wait(timeout=5), 0)
        self.started("bench")
        self.assertTrue(self.status_has("Exclusive job bench running"))
        self.assertFalse((self.root / "later.pid").exists())
        self.stop_job("bench")
        self.assertEqual(bench.wait(timeout=5), 0)
        self.started("later")
        self.assertIn("1 machine-exclusive", self.cli("--stats").stdout)

    def test_machine_exclusive_jobs_follow_queue_order_until_draining(self):
        self.job("first", 1, "1M", flags=("--exclusive",))
        self.started("first")
        self.job("long", 1, "1M", flags=("--exclusive",))
        self.wait_for(lambda: self.status_has("waiting long"))
        self.job("short", 1, "1M", "1s", flags=("--exclusive",))
        self.wait_for(lambda: self.status_has("waiting short"))
        self.stop_job("first")
        self.started("short")
        self.assertFalse((self.root / "long.pid").exists())
        self.stop_job("short")
        self.started("long")

    def test_killed_machine_exclusive_launcher_still_excludes_until_child_exits(self):
        bench = self.job("bench", 1, "1M", flags=("--exclusive",))
        self.started("bench")
        fd = os.pidfd_open(int((self.root / "bench.pid").read_text()))
        self.addCleanup(os.close, fd)
        self.addCleanup(self.kill_child, fd)
        bench.kill()
        self.assertEqual(bench.wait(timeout=5), -signal.SIGKILL)
        self.job("next", 1, "1M")
        self.wait_for(lambda: self.status_has("Exclusive job bench running")
                      and self.status_has("waiting next"))
        self.assertFalse((self.root / "next.pid").exists())
        self.kill_child(fd)
        self.started("next")

    def test_killed_machine_exclusive_waiter_reopens_admission(self):
        self.job("first", 1, "1M")
        self.started("first")
        bench = self.job("bench", 1, "1M", flags=("--exclusive",))
        self.wait_for(lambda: (self.state / "exclusive-drain").is_symlink())
        self.job("next", 1, "1M")
        self.wait_for(lambda: self.status_has("waiting next"))
        bench.kill()
        self.assertEqual(bench.wait(timeout=5), -signal.SIGKILL)
        self.started("next")
        self.assertTrue(self.status_has("running first"))

    def test_machine_exclusive_composes_with_gpu_exclusive_and_vram(self):
        self.gpu(used=16 << 30)
        bench = self.job("bench", 1, "1M", flags=("--exclusive", "--gpu-exclusive", "--vram", "1G"))
        self.wait_for(lambda: self.status_has("waiting bench"))
        self.assertFalse((self.root / "bench.pid").exists())
        self.gpu()
        self.started("bench")
        self.job("gpu", 1, "1M", flags=("--gpu-exclusive",))
        self.wait_for(lambda: self.status_has("waiting gpu"))
        self.assertTrue(self.status_has("Exclusive job bench running"))
        self.stop_job("bench")
        self.assertEqual(bench.wait(timeout=5), 0)
        self.started("gpu")

    def test_machine_exclusive_preserves_java_core_hint_without_gpu(self):
        command = ("--", sys.executable, "-c", "import os; print(os.environ['JAVA_TOOL_OPTIONS'])")
        self.env["JAVA_TOOL_OPTIONS"] = "-Dexample=kept"
        result = self.cli("--exclusive", "--cores", "2", "--java-cores", *command)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "-Dexample=kept -XX:ActiveProcessorCount=2")

    def test_vram_request_without_gpu_or_over_budget_fails(self):
        command = ("--", sys.executable, "-c", "raise SystemExit(99)")
        result = self.cli("--vram", "1G", *command)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("no GPU", result.stderr)
        result = self.cli("--gpu-exclusive", *command)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("no GPU", result.stderr)
        self.gpu()
        self.using_budget(max_vram="8G")
        result = self.cli("--vram", "9G", *command)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("exceeds machine budget of 4 cores / 2G / 8G VRAM", result.stderr)

    def test_gpu_discovery_prefers_largest_amdgpu_card(self):
        from agent_run import gpu_resources

        drm = self.root / "drm"
        for card, address, total, used in (("card0", "0000:19:00.0", 512 << 20, 1),
                                           ("card1", "0000:03:00.0", 16 << 30, 2)):
            device = self.root / "pci" / address
            device.mkdir(parents=True)
            (device / "mem_info_vram_total").write_text(f"{total}\n")
            (device / "mem_info_vram_used").write_text(f"{used}\n")
            (drm / card).mkdir(parents=True)
            (drm / card / "device").symlink_to(device)
        (drm / "card1-DP-1").mkdir()
        self.assertEqual(gpu_resources(drm=drm), ("0000:03:00.0", 16 << 30, 2))
        self.assertEqual(gpu_resources("card0", drm), ("0000:19:00.0", 512 << 20, 1))
        self.assertEqual(gpu_resources("0000:19:00.0", drm), ("0000:19:00.0", 512 << 20, 1))
        with self.assertRaisesRegex(ValueError, "card7"):
            gpu_resources("card7", drm)
        self.assertIsNone(gpu_resources(drm=self.root / "empty"))

    def test_oversized_request_fails_without_waiting(self):
        result = self.cli("--cores", "5", "--", sys.executable, "-c", "raise SystemExit(99)")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("exceeds machine budget", result.stderr)

    def test_usage_history_aggregates_cpu_and_concurrent_rss_of_children(self):
        result = self.cli("--cores", "2", "--mem", "256M", "--label", "forks",
                          "--", sys.executable, "-c", TREE_JOB)
        self.assertEqual(result.returncode, 0, result.stderr)
        line, = (self.state / "telemetry.jsonl").read_text().splitlines()
        event = json.loads(line)
        self.assertEqual(event["label"], "forks")
        self.assertEqual(event["command"], Path(sys.executable).name + " …")
        self.assertNotIn("allocation", line)
        used = event["usage"]
        self.assertGreaterEqual(used["wall_seconds"], 1.2)
        self.assertGreaterEqual(used["avg_cores"] * used["wall_seconds"], .24)
        self.assertGreaterEqual(used["peak_cores"], used["avg_cores"])
        self.assertGreaterEqual(used["peak_rss"], 48 << 20)
        self.assertIsNone(used["peak_vram"])
        self.assertIn("--mem", self.cli("--suggest", "--label", "forks").stdout)

    def test_usage_feedback_follows_command_output_and_preserves_exit_code(self):
        command = "import sys; print('from command', file=sys.stderr); sys.exit(47)"
        result = self.cli("--cores", "1", "--mem", "1M", "--est", "20m",
                          "--", sys.executable, "-c", command)
        self.assertEqual(result.returncode, 47)
        self.assertEqual(len(result.stderr.splitlines()), 2, result.stderr)
        command_output, feedback = result.stderr.splitlines()
        self.assertEqual(command_output, "from command")
        self.assertIn("requested 1 core / 1M / 20m", feedback)
        self.assertIn("OVER-USED memory", feedback)
        self.assertIn("over-asked time", feedback)
        self.assertIn("Next time: --cores", feedback)

    def test_suggestion_rounds_up_measured_peaks_and_wall_time(self):
        from agent_run_usage import recommend

        usage = dict(peak_cores=7.3, peak_rss=400 << 20, peak_vram=700 << 20, wall_seconds=602)
        self.assertEqual(recommend(usage),
                         dict(cores=8, mem=512 << 20, vram=832 << 20, estimate=780))
        usage.update(peak_cores=.3, peak_vram=None, wall_seconds=2.1)
        self.assertEqual(recommend(usage), dict(cores=1, mem=512 << 20, estimate=3))

    def test_suggest_uses_recent_successes_for_selected_command_shape(self):
        older = [self.usage_event("make test", cores=20) for _ in range(2)]
        recent = [self.usage_event("make test", cores=2.2) for _ in range(4)]
        recent.append(self.usage_event("make test", cores=1.2))
        failed = self.usage_event("make test", cores=25, exit_code=1)
        other = self.usage_event("make build", cores=4.1)
        self.write_events([*older, *recent, failed, other])
        suggest = ("--suggest", "--label", "repeat")
        self.assertEqual(self.cli(*suggest).stdout.strip(), "--cores 5 --mem 128M --est 12s")
        self.assertEqual(self.cli(*suggest, "--", "make", "test").stdout.strip(),
                         "--cores 3 --mem 128M --est 12s")

    def test_stats_counts_accuracy_by_label_and_accepts_legacy_events(self):
        legacy = dict(exit_code=0, wait_seconds=2, hold_seconds=30)
        self.write_events([legacy, self.usage_event("make test", cores=2.2),
                           self.usage_event("make test", cores=1.0)])
        result = self.cli("--stats")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("3 completed, 0 nonzero exits", result.stdout)
        self.assertIn("repeat: 2 measured, 1 over-used, 2 over-asked", result.stdout)
        self.write_events([dict(legacy, label="repeat", command="make test")])
        result = self.cli("--suggest", "--label", "repeat")
        self.assertEqual(result.returncode, 1)
        self.assertIn("No measured successful runs", result.stderr)

    @staticmethod
    def usage_event(command, *, cores, exit_code=0):
        return dict(label="repeat", command=command, cores=2, mem=256 << 20, estimate=30,
                    exit_code=exit_code, wait_seconds=1, hold_seconds=10,
                    usage=dict(wall_seconds=10, peak_cores=cores, avg_cores=1,
                               peak_rss=80 << 20, peak_vram=None))

    def write_events(self, events):
        (self.state / "telemetry.jsonl").write_text("".join(json.dumps(event) + "\n" for event in events))

    def test_vram_sampling_counts_inherited_drm_clients_once(self):
        from agent_run_usage import resident_vram

        proc = self.root / "proc"
        for pid, card, client, field, amount in ((100, "03", 1, "drm-resident-vram", 128),
                                                 (101, "03", 1, "drm-resident-vram", 128),
                                                 (102, "03", 2, "drm-memory-vram", 64),
                                                 (103, "04", 1, "drm-resident-vram", 512)):
            fd = proc / str(pid) / "fd"
            fd.mkdir(parents=True)
            (fd / "7").symlink_to("/dev/dri/renderD128")
            info = fd.with_name("fdinfo")
            info.mkdir()
            (info / "7").write_text(f"drm-pdev:\t0000:{card}:00.0\ndrm-client-id:\t{client}\n"
                                    f"{field}:\t{amount} MiB\n")
        self.assertEqual(resident_vram(proc, {100, 101, 102, 103}, "0000:03:00.0"), 192 << 20)
        self.assertIsNone(resident_vram(proc, {103}, "0000:03:00.0"))

    def test_unmeasured_vram_keeps_the_reservation_in_feedback_and_history(self):
        self.gpu()
        result = self.cli("--vram", "123K", "--label", "gpu", "--", "true")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("VRAM unmeasured", result.stderr)
        self.assertIn("--vram 123K", result.stderr)
        self.assertIn("--vram 123K", self.cli("--suggest", "--label", "gpu").stdout)

    def test_reaped_worker_ticks_contribute_to_peak_once(self):
        from unittest.mock import patch
        from agent_run_usage import Process, TICKS_PER_SECOND, UsageSampler

        def row(pid, parent, own, reaped):
            return Process(pid, "worker", parent, 100, pid,
                           own * TICKS_PER_SECOND, reaped * TICKS_PER_SECOND, 0)

        sampler = UsageSampler(100, 0, None)
        sampler.stop()
        with patch("agent_run_usage.process_rows", side_effect=[
                {100: row(100, 1, 0, 0), 101: row(101, 100, 1, 0)},
                {100: row(100, 1, 0, 3)},
                {100: row(100, 1, 1, 3)}]):
            sampler.sample(1)
            self.assertEqual(sampler.peak_cores, 1)
            sampler.sample(2)
            self.assertEqual(sampler.peak_cores, 2)
            sampler.sample(3)
            self.assertEqual(sampler.peak_cores, 2)


class UpdateTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                        GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@example.invalid",
                        GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@example.invalid")
        self.git("init", "-q", "-b", "main", str(self.root / "upstream"))
        self.commit("upstream", "tool.py", "one")
        self.git("clone", "-q", str(self.root / "upstream"), str(self.root / "installed"))
        # A symlinked command in another directory resolves to the checkout.
        (self.root / "bin").mkdir()
        (self.root / "bin" / "tool.py").symlink_to(self.root / "installed" / "tool.py")

    def git(self, *args, cwd=None):
        return subprocess.run(["git", *args], cwd=cwd, env=self.env, check=True,
                              capture_output=True, text=True).stdout

    def commit(self, repo, name, text):
        (self.root / repo / name).write_text(text)
        self.git("add", name, cwd=self.root / repo)
        self.git("commit", "-qm", f"{name} {text}", cwd=self.root / repo)

    def update(self):
        import io
        sys.path.insert(0, str(ROOT))
        import agent_run
        out = io.StringIO()
        previous = os.environ.copy()
        os.environ.update(self.env)
        try:
            code = agent_run.update((self.root / "bin" / "tool.py").resolve().parent, out)
        finally:
            os.environ.clear()
            os.environ.update(previous)
        return code, out.getvalue()

    def test_fast_forwards_the_resolved_checkout(self):
        self.commit("upstream", "install.sh", "two")
        code, out = self.update()
        self.assertEqual(code, 0)
        self.assertEqual((self.root / "installed" / "install.sh").read_text(), "two")
        self.assertIn("install.sh two", out)
        self.assertIn("run " + str(self.root / "installed") + "/install.sh", out)
        self.assertIn("up to date", self.update()[1])

    def test_diverged_checkout_is_left_untouched(self):
        self.commit("upstream", "tool.py", "upstream")
        self.commit("installed", "tool.py", "local")
        with self.assertRaisesRegex(ValueError, "could not fast-forward"):
            self.update()
        self.assertEqual((self.root / "installed" / "tool.py").read_text(), "local")

    def test_copy_outside_git_is_rejected(self):
        (self.root / "copy").mkdir()
        sys.path.insert(0, str(ROOT))
        import agent_run
        with self.assertRaisesRegex(ValueError, "not inside a Git checkout"):
            agent_run.update(self.root / "copy")


if __name__ == "__main__":
    unittest.main()
