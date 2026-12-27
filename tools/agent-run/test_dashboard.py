import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from unittest.mock import patch

from agent_run import GIB
import agent_run_dashboard as dashboard
from test_agent_run import ENTRY, ROOT


class DashboardTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.state = self.root / "agent-run"
        self.state.mkdir()
        (self.state / "waiting").mkdir()
        self.now = time.monotonic()
        self.source = dashboard.Snapshot(self.state)
        sampler = patch("agent_run_cpu.read_anchor", return_value=None)
        sampler.start()
        self.addCleanup(sampler.stop)

    def record(self, path, data, *, locked=True, prefix=b""):
        path.write_bytes(prefix + json.dumps(data).encode())
        if locked:
            stream = path.open("rb")
            self.addCleanup(stream.close)
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def job(self, identifier, **overrides):
        job = dict(id=identifier, queued=self.now - 10, pid=os.getpid(),
                   cores=1, mem=GIB, estimate=60, label=identifier, cwd="/example/repo")
        job.update(overrides)
        return job

    def test_snapshot_orders_waiters_and_explains_admission(self):
        self.record(self.state / "config.json", {"max_cores": 4, "aging_seconds": 5}, locked=False)
        self.record(self.state / "slot-0.lock",
                    self.job("older", started=self.now - 4, command="make test", cores=3))
        for name, job in {
            "aged": self.job("aged", cores=2),
            "short": self.job("short", estimate=2, queued=self.now - 1),
            "long": self.job("long", queued=self.now - 2),
        }.items():
            self.record(self.state / "waiting" / (name + ".json"), job)
        self.record(self.state / "slot-1.lock", self.job("stale"), locked=False)
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 24 * GIB, 1)):
            result = self.source()
        running, = result["running"]
        self.assertEqual(running["command"], "make test")
        self.assertEqual(running["cwd"], "/example/repo")
        self.assertEqual(running["pid"], os.getpid())
        self.assertGreaterEqual(running["held_seconds"], 4)
        self.assertLessEqual(running["remaining_seconds"], 56)
        self.assertTrue(running["owner_chain"])
        waiting = result["waiting"]
        self.assertEqual([job["id"] for job in waiting], ["aged", "short", "long"])
        self.assertEqual(waiting[0]["admission"], "Reserved CPU capacity")
        self.assertEqual(waiting[1]["admission"], "Draining for aged waiter")
        self.assertGreaterEqual(waiting[0]["wait_seconds"], 10)
        self.assertEqual(result["machine"]["reserve_mem"], 6 * GIB)

    def test_priority_and_background_reason_include_running_and_legacy_history(self):
        directory = self.state / "waiting-background"
        directory.mkdir()
        self.record(self.state / "priorities.json", {"max_mem": "1G"}, locked=False)
        self.record(self.state / "slot-0.lock",
                    self.job("held", started=self.now - 3, priority="background", protected=True))
        self.record(directory / "next.json", self.job("next", priority="background"))
        past = dict(time=time.time(), exit_code=0, wait_seconds=1, hold_seconds=2)
        (self.state / "telemetry.jsonl").write_text(
            json.dumps(past) + "\n" + json.dumps(dict(past, priority="background")) + "\n")
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 24 * GIB, 1)):
            result = self.source()
        self.assertTrue(result["running"][0]["protected"])
        self.assertEqual(result["waiting"][0]["priority"], "background")
        self.assertEqual(result["waiting"][0]["admission"], "Background memory ceiling")
        self.assertEqual([j["priority"] for j in result["recent"]], ["background", "normal"])
        self.assertEqual({p.name for p in self.state.iterdir()},
                         {"waiting", "waiting-background", "priorities.json", "slot-0.lock", "telemetry.jsonl"})

    def test_idle_queue_backfills_behind_aged_waiter_blocked_by_live_memory(self):
        self.record(self.state / "waiting" / "large.json", self.job("large", mem=12 * GIB))
        self.record(self.state / "waiting" / "small.json", self.job("small", queued=self.now - 1))
        self.record(self.state / "config.json", {"aging_seconds": 5}, locked=False)
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 15 * GIB, 1)):
            large, small = self.source()["waiting"]
        self.assertEqual(large["admission"], "Live memory headroom")
        self.assertEqual(small["admission"], "Ready in this snapshot")

    def test_dashboard_uses_the_shared_cpu_signal_without_writing_cache(self):
        from agent_run_cpu import Anchor, measure_cpu

        self.record(self.state / "waiting" / "cpu.json", self.job("cpu"))
        cpus = tuple(range(16))
        old = Anchor(10, "test boot", cpus, (0, 0, 0, 0, 0, 0, 0, 0))
        current = Anchor(11, "test boot", cpus, (1600, 0, 0, 0, 0, 0, 0, 0))
        with patch("agent_run_cpu.read_anchor", return_value=old):
            measure_cpu(self.state, False, write=True)
        cache = self.state / "cpu-sample.json"
        original = cache.read_bytes()
        with patch("agent_run_cpu.read_anchor", return_value=current), \
                patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 24 * GIB, 0)):
            snapshot = self.source()
        self.assertEqual(snapshot["machine"]["cpu_signal"], "short window")
        self.assertEqual(snapshot["machine"]["busy_cores"], 16)
        self.assertEqual(snapshot["waiting"][0]["admission"], "Live CPU usage")
        self.assertEqual(cache.read_bytes(), original)

    def test_snapshot_reports_vram_reservations(self):
        self.record(self.state / "config.json", {"reserve_vram": "0"}, locked=False)
        self.record(self.state / "slot-0.lock", self.job("model", started=self.now - 4, vram=12 * GIB))
        self.record(self.state / "waiting" / "next.json", self.job("next", vram=8 * GIB))
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 24 * GIB, 1)), \
                patch("agent_run_dashboard.configured_gpu", return_value=("0000:03:00.0", 16 * GIB, 13 * GIB)):
            result = self.source()
        machine = result["machine"]
        self.assertEqual((machine["vram"], machine["reserved_vram"], machine["vram_used"]),
                         (16 * GIB, 12 * GIB, 13 * GIB))
        self.assertEqual(result["waiting"][0]["admission"], "Live VRAM headroom")

    def test_idle_backfill_skips_exclusive_waiter_behind_aged_head(self):
        self.record(self.state / "config.json", {"aging_seconds": 5}, locked=False)
        self.record(self.state / "waiting" / "large.json", self.job("large", queued=self.now - 20, mem=12 * GIB))
        self.record(self.state / "waiting" / "bench.json", self.job("bench", exclusive=True))
        self.record(self.state / "waiting" / "small.json", self.job("small", queued=self.now - 1))
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 15 * GIB, 1)):
            large, bench, small = self.source()["waiting"]
        self.assertEqual(large["admission"], "Live memory headroom")
        self.assertEqual(bench["admission"], "Exclusive job must reach the front")
        self.assertEqual(small["admission"], "Ready in this snapshot")

    def test_idle_exclusive_head_holds_priority_without_draining(self):
        self.record(self.state / "waiting" / "bench.json", self.job("bench", exclusive=True, mem=12 * GIB))
        self.record(self.state / "waiting" / "small.json", self.job("small", queued=self.now - 1))
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 15 * GIB, 1)):
            bench, small = self.source()["waiting"]
        self.assertEqual(bench["admission"], "Live memory headroom")
        self.assertEqual(small["admission"], "Exclusive job bench has priority")

    def test_snapshot_explains_exclusive_gpu_waits(self):
        self.record(self.state / "slot-0.lock", self.job("model", started=self.now - 4, vram=GIB))
        self.record(self.state / "waiting" / "solo.json", self.job("solo", gpu_exclusive=True))
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 24 * GIB, 1)), \
                patch("agent_run_dashboard.configured_gpu", return_value=("0000:03:00.0", 16 * GIB, 2 * GIB)):
            result = self.source()
        waiting, = result["waiting"]
        self.assertTrue(waiting["gpu_exclusive"])
        self.assertEqual(waiting["admission"], "GPU in use")

    def test_snapshot_shows_machine_exclusive_drain(self):
        self.record(self.state / "slot-0.lock", self.job("build", started=self.now - 4))
        self.record(self.state / "waiting" / "bench.json", self.job("bench", exclusive=True))
        self.record(self.state / "waiting" / "next.json", self.job("next", estimate=1))
        self.record(self.state / "waiting" / "later.json", self.job("later", estimate=3600))
        (self.state / "exclusive-drain").symlink_to("bench")
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 24 * GIB, 1)):
            bench, short, later = self.source()["waiting"]
        self.assertTrue(bench["exclusive"])
        self.assertEqual(bench["admission"], "Exclusive job bench draining")
        # The build has about 56s left, so only the 1s job can backfill.
        self.assertEqual(short["admission"], "Ready in this snapshot")
        self.assertEqual(later["admission"], "Exclusive job bench draining")

    def test_snapshot_shows_running_and_completed_machine_exclusive_jobs(self):
        self.record(self.state / "slot-0.lock", self.job("bench", started=self.now - 4, exclusive=True))
        self.record(self.state / "waiting" / "build.json", self.job("build"))
        self.record(self.state / "telemetry.jsonl",
                    dict(time=100, label="previous", wait_seconds=2, hold_seconds=9,
                         exit_code=0, exclusive=True), locked=False)
        with patch("agent_run_dashboard.host_resources", return_value=(16, 32 * GIB, 24 * GIB, 1)):
            result = self.source()
        self.assertTrue(result["running"][0]["exclusive"])
        self.assertEqual(result["waiting"][0]["admission"], "Exclusive job bench running")
        self.assertTrue(result["recent"][0]["exclusive"])

    def test_legacy_lease_and_telemetry_survive_partial_records(self):
        self.record(self.state / "slot-0.lock", self.job("legacy", started=self.now - 1))
        (self.state / "telemetry.jsonl").write_text(
            json.dumps(dict(time=100, label="done", wait_seconds=2.5, hold_seconds=9, exit_code=0))
            + '\n{"incomplete":\n')
        result = self.source()
        self.assertTrue(result["running"][0]["command"])
        event, = result["recent"]
        self.assertEqual((event["wait_seconds"], event["hold_seconds"]), (2.5, 9))
        self.assertNotIn("usage", event)
        self.assertEqual(result["history"], [event])

    def test_completion_history_includes_usage_and_cli_suggestions(self):
        legacy = dict(time=100, label="old", wait_seconds=2.5, hold_seconds=9, exit_code=0)
        modern = dict(time=200, label="bench", wait_seconds=3, hold_seconds=10, exit_code=0,
                      cores=1, mem=256 << 20, estimate=30, vram=123 << 10,
                      usage=dict(wall_seconds=10, peak_cores=2.2, avg_cores=1.5,
                                 peak_rss=80 << 20, peak_vram=None))
        invalid = dict(modern, time=150, usage={"wall_seconds": "invalid"})
        log = self.state / "telemetry.jsonl"
        log.write_text("".join(json.dumps(event) + "\n" for event in [legacy] * 25 + [invalid, modern]))

        result = self.source()
        self.assertEqual(len(result["history"]), 27)
        self.assertEqual(result["recent"], result["history"][:20])
        job, partial = result["history"][:2]
        self.assertEqual(job["usage"], modern["usage"])
        self.assertEqual(job["requested"]["vram"], 123 << 10)
        self.assertEqual(job["overused"], ["cores"])
        self.assertEqual(job["overasked"], ["memory", "time"])
        self.assertEqual(job["suggested_flags"], "--cores 3 --mem 128M --est 12s --vram 123K")
        self.assertNotIn("usage", partial)

    def test_dashboard_reads_readonly_copy_and_leaves_absent_state_absent(self):
        self.record(self.state / "slot-0.lock", self.job("unlocked", started=self.now), locked=False)
        self.record(self.state / "slot-1.lock", self.job("active", started=self.now))
        paths = list(self.state.rglob("*")) + [self.state]
        for path in paths:
            self.addCleanup(path.chmod, path.stat().st_mode & 0o777)
            path.chmod(0o555 if path.is_dir() else 0o444)
        before = {path: (path.stat().st_mtime_ns, path.stat().st_mode) for path in paths}
        contents = {path: path.read_bytes() for path in paths if path.is_file()}
        with patch("fcntl.flock", side_effect=AssertionError("dashboard acquired a lock")):
            self.assertEqual([job["id"] for job in self.source()["running"]], ["active"])
            missing = self.root / "missing"
            self.assertEqual(dashboard.Snapshot(missing)()["waiting"], [])
        self.assertFalse(missing.exists())
        self.assertEqual(list(self.state.rglob("*")) + [self.state], paths)
        self.assertEqual({path: (path.stat().st_mtime_ns, path.stat().st_mode) for path in paths}, before)
        self.assertEqual({path: path.read_bytes() for path in contents}, contents)

    def test_unmanaged_processes_exclude_running_process_trees(self):
        proc = self.root / "proc"
        proc.mkdir()

        def write_process(pid, name, parent, ticks, rss):
            directory = proc / str(pid)
            directory.mkdir(exist_ok=True)
            fields = ["0"] * 22
            fields[0], fields[1] = "S", str(parent)
            fields[11], fields[19], fields[21] = str(ticks), str(pid), str(rss)
            (directory / "stat").write_text(f"{pid} ({name}) " + " ".join(fields))

        write_process(31, "agent-run", 1, 20, 100)
        write_process(32, "managed (worker)", 31, 20, 800)
        write_process(33, "unmanaged", 1, 20, 400)
        previous = dashboard.Processes(proc)
        write_process(32, "managed (worker)", 31, 220, 800)
        write_process(33, "unmanaged", 1, 80, 400)
        current = dashboard.Processes(proc)
        result = current.heavy(previous.rows, 2, {31})
        for ranking in ("cpu", "rss"):
            row, = result[ranking]
            self.assertEqual(row["pid"], 33)
            self.assertEqual(row["cpu_percent"], 60 / current.hz / 2 * 100)

    def test_cpu_time_uses_active_ticks_and_excludes_guest_double_counting(self):
        proc = self.root / "proc"
        proc.mkdir()
        stat_file = proc / "stat"
        stat_file.write_text("cpu 10 2 3 20 1 2 1 1 8 1\n")
        self.assertEqual(dashboard.cpu_times(proc), (19, 40))

    def test_live_usage_measures_command_tree_and_inherited_holder(self):
        from agent_run_usage import Process, TICKS_PER_SECOND

        def process(pid, parent, session, ticks, rss, start=None):
            return Process(pid, "worker", parent, session, start or pid, ticks * TICKS_PER_SECOND, 0, rss)

        with patch("agent_run_dashboard.process_rows", return_value={
                10: process(10, 1, 1, 4, 100),
                11: process(11, 10, 11, 3, 30),
                12: process(12, 11, 11, 5, 40),
                13: process(13, 1, 11, 3, 50),
                14: process(14, 12, 14, 1, 20),
                15: process(15, 1, 1, 9, 200),
        }):
            processes = dashboard.Processes(self.root)
        previous = {
            11: process(11, 10, 11, 2, 30),
            12: process(12, 11, 11, 2, 40),
            13: process(13, 1, 11, 1, 50, start=100),
        }
        self.assertEqual(processes.live_usage(10, 10, {}, 2), dict(cpu_cores=None, rss=140))
        self.assertEqual(processes.live_usage(10, 10, previous, 2), dict(cpu_cores=2, rss=140))
        self.assertEqual(processes.live_usage(13, 10, previous, 2), dict(cpu_cores=2, rss=140))
        self.assertIsNone(processes.live_usage(None, 10, previous, 2))

    def test_maven_adapter_reads_common_git_dir_and_lock_prefixed_records(self):
        repo = self.root / "example"
        repo.mkdir()
        common = self.root / "shared.git"
        gitdir = common / "worktrees" / "example"
        gitdir.mkdir(parents=True)
        (repo / ".git").write_text("gitdir: ../shared.git/worktrees/example\n")
        (gitdir / "commondir").write_text("../..\n")
        (common / "maven-running").mkdir()
        (common / "maven-waiters").mkdir()
        self.record(self.state / "config.json", {"maven_repos": [str(repo)]}, locked=False)
        self.record(common / "maven-running" / ("a" * 32 + ".lease"),
                    dict(kind="verify", worktree="example", admitted=self.now - 2,
                         cpuCores=4, memoryBytes=2 * GIB), prefix=b"\0")
        self.record(common / "maven-waiters" / ("b" * 32 + ".request"),
                    dict(kind="test", enqueued=self.now - 1, submitted=self.now - 1, estimate=60,
                         admission=dict(reason="memory", updated=time.time())), prefix=b"\0")
        repo_data, = self.source()["maven"]
        self.assertEqual(repo_data["repo"], str(repo))
        self.assertEqual(repo_data["running"][0]["label"], "verify")
        self.assertEqual(repo_data["running"][0]["pid"], os.getpid())
        self.assertEqual(repo_data["waiting"][0]["admission"], "memory")

    def test_http_endpoints_and_loopback_host_check(self):
        (self.state / "telemetry.jsonl").write_text(json.dumps(dict(
            label="done", cwd="/example/repo", cores=2, mem=GIB, estimate=60, exit_code=0,
            wait_seconds=5, hold_seconds=10, time=time.time() - 60)) + "\n")
        analytics = dashboard.Analytics(self.state, threads=dashboard.Analytics(self.state).threads)
        server = dashboard.make_server(self.source, 0, analytics)
        with server:
            worker = threading.Thread(target=server.serve_forever)
            worker.start()
            try:
                host, port = server.server_address
                self.assertEqual(host, "127.0.0.1")
                url = f"http://{host}:{port}"
                with urlopen(url + "/", timeout=3) as response:
                    self.assertEqual(response.headers.get_content_type(), "text/html")
                    page = response.read().decode()
                    self.assertIn("Agent Run Dashboard", page)
                    self.assertIn("/api/status", page)
                with urlopen(url + "/api/status", timeout=3) as response:
                    self.assertEqual(response.headers.get_content_type(), "application/json")
                    self.assertEqual(response.headers["Cache-Control"], "no-store")
                    self.assertIn("machine", json.load(response))
                with urlopen(url + "/api/analytics?hours=24&group=command", timeout=3) as response:
                    result = json.load(response)
                    self.assertEqual(result["summary"]["runs"], 1)
                    self.assertEqual(result["groups"][0]["name"], "?")
                for route, headers, code in [
                    ("/missing", {}, 404), ("/api/status", {"Host": "other.invalid"}, 403),
                    ("/api/analytics?hours=soon", {}, 400), ("/api/analytics?group=agent", {}, 400),
                ]:
                    with self.assertRaises(HTTPError) as error:
                        urlopen(Request(url + route, headers=headers), timeout=3)
                    with error.exception as response:
                        self.assertEqual(response.code, code)
            finally:
                server.shutdown()
                worker.join()

    def test_runner_publishes_display_command_without_arbitrary_arguments(self):
        (self.root / "host.json").write_text(json.dumps([16, 32 * GIB, 24 * GIB, 1]))
        result = subprocess.run(
            [sys.executable, "-c", ENTRY, str(ROOT), "--cores", "1", "--mem", "1M",
             "--label", "Synthetic job", "--", "/bin/true", "--token", "synthetic-secret"],
            env=dict(os.environ, XDG_STATE_HOME=str(self.root)),
            cwd=self.root, capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        lease = (self.state / "slot-0.lock").read_text()
        self.assertNotIn("synthetic-secret", lease)
        self.assertEqual(json.loads(lease)["command"], "true …")
        self.assertEqual(json.loads(lease)["label"], "Synthetic job")
        self.assertEqual(json.loads(lease)["cwd"], str(self.root))


if __name__ == "__main__":
    unittest.main()
