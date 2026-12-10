import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import agent_run_bypass as bypass
from agent_run_usage import PAGE_SIZE, TICKS_PER_SECOND

ROOT = Path(__file__).resolve().parent


class FakeProc:
    """A synthetic /proc with stat, cmdline, environ and cwd per process."""

    def __init__(self, root):
        self.root = root
        root.mkdir()
        self.boot = time.clock_gettime(time.CLOCK_BOOTTIME)

    def add(self, pid, name, parent, argv, ticks=0, age=600, rss=1 << 20, env=None, cwd="/work"):
        path = self.root / str(pid)
        path.mkdir()
        start = round((self.boot - age) * TICKS_PER_SECOND)
        fields = ["S", parent, pid, pid] + [0] * 7 + [ticks, 0, 0, 0] + [0] * 4 + [start, 0, rss // PAGE_SIZE]
        (path / "stat").write_text(f"{pid} ({name}) " + " ".join(map(str, fields)))
        (path / "cmdline").write_bytes(b"\0".join(arg.encode() for arg in argv) + b"\0")
        (path / "environ").write_bytes(b"\0".join(f"{k}={v}".encode() for k, v in (env or {}).items()))
        (path / "cwd").symlink_to(cwd)

    def busy(self, pid, ticks):
        stat = self.root / str(pid) / "stat"
        head, _, tail = stat.read_text().rpartition(")")
        fields = tail.split()
        fields[11] = str(int(fields[11]) + ticks)
        stat.write_text(head + ") " + " ".join(fields))


class BypassScanTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.state = self.root / "agent-run"
        self.proc = FakeProc(self.root / "proc")
        for name, value in (("CLAUDE_PROJECTS", self.root / "claude"), ("CODEX_SESSIONS", self.root / "codex"),
                            ("T3_STATE", self.root / "missing.sqlite")):
            patcher = patch(f"agent_run_bypass.{name}", value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.proc.add(1, "systemd", 0, ["systemd"])
        self.proc.add(2, "t3code", 1, ["t3code"])

    def scan(self, busy=(), born=()):
        scanner = bypass.Scanner(self.state, self.proc.root)
        for pid, ticks in busy:
            self.proc.busy(pid, ticks)
        for args, options in born:  # Started and partly run since the last sample.
            self.proc.add(*args, **options)
        scanner.sampled = time.monotonic() - 1  # A one-second sample.
        return scanner.step()

    @staticmethod
    def transcript(path, lines):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(json.dumps(line) + "\n" for line in lines))

    @staticmethod
    def stamp(ago):
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - ago))

    def test_claude_job_records_thread_session_cwd_and_description(self):
        self.transcript(self.root / "claude/-work/s1.jsonl", [dict(timestamp=self.stamp(700), message=dict(
            role="assistant", content=[dict(type="tool_use", name="Bash", input=dict(
                command="cd app && mvn -q test", description="Run the module tests"))]))])
        tags = dict(T3CODE_THREAD_ID="thread-1", CLAUDE_CODE_SESSION_ID="s1", OTHER_VALUE="hidden")
        self.proc.add(10, "claude", 2, ["claude"], env=tags)
        self.proc.add(11, "zsh", 10, ["zsh", "-c", "…"], env=tags)
        self.proc.add(12, "mvn", 11, ["mvn", "-q", "test"], env=tags, cwd="/work/app")
        self.proc.add(13, "java", 12, ["java", "-cp", "x"], env=tags)
        with patch("agent_run_bypass.thread_title", return_value="Fix the parser"):
            [found] = self.scan([(13, 3 * TICKS_PER_SECOND)])
        self.assertEqual((found["harness"], found["thread"], found["title"], found["session"]),
                         ("claude", "thread-1", "Fix the parser", "s1"))
        self.assertEqual((found["pid"], found["cwd"], found["command"]), (12, "/work/app", "mvn -q test"))
        self.assertGreaterEqual(found["cores"], 2.9)
        self.assertEqual((found["why"], found["why_source"]), ("Run the module tests", "Bash description"))
        self.assertNotIn("hidden", json.dumps(found))  # Other environment values are never kept.

    def test_codex_command_without_a_shell_and_why_from_its_thread_log(self):
        self.transcript(self.root / "codex/2026/12/04/rollout-x-th1.jsonl", [
            dict(timestamp=self.stamp(700), payload=dict(type="message", role="assistant", content=[
                dict(type="output_text", text="Benchmark the change.")])),
            dict(timestamp=self.stamp(700), payload=dict(type="custom_tool_call", name="exec",
                                                         input="tools.exec_command({cmd:`cargo bench`})"))])
        tags = dict(CODEX_THREAD_ID="th1", CODEX_TOOL_CALL_ID="exec-1")
        self.proc.add(20, "codex", 2, ["codex", "app-server"])
        self.proc.add(21, "cargo", 20, ["cargo", "bench"], env=tags)
        [found] = self.scan([(21, 2 * TICKS_PER_SECOND)])
        self.assertEqual((found["harness"], found["session"], found["command"]), ("codex", "th1", "cargo bench"))
        self.assertEqual(found["why"], "Benchmark the change.")

    def test_other_harnesses_are_attributed_without_why(self):
        self.proc.add(30, "grok", 2, ["grok"], env=dict(T3CODE_THREAD_ID="thread-g"))
        self.proc.add(31, "bash", 30, ["bash", "-c", "…"])
        self.proc.add(32, "make", 31, ["make", "-j8"], rss=2 << 30)
        [found] = self.scan()
        self.assertEqual((found["harness"], found["thread"], found.get("why")), ("grok", "thread-g", None))

    def test_antigravity_cli_runs_as_agy(self):
        self.proc.add(40, "agy", 2, ["agy"], env=dict(T3CODE_THREAD_ID="thread-a"))
        self.proc.add(41, "bash", 40, ["bash", "-c", "…"], env=dict(ANTIGRAVITY_CONVERSATION_ID="conv-1"))
        self.proc.add(42, "cargo", 41, ["cargo", "build"], rss=2 << 30)
        [found] = self.scan()
        self.assertEqual((found["harness"], found["thread"], found["session"], found.get("why")),
                         ("antigravity", "thread-a", "conv-1", None))
        identity = bypass.agent_identity(self.proc.root, 42, dict(ANTIGRAVITY_CONVERSATION_ID="conv-1"))
        self.assertEqual((identity["harness"], identity["session"]), ("antigravity", "conv-1"))

    def test_queue_jobs_harness_internals_and_desktop_apps_are_ignored(self):
        self.proc.add(40, "claude", 2, ["claude"])
        self.proc.add(41, "zsh", 40, ["zsh"])
        self.proc.add(42, "python3", 41, ["python3", "/x/agent-run", "--cores", "4"])
        self.proc.add(43, "java", 42, ["java"])  # Inside the queue.
        self.proc.add(44, "node", 40, ["node", "mcp-server"])  # A harness child without a shell.
        self.proc.add(45, "firefox", 1, ["firefox"])  # Not agent work.
        busy = [(pid, 4 * TICKS_PER_SECOND) for pid in (40, 43, 44, 45)]
        self.assertEqual(self.scan(busy), [])

    def test_short_job_counts_its_children_once(self):
        self.proc.add(50, "claude", 2, ["claude"])
        self.proc.add(51, "bash", 50, ["bash"])
        worker = dict(age=.5, ticks=TICKS_PER_SECOND // 3)
        found = self.scan(born=[((52, "pytest", 51, ["pytest", "-n", "2"]), dict(age=.5)),
                                ((53, "python3", 52, ["python3"]), worker),
                                ((54, "python3", 52, ["python3"]), worker)])
        self.assertEqual([(row["pid"], row["command"]) for row in found], [(52, "pytest …")])
        bypass.append(self.state, found[0])
        self.assertEqual(self.scan(), [])  # Already logged.

    def test_log_is_owner_only_and_kept_in_compressed_segments(self):
        with patch("agent_run_bypass.SEGMENT_BYTES", 2000):
            for index in range(100):
                bypass.append(self.state, dict(time=index, command="mvn", why="x" * 50))
        path = self.state / bypass.LOG_NAME
        segments = sorted(self.state.glob("bypasses-*.jsonl.gz"))
        self.assertGreater(len(segments), 2)
        self.assertEqual(list(self.state.glob("bypasses-*.jsonl")), [])
        for file in (path, *segments):
            self.assertEqual(file.stat().st_mode & 0o777, 0o600)
        self.assertLess(path.stat().st_size, 2200)
        rows = list(bypass.records(self.state))
        self.assertEqual([row["time"] for row in rows], list(range(100)))

    def test_cli_shows_records(self):
        bypass.append(self.state, dict(started=time.time(), harness="codex", session="th1", command="cargo bench",
                                       cwd="/w", cores=2.0, rss=1 << 20, why="Benchmark", why_source="x"))
        env = dict(os.environ, XDG_STATE_HOME=str(self.root))
        shown = subprocess.run([sys.executable, str(ROOT / "agent-run"), "--bypasses"], env=env,
                               capture_output=True, text=True, timeout=10)
        self.assertEqual(shown.returncode, 0, shown.stderr)
        self.assertIn("codex  |  th1  |  cargo bench", shown.stdout)
        self.assertIn("why (x): Benchmark", shown.stdout)


if __name__ == "__main__":
    unittest.main()
