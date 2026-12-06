import json
import os
from pathlib import Path
import statistics
import tempfile
import unittest

from agent_run import GIB
import agent_run_analytics as analytics
import agent_run_audit as audit_module
from agent_run_audit import classify, commands_in_codex
import agent_run_logs as logs

NOW = 1_800_000_000.0


def event(label, *, wait=0., hold=60., cores=1, mem=GIB, code=0, ago=3600, usage=None, reasons=None,
          cwd="/work/shared", agent=None, command=None, exclusive=False, estimate=600):
    row = dict(label=label, command=command or label, cwd=cwd, cores=cores, mem=mem, estimate=estimate,
               exit_code=code, wait_seconds=wait, hold_seconds=hold, time=NOW - ago, exclusive=exclusive)
    if usage:
        row["usage"] = dict(dict(wall_seconds=hold, avg_cores=1, peak_cores=1, peak_rss=GIB // 2, peak_vram=None), **usage)
    if reasons is not None:
        row["wait_reasons"] = reasons
    if agent:
        row["agent"] = agent
    return row


class FakeThreads(analytics.Threads):
    def __init__(self):
        super().__init__(Path("/nonexistent"))
        self.titles = {"t-wt": "Worktree thread", "t-bypass": "Bypassing thread"}
        self.providers = {"t-wt": "codex"}
        self.worktrees = {"/work/trees/a": [(NOW - 86400, "t-wt")], "/work/shared": [(0, "x"), (1, "y")]}
        self.roots = {"/work/project"}


class PlantedBottlenecks(unittest.TestCase):
    """A fixture with known problems that the analytics must surface."""

    def setUp(self):
        raw = []
        # A memory-bound period: ten jobs blocked on reserved memory.
        raw += [event("mem-heavy", wait=100, reasons={"Reserved memory capacity": 100}, ago=7200 + i)
                for i in range(10)]
        # One combined reason, split equally.
        raw.append(event("combo", wait=20, reasons={"Live CPU usage · Reserved memory capacity": 20}))
        # A launcher without wait-reason logging.
        raw.append(event("legacy", wait=50))
        # An over-asking label: reserves 8 cores, peaks at 1.
        raw += [event("fat", cores=8, hold=3600, usage=dict(avg_cores=.5, peak_cores=1), ago=100 + i)
                for i in range(3)]
        # Four consecutive failures of the same job in one directory.
        raw += [event("flaky", code=1, cwd="/work/flaky", ago=50 - i) for i in range(4)]
        # Attribution: stamped, inferred from a worktree, and a project root that must not be inferred.
        raw.append(event("stamped", agent=dict(harness="claude", thread="t-bypass", session="s1")))
        raw.append(event("inferred", cwd="/work/trees/a/sub"))
        raw.append(event("root", cwd="/work/project/sub"))
        # Out of range.
        raw.append(event("ancient", wait=99999, ago=30 * 86400))
        self.events = [row for row in map(analytics.clean, raw) if row]
        self.bypasses = [dict(time=NOW - 60, harness="claude", thread="t-bypass", command="mvn …") for _ in range(5)]
        self.result = analytics.analyze(self.events, self.bypasses, NOW, hours_back=168, threads=FakeThreads(),
                                        total_cores=16)

    def test_wait_reasons_rank_memory_and_split_combined_reasons(self):
        reasons = {row["category"]: row["seconds"] for row in self.result["reasons"]}
        self.assertEqual(reasons["Memory reservations"], 1000 + 10)
        self.assertEqual(reasons["CPU live load"], 10)
        self.assertEqual(reasons["Unrecorded"], 50)
        self.assertTrue(self.result["reasons_finding"]["text"].startswith("Memory reservations"))

    def test_over_asking_label_leads_reserved_above_peak(self):
        top = self.result["idle_groups"][0]
        self.assertEqual(top["name"], "fat")
        self.assertAlmostEqual(top["trimmable_core_hours"], 3 * 7)
        self.assertIn("--cores 1", top["suggested_flags"])
        self.assertIn("fat", self.result["idle_finding"]["text"])

    def test_bypassing_agent_is_named(self):
        agent = next(a for a in self.result["agents"] if a["thread"] == "t-bypass")
        self.assertEqual((agent["runs"], agent["bypasses"]), (1, 5))
        self.assertAlmostEqual(agent["bypass_rate"], 5 / 6)
        self.assertIn("Bypassing thread", self.result["agents_finding"]["text"])

    def test_repeat_failures_count_third_and_later(self):
        self.assertEqual(self.result["summary"]["repeat_failures"], 2)
        self.assertIn("2 runs", self.result["repeat_finding"]["text"])

    def test_attribution_sources_and_shared_paths(self):
        coverage = self.result["coverage"]
        self.assertEqual(coverage["stamped"], 1)
        self.assertEqual(coverage["inferred"], 1)  # The project root and the shared path stay unattributed.
        inferred = next(a for a in self.result["agents"] if a["thread"] == "t-wt")
        self.assertEqual((inferred["harness"], inferred["source"], inferred["title"]), ("codex", "worktree", "Worktree thread"))

    def test_totals_reconcile_with_an_independent_computation(self):
        scope = [r for r in self.events if r["time"] >= NOW - 168 * 3600]
        waits = sorted(r["wait"] for r in scope)
        summary = self.result["summary"]
        self.assertEqual(summary["runs"], len(scope))
        self.assertEqual(summary["failed"], 4)
        self.assertAlmostEqual(summary["wait_hours"], sum(waits) / 3600)
        self.assertAlmostEqual(summary["reserved_core_hours"], sum(r["cores"] * r["hold"] for r in scope) / 3600)
        self.assertEqual(summary["wait_p50"], waits[len(waits) // 2 - (len(waits) % 2 == 0)])
        self.assertEqual(summary["wait_max"], max(waits))
        self.assertNotIn("ancient", self.result["labels"])
        # Recorded and unrecorded reason time adds back up to the total wait.
        self.assertAlmostEqual(sum(r["seconds"] for r in self.result["reasons"]), sum(waits))

    def test_timeline_conserves_reserved_core_seconds(self):
        timeline = self.result["timeline"]
        reserved = sum(b["reserved"] for b in timeline["bins"]) * timeline["width"]
        expected = sum(r["cores"] * r["hold"] for r in self.events if r["time"] >= NOW - 168 * 3600)
        self.assertAlmostEqual(reserved, expected, delta=expected * 1e-3)
        self.assertEqual(timeline["total_cores"], 16)

    def test_label_filter_and_command_grouping(self):
        only = analytics.analyze(self.events, [], NOW, label="fat")
        self.assertEqual(only["summary"]["runs"], 3)
        grouped = analytics.analyze(self.events, [], NOW, group="command")
        self.assertIn("fat", {row["name"] for row in grouped["groups"]})

    def test_thread_ids_cut_at_96_characters_still_find_their_title(self):
        threads = FakeThreads()
        full = "thread:delegated-task:" + "x" * 120
        threads.titles[full] = "Delegated child"
        cut = analytics.clean(event("child", agent=dict(harness="claude", thread=full[:96])))
        result = analytics.analyze([cut], [], NOW, threads=threads)
        self.assertEqual(result["agents"][0]["title"], "Delegated child")

    def test_output_is_strict_json(self):
        json.dumps(self.result, allow_nan=False)


class LoadingTests(unittest.TestCase):
    def test_partial_and_malformed_records_are_skipped_and_cache_follows_file_changes(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        state = Path(directory.name)
        log = state / "telemetry.jsonl"
        log.write_text(json.dumps(event("a", ago=10)) + "\n{\"broken\n[1]\n"
                       + json.dumps(dict(event("b", ago=10), wait_seconds=float("inf"))) + "\n")
        source = analytics.Analytics(state, threads=FakeThreads())
        self.assertEqual(source(hours_back=0)["summary"]["runs"], 1)
        with log.open("a") as stream:
            stream.write(json.dumps(event("c", ago=10)) + "\n")
        self.assertEqual(source(hours_back=0)["summary"]["runs"], 2)

    def test_archived_segments_are_read_and_old_ones_skipped_by_window(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        state = Path(directory.name)
        for name, ago in (("old", 40 * 86400), ("recent", 3600)):
            (state / "telemetry.jsonl").write_text(json.dumps(event(name, ago=ago)) + "\n")
            self.assertTrue(logs.rotate(state, "telemetry.jsonl", 1, 1))
        logs.compress(state, "telemetry.jsonl")
        old, recent = logs.segments(state, "telemetry.jsonl")  # A segment's mtime follows its newest record.
        os.utime(old, (NOW - 40 * 86400,) * 2)
        os.utime(recent, (NOW,) * 2)
        (state / "telemetry.jsonl").write_text(json.dumps(event("live", ago=10)) + "\n")
        self.assertEqual(len(list(state.glob("telemetry-*.jsonl.gz"))), 2)
        everything, _, _ = analytics.load(state)
        self.assertEqual([e["label"] for e in everything], ["old", "recent", "live"])
        week, _, _ = analytics.load(state, NOW - 7 * 86400)
        self.assertEqual([e["label"] for e in week], ["recent", "live"])


class AuditClassifierTests(unittest.TestCase):
    def test_heavy_commands_and_queue_use(self):
        self.assertEqual(classify("cd repo && mvn -q test")[:3], (True, False, False))
        self.assertEqual(classify("agent-run --cores 4 --mem 4G --est 10m --label B -- mvn test")[:3], (True, True, True))
        self.assertEqual(classify("agent-run --label B -- ./gradlew build")[:3], (True, True, False))
        self.assertEqual(classify("FOO=1 timeout 60 make -j8")[3], "make …")
        for light in ('rg -n "mvn" src', "echo make me", "agent-run --status", "python3 tool.py", "git log | head"):
            self.assertIsNone(classify(light), light)

    def test_scripts_that_queue_themselves_count_as_queued(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        repo = Path(directory.name)
        (repo / "tools").mkdir()
        (repo / "tools/queue.py").write_text("os.execv(shutil.which('agent-run'), ...)")
        (repo / "tools/plain.py").write_text("print('hi')")
        self.assertEqual(classify("python3 tools/queue.py test", str(repo))[:3], (True, True, True))
        self.assertIsNone(classify("python3 tools/plain.py", str(repo)))
        self.assertIsNone(classify("python3 tools/queue.py --help", str(repo)))
        # A worktree removed since still resolves through the checkout above it.
        gone = repo / ".worktrees/removed"
        self.assertEqual(classify(f"cd {gone} && setsid -f sh -c 'python3 tools/queue.py test'", "/")[:2], (True, True))

    def test_short_tool_runs_are_exemptable_unless_another_heavy_step_shares_the_call(self):
        self.assertTrue(classify("ffmpeg -i a.mp4 b.gif")[4])
        self.assertTrue(classify("cd x && javac A.java && java -cp . A")[4])
        self.assertTrue(classify("java -jar tool.jar --x")[4])
        self.assertFalse(classify("javac A.java && mvn test")[4])
        self.assertFalse(classify("mvn -q test")[4])

    def test_audit_exempts_short_runs_and_counts_overruns(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "s.jsonl"

        def call(i, command, at, done, background=False):
            use = dict(timestamp=at, cwd="/", message=dict(content=[dict(
                type="tool_use", id=f"u{i}", name="Bash", input=dict(command=command, run_in_background=background))]))
            result = dict(timestamp=done, message=dict(content=[dict(type="tool_result", tool_use_id=f"u{i}")]))
            return json.dumps(use) + "\n" + json.dumps(result) + "\n"

        path.write_text(call(1, "ffmpeg -i a b", "2027-01-15T10:00:00Z", "2027-01-15T10:00:05Z")
                        + call(2, "ffmpeg -i big out", "2027-01-15T10:01:00Z", "2027-01-15T10:03:00Z")
                        + call(3, "javac A.java", "2027-01-15T10:04:00Z", "2027-01-15T10:04:01Z", background=True)
                        + call(4, "mvn test", "2027-01-15T10:05:00Z", "2027-01-15T10:05:02Z"))
        os.utime(path, (1_800_010_000,) * 2)
        result = audit_module.audit(days=30, now=1_800_100_000, sources=[("claude", "s", path, 0)])
        self.assertEqual(result["totals"], dict(heavy=4, queued=0, explicit=0, exempt=1))
        overruns = {row["shape"]: row for row in result["exempt_overruns"]}
        self.assertEqual((overruns["ffmpeg …"]["count"], overruns["ffmpeg …"]["longest"]), (1, 120))
        self.assertEqual(overruns["javac …"]["unknown"], 1)  # Backgrounded: duration unknown.
        self.assertEqual(sum(w["exempt"] for w in result["weeks"]), 1)
        self.assertEqual(sum(w["overruns"] for w in result["weeks"]), 2)
        self.assertIn("1 exemptable runs", result["exempt_finding"]["text"])

    def test_codex_commands_still_running_finish_at_their_poll(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "rollout.jsonl"

        def line(at, kind, call, **fields):
            return json.dumps(dict(timestamp=at, type="response_item", payload=dict(type=kind, call_id=call, **fields))) + "\n"

        running = json.dumps(dict(session_id=7, output="..."))
        done = json.dumps(dict(exit_code=0, output="ok"))
        path.write_text(
            line("2027-01-15T10:00:00Z", "custom_tool_call", "a", input="exec_command({cmd:`ffmpeg -i a b`})")
            + line("2027-01-15T10:00:10Z", "custom_tool_call_output", "a",
                   output=[dict(type="input_text", text="Wall time 10 seconds"), dict(type="input_text", text=running)])
            + line("2027-01-15T10:00:40Z", "custom_tool_call", "b", input="write_stdin({session_id:7,chars:\"\"})")
            + line("2027-01-15T10:00:45Z", "custom_tool_call_output", "b", output=[dict(type="input_text", text=done)])
            + line("2027-01-15T10:01:00Z", "custom_tool_call", "c", input="exec_command({cmd:`javac A.java`})")
            + line("2027-01-15T10:01:02Z", "custom_tool_call_output", "c",
                   output=[dict(type="input_text", text="Wall time 1.5 seconds"), dict(type="input_text", text=done)]))
        self.assertEqual([(cmd, seconds) for _, _, cmd, seconds in audit_module.codex_calls(path)],
                         [("ffmpeg -i a b", 45.0), ("javac A.java", 1.5)])

    def test_codex_wrappers(self):
        self.assertEqual(commands_in_codex('text(await tools.exec_command({cmd:"cd /x && mvn test"}))'),
                         ["cd /x && mvn test"])
        self.assertEqual(commands_in_codex('{"command":["bash","-lc","agent-run -- make"]}'), ["agent-run -- make"])
        self.assertEqual(commands_in_codex('text(await tools.exec_command({cmd:`mvn test\necho \\`x\\``,max_output_tokens:3}))'),
                         ["mvn test\necho `x`"])


if __name__ == "__main__":
    unittest.main()
