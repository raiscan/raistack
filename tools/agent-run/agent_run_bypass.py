"""Log heavy work that agents run outside the queue, from Linux process scans.

The scan works for any agent harness. A process counts when it uses at least
one core over a sample or holds at least 1 GiB, runs under a shell started by
an agent harness (Claude Code, Codex, Antigravity's agy, Grok, or the T3
Code server), and has no agent-run launcher among its ancestors. Each finding
is attributed through its ancestry: the harness, T3's thread id and title when
T3 started it, the harness's own session id where the process environment
carries one, and the working directory. Only those named environment variables
are read. "Why" is best effort from local transcripts: the Bash tool
description in Claude Code, or the assistant text before the matching call in
Codex. Records stay in an owner-only, size-bounded file in the state
directory and never leave the machine.
"""
from collections import deque
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time

import agent_run_logs as logs
from agent_run_usage import TICKS_PER_SECOND, process_rows

LOG_NAME = "bypasses.jsonl"
LOCK_NAME = "bypass-scan.lock"
SEGMENT_BYTES = 4 << 20  # Live log size that starts a new compressed segment.
WHY_CHARS = 160
IDENTITY_CHARS = 256  # T3 delegated-task thread ids run past 100 characters.
TAIL_BYTES = 256 << 10
HEAVY_CORES = .9  # A busy single-threaded job, allowing for tick rounding.
HEAVY_RSS = 1 << 30
# Process name -> harness. Antigravity's CLI runs as `agy`.
HARNESSES = {"claude": "claude", "codex": "codex", "antigravity": "antigravity", "agy": "antigravity",
             "grok": "grok", "t3code": "t3"}
SHELLS = {"bash", "zsh", "sh", "dash", "fish"}
TAGS = ("T3CODE_THREAD_ID", "CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID", "CODEX_TOOL_CALL_ID",
        "ANTIGRAVITY_CONVERSATION_ID")
SESSION_TAGS = {"claude": "CLAUDE_CODE_SESSION_ID", "codex": "CODEX_THREAD_ID",
                "antigravity": "ANTIGRAVITY_CONVERSATION_ID"}
T3_STATE = Path.home() / ".t3/userdata/statev2.sqlite"
CLAUDE_PROJECTS = Path.home() / ".claude/projects"
CODEX_SESSIONS = Path.home() / ".codex/sessions"


def argv(proc, pid):
    try:
        return (proc / str(pid) / "cmdline").read_bytes().decode(errors="replace").rstrip("\0").split("\0")
    except OSError:
        return []


def tags(proc, pid):
    """Read only the named attribution variables from a process environment."""
    try:
        items = (proc / str(pid) / "environ").read_bytes().split(b"\0")
    except OSError:
        return {}
    found = {}
    for item in items:
        name, _, value = item.partition(b"=")
        if name.decode(errors="replace") in TAGS:
            found[name.decode()] = value.decode(errors="replace")[:64]
    return found


def parent_and_name(proc, pid):
    try:
        data = (proc / str(pid) / "stat").read_bytes().decode(errors="replace")
    except OSError:
        return None, None
    head, _, rest = data.rpartition(")")
    fields = rest.split()
    return (int(fields[1]) if len(fields) > 1 and fields[1].isdigit() else None), head.partition("(")[2]


def agent_identity(proc=Path("/proc"), pid=None, environ=None):
    """Name the agent harness, T3 thread and harness session that launched this process.

    The harness is the nearest ancestor named like one, as in bypass scans.
    The ids come from the launcher's own environment, which agents inherit.
    """
    environ = os.environ if environ is None else environ
    pid, harness, seen = pid or os.getpid(), None, set()
    while pid and pid not in seen and len(seen) < 64:
        seen.add(pid)
        pid, name = parent_and_name(proc, pid)
        if name in HARNESSES:
            harness = HARNESSES[name]
            break
    session = environ.get(SESSION_TAGS.get(harness, ""))
    found = dict(harness=harness, thread=environ.get("T3CODE_THREAD_ID"), session=session)
    return {key: value[:IDENTITY_CHARS] for key, value in found.items() if value}


def excerpt(text):
    text = " ".join(str(text).split())
    return text if len(text) <= WHY_CHARS else text[:WHY_CHARS - 1] + "…"


def tail_lines(path):
    try:
        with open(path, "rb") as stream:
            stream.seek(max(0, os.fstat(stream.fileno()).st_size - TAIL_BYTES))
            return stream.read().splitlines()
    except OSError:
        return []


def claude_why(session, executable, started):
    """The description of the latest Bash call naming the executable before it started.

    Subagents share their parent's session id, so their transcripts count too.
    """
    best = (0, None)
    for path in CLAUDE_PROJECTS.glob(f"*/{session}.jsonl"):
        for transcript in (path, *path.with_suffix("").glob("subagents/*.jsonl")):
            for line in tail_lines(transcript):
                try:
                    item = json.loads(line)
                    message, stamp = item.get("message"), item.get("timestamp")
                    when = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
                except (ValueError, AttributeError, TypeError):
                    continue
                blocks = message.get("content") if isinstance(message, dict) else None
                for block in blocks if isinstance(blocks, list) else ():
                    arguments = block.get("input") if isinstance(block, dict) else None
                    if (isinstance(arguments, dict) and block.get("name") == "Bash"
                            and executable in str(arguments.get("command"))
                            and best[0] < when <= started + 5 and arguments.get("description")):
                        best = (when, arguments["description"])
    return best[1]


def codex_why(thread, executable, started):
    """The assistant text before the thread's latest tool call naming the executable.

    CODEX_TOOL_CALL_ID is an internal exec id, not the rollout's call id, so
    the call is matched by executable name and time within the thread's log.
    """
    why = None
    for path in CODEX_SESSIONS.glob(f"*/*/*/rollout-*{thread}.jsonl"):
        text = None
        for line in tail_lines(path):
            try:
                item = json.loads(line)
                payload = item.get("payload")
                when = datetime.fromisoformat(item["timestamp"].replace("Z", "+00:00")).timestamp()
            except (ValueError, AttributeError, KeyError, TypeError):
                continue
            if not isinstance(payload, dict) or when > started + 5:
                continue
            if payload.get("type") == "message" and payload.get("role") == "assistant":
                text = next((block.get("text") for block in payload.get("content") or ()
                             if isinstance(block, dict) and block.get("text")), text)
            elif (payload.get("type") in ("custom_tool_call", "function_call")
                  and executable in str(payload.get("input") or payload.get("arguments"))):
                why = text or why
    return why


def thread_title(thread):
    """Read a T3 thread title from T3's database, read-only."""
    if not T3_STATE.exists():
        return None
    try:
        db = sqlite3.connect(f"file:{T3_STATE}?mode=ro", uri=True, timeout=1)
        try:
            row = db.execute("select title from orchestration_v2_projection_threads where thread_id = ?",
                             (thread,)).fetchone()
        finally:
            db.close()
        return row[0] if row else None
    except sqlite3.Error:
        return None


class Scanner:
    def __init__(self, root, proc=Path("/proc")):
        self.root, self.proc = root, proc
        self.previous, self.sampled = process_rows(proc), time.monotonic()
        self.boot = time.time() - time.clock_gettime(time.CLOCK_BOOTTIME)
        self.seen = {(row.get("pid"), row.get("start")) for row in records(root, since=self.boot)}

    def step(self):
        rows, now = process_rows(self.proc), time.monotonic()
        interval, previous = max(now - self.sampled, 1e-3), self.previous
        self.previous, self.sampled = rows, now
        boot = time.clock_gettime(time.CLOCK_BOOTTIME)
        jobs = {}
        for pid, row in rows.items():
            old = previous.get(pid)
            if old and old.start == row.start:
                cpu = (row.ticks - old.ticks) / TICKS_PER_SECOND / interval
            else:  # Born since the last sample: average over its own lifetime.
                cpu = row.ticks / TICKS_PER_SECOND / max(boot - row.start / TICKS_PER_SECOND, .25)
            if cpu < .05 and row.rss < HEAVY_RSS:
                continue
            job = self.job(rows, pid)
            if job is not None:
                total = jobs.setdefault(job, [0, 0])
                total[0] += cpu
                total[1] += row.rss
        found = []
        for (pid, start), (cpu, rss) in jobs.items():
            if (cpu >= HEAVY_CORES or rss >= HEAVY_RSS) and (pid, start) not in self.seen:
                self.seen.add((pid, start))
                found.append(self.attribute(rows, pid, cpu, rss))
        return found

    def chain(self, rows, pid):
        chain, seen = [], set()
        while pid in rows and pid not in seen:
            seen.add(pid)
            chain.append(rows[pid])
            pid = rows[pid].parent
        harness = next((index for index, row in enumerate(chain) if row.name in HARNESSES), None)
        return chain, harness

    def job(self, rows, pid):
        """Key the job an agent's shell started, or None for other processes."""
        chain, harness = self.chain(rows, pid)
        # Agent commands run in a shell, or carry Codex's tool call id when
        # the shell has exec'd them. Other harness children (MCP servers,
        # language servers) and the harness itself do not count.
        if not harness or not (any(row.name in SHELLS for row in chain[1:harness])
                               or "CODEX_TOOL_CALL_ID" in tags(self.proc, chain[0].pid)):
            return None
        if any(Path(arg).name in ("agent-run", "agent_run.py")
               for row in chain[:harness] for arg in argv(self.proc, row.pid)[:2]):
            return None
        # The outermost process below the agent's shell stands for the job.
        job = next((row for row in reversed(chain[:harness]) if row.name not in SHELLS), None)
        return None if job is None else (job.pid, job.start)

    def attribute(self, rows, pid, cpu, rss):
        chain, harness = self.chain(rows, pid)
        job = chain[0]
        found = {}
        for row in chain[:harness + 1]:
            for name, value in tags(self.proc, row.pid).items():
                found.setdefault(name, value)
        try:
            cwd = os.readlink(self.proc / str(job.pid) / "cwd")
        except OSError:
            cwd = None
        from agent_run import display_command

        command = argv(self.proc, job.pid)
        started = self.boot + job.start / TICKS_PER_SECOND
        record = dict(time=round(time.time(), 1), pid=job.pid, start=job.start, started=round(started, 1),
                      harness=HARNESSES[chain[harness].name], thread=found.get("T3CODE_THREAD_ID"),
                      session=found.get(SESSION_TAGS.get(HARNESSES[chain[harness].name], "")),
                      cwd=cwd, command=display_command(command), cores=round(cpu, 1), rss=rss)
        if record["thread"]:
            record["title"] = thread_title(record["thread"])
        executable = Path(command[0]).name if command else ""
        why = source = None
        if executable and found.get("CLAUDE_CODE_SESSION_ID") and record["harness"] == "claude":
            why = claude_why(found["CLAUDE_CODE_SESSION_ID"], executable, started)
            source = "Bash description"
        elif executable and found.get("CODEX_THREAD_ID") and record["harness"] == "codex":
            why = codex_why(found["CODEX_THREAD_ID"], executable, started)
            source = "Codex assistant text"
        if why:
            record.update(why=excerpt(why), why_source=source)
        return record

    def record(self):
        for finding in self.step():
            append(self.root, finding)


def append(root, record):
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    while True:
        fd = os.open(root / LOG_NAME, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "r+b") as log:
            fcntl.flock(log, fcntl.LOCK_EX)
            try:
                current = os.stat(root / LOG_NAME).st_ino == os.fstat(log.fileno()).st_ino
            except FileNotFoundError:
                current = False
            if not current:
                continue  # Another writer rotated the log while this one waited.
            log.write((json.dumps(record, ensure_ascii=True) + "\n").encode("ascii"))
            rotated = logs.rotate(root, LOG_NAME, os.fstat(log.fileno()).st_size, SEGMENT_BYTES)
        break
    if rotated:
        try:
            logs.compress(root, LOG_NAME)
        except OSError:
            pass  # The segment stays readable uncompressed; the next rotation retries.


def records(root, since=None):
    yield from logs.records(root, LOG_NAME, since)


def watch(root, interval=1.0, stop=None):
    """Scan while holding the shared scan lock, so one process scans at a time."""
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    with open(root / LOCK_NAME, "a") as lock:
        while True:
            if stop is not None and stop.is_set():
                return
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                time.sleep(5)  # Another launcher or watcher is scanning.
        scanner = Scanner(root)
        while stop is None or not stop.is_set():
            time.sleep(interval)
            scanner.record()


def scan_in_background(root):
    """Let a launcher take a turn at scanning without delaying admission."""
    def run():
        try:
            watch(root)
        except Exception:
            pass  # Logging is advisory and must never affect the job.

    threading.Thread(target=run, daemon=True).start()


def show(root, limit=50, out=sys.stdout):
    rows = list(deque(records(root), maxlen=limit))
    if not rows:
        print("No heavy work outside agent-run has been logged.", file=out)
        return 0
    for row in rows:
        when = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(row.get("started") or row.get("time", 0)))
        agent = row.get("title") or row.get("thread") or row.get("session") or "unknown session"
        fields = [when, row.get("harness"), agent, row.get("command"), row.get("cwd"),
                  f"{row.get('cores')} cores, {(row.get('rss') or 0) >> 20} MiB"]
        print("  |  ".join(json.dumps(str(field), ensure_ascii=True)[1:-1] for field in fields), file=out)
        if row.get("why"):
            print(f"    why ({row.get('why_source')}): {json.dumps(row['why'], ensure_ascii=True)[1:-1]}",
                  file=out)
    return 0
