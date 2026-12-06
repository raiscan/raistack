"""Audit agent transcripts for heavy commands run with and without agent-run.

The bypass scanner only sees heavy work while a launcher or watcher is alive,
and only work that is heavy when sampled. Transcripts record every command an
agent ran, so they give the unbiased denominator: of the build, test and media
commands agents ran, how many went through the queue, and how many of those
gave explicit cores, memory and time. The scan is a batch job (transcripts run
to tens of GiB), writes one owner-only summary to the state directory, and
stores only sanitized command shapes, never full command lines.
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import re
import shlex
import sys
import time

from agent_run import display_command

AUDIT_NAME = "transcript-audit.json"
CLAUDE_PROJECTS = Path.home() / ".claude/projects"
CODEX_SESSIONS = Path.home() / ".codex/sessions"
TOP_SESSIONS = 40
# Short one-shot compiles, tool jars and media conversions may run directly.
# They count as exempt only when the transcript shows them finishing within
# SHORT_SECONDS; longer or backgrounded runs count as unqueued and overruns.
SHORT_SECONDS = 30
EXEMPTABLE = re.compile(r"(?:\S*/)?(?:javac|ffmpeg|java\s+(?:\S+\s+)*-jar)(?=$|[\s;&|)])")
BACKGROUND = re.compile(r"(?<![&>|])&(?![&>])|\b(?:nohup|setsid|disown)\b")
WALL_TIME = re.compile(rb"Wall time ([0-9.]+) seconds")
SESSION = re.compile(rb'session_id\\?"\s*:\s*(\d+)')  # In a still-running exec result.
POLL_LIMIT = 3600
POLL = re.compile(r"write_stdin\(\{\s*\"?session_id\"?\s*:\s*(\d+)")

# Commands that build, test or crunch media: the work the queue exists for.
HEAVY = re.compile(
    r"(?:\./|\S*/)?(?:mvnw?|gradlew?|make|ninja|ctest|pytest|tsc|javac|ffmpeg|whisper|torchrun|vitest|jest"
    r"|cargo\s+(?:build|test|bench|run|clippy|nextest)|go\s+(?:build|test)|cmake\s+--build"
    r"|python[0-9.]*\s+(?:-\S+\s+)*-m\s+pytest|(?:npm|pnpm|yarn|bun)\s+(?:test|build|run\s+(?:build|test)\S*)"
    r"|java\s+(?:\S+\s+)*-jar|dotnet\s+(?:build|test))(?=$|[\s;&|)])")
SEPARATORS = re.compile(r"&&|\|\||[;|\n]|\$\(|`")
PREFIX = re.compile(r"^(?:\(|\{|\s|[A-Za-z_][A-Za-z0-9_]*=\S*\s+|(?:exec|time|nice(?:\s+-n\s*-?\d+)?|env|"
                    r"timeout\s+(?:-\S+\s+)*\S+|stdbuf\s+\S+|nohup|command|setsid(?:\s+-\w+)*|xvfb-run(?:\s+-\S+)*)\s+)+")
WORKDIR = re.compile(r"""["']?workdir["']?\s*:\s*["`']([^"`']+)["`']""")
CODEX_TEMPLATE = re.compile(r"\bcmd\s*:\s*`((?:[^`\\]|\\.)*)`")
CODEX_COMMAND = re.compile(r'(?:\bcmd\s*:\s*|"cmd"\s*:\s*|"command"\s*:\s*)("(?:[^"\\]|\\.)*"|\[[^\]]*\])')


def commands_in_codex(text):
    """Shell commands inside a Codex exec or shell call, which wraps them in JS or JSON."""
    found = []
    for match in CODEX_COMMAND.finditer(text):
        try:
            value = json.loads(match.group(1))
        except ValueError:
            continue
        if isinstance(value, list):
            value = " ".join(str(part) for part in value)
            value = value.split(" -lc ", 1)[-1].split(" -c ", 1)[-1]
        found.append(str(value))
    # Codex's exec tool also takes JS template literals: cmd:`...`.
    for match in CODEX_TEMPLATE.finditer(text):
        found.append(re.sub(r"\\([`\\$])", r"\1", match.group(1)))
    return found


SCRIPT = re.compile(r"(?:^|\s)((?:\.{0,2}/|~/)?[\w./~-]+\.(?:py|sh)|\./[\w.-]+)(?=\s|$)")
WRAPPER_BYTES = 1 << 20
INFO_FLAGS = re.compile(r"\s--(?:help|stats|status|dashboard|version)\b")
wrappers = {}
known_wrappers = set()  # Relative paths seen self-queuing, for worktrees deleted since.


def self_queuing(script, cwd):
    """Whether a script hands itself to agent-run, like a repository's test wrapper."""
    script = os.path.expanduser(script)
    relative = os.path.normpath(script).lstrip("./") if not os.path.isabs(script) else None
    # A removed worktree's scripts usually still exist in the checkout above it.
    bases = [cwd] + [str(parent) for parent in Path(cwd).parents] if cwd and relative else [cwd or "/"]
    for base in bases if cwd or os.path.isabs(script) else ():
        path = os.path.join(base, script)
        if path not in wrappers:
            try:
                with open(path, "rb") as stream:
                    wrappers[path] = b"agent-run" in stream.read(WRAPPER_BYTES)
            except OSError:
                wrappers[path] = None
        if wrappers[path] is not None:
            if wrappers[path] and relative:
                known_wrappers.add(relative)
            return wrappers[path]
    return relative in known_wrappers


def classify(command, cwd=None):
    """Return (heavy, queued, explicit, shape, exemptable) for one tool call, or None if nothing is heavy.

    A script whose source calls agent-run counts as queued work with explicit
    flags, since it sets its own reservation.
    """
    exemptable = None
    for segment in SEPARATORS.split(command):
        segment = PREFIX.sub("", segment.strip())
        if segment.startswith("cd ") and cwd:
            target = os.path.expanduser(segment[3:].strip().strip("'\""))
            cwd = os.path.normpath(os.path.join(cwd, target))
            continue
        script = SCRIPT.search(segment[:200])
        if (script and segment.split(" ", 1)[0] not in ("cat", "rg", "grep", "sed", "less", "head", "tail", "git", "vim", "wc")
                and not INFO_FLAGS.search(segment) and self_queuing(script.group(1), cwd)):
            return True, True, True, shape(segment), False
        if re.match(r"(?:\S*/)?agent-run(?:\s|$)", segment):
            flags, _, rest = segment.partition(" -- ")
            if rest and HEAVY.search(rest):
                explicit = all(flag in flags for flag in ("--cores", "--mem", "--est"))
                return True, True, explicit, shape(PREFIX.sub("", rest.strip())), False
            continue
        if HEAVY.match(segment):
            if not EXEMPTABLE.match(segment):
                return True, False, False, shape(segment), False
            exemptable = exemptable or (True, False, False, shape(segment), True)
    return exemptable  # Only exempt when no other heavy step shares the call.


def shape(segment):
    try:
        argv = shlex.split(segment, posix=True)
    except ValueError:
        argv = segment.split()
    return display_command(argv) or "?"


def stamp(text):
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except (AttributeError, ValueError):
        return None


def claude_calls(path):
    """(time, cwd, command, seconds) for each Bash call in a Claude Code transcript.

    Seconds run from the call to its result, or None when the call ran in the
    background or has no result.
    """
    pending = {}
    with open(path, "rb") as stream:
        for line in stream:
            if b'"Bash"' not in line and b'"tool_result"' not in line:
                continue
            try:
                item = json.loads(line)
            except ValueError:
                continue
            message = item.get("message")
            blocks = message.get("content") if isinstance(message, dict) else None
            when = stamp(item.get("timestamp"))
            for block in blocks if isinstance(blocks, list) else ():
                if not isinstance(block, dict):
                    continue
                if block.get("type") == "tool_use" and block.get("name") == "Bash":
                    arguments = block.get("input") or {}
                    command = arguments.get("command")
                    if isinstance(command, str):
                        background = arguments.get("run_in_background") is True or bool(BACKGROUND.search(command))
                        pending[block.get("id")] = (when, item.get("cwd"), command, background)
                elif block.get("type") == "tool_result" and block.get("tool_use_id") in pending:
                    started, cwd, command, background = pending.pop(block["tool_use_id"])
                    seconds = when - started if when is not None and started is not None and not background else None
                    yield started, cwd, command, seconds
    for started, cwd, command, _ in pending.values():
        yield started, cwd, command, None


def codex_calls(path):
    """(time, cwd, command, seconds) for each shell command in a Codex rollout.

    One exec call can run several commands; each gets the call's wall time.
    A command still running when its call yields finishes in a later
    write_stdin poll of its session; it then gets the time to that poll's
    result, an upper bound. Commands never seen finishing get None.
    """
    cwd, pending, polls, running = None, {}, {}, {}
    with open(path, "rb") as stream:
        for line in stream:
            if b'"session_meta"' in line[:200] or b'"turn_context"' in line[:200]:
                try:
                    payload = json.loads(line).get("payload") or {}
                    cwd = payload.get("cwd") or cwd
                except (ValueError, AttributeError):
                    pass
                continue
            if b'_call' not in line:
                continue
            try:
                item = json.loads(line)
            except ValueError:
                continue
            payload = item.get("payload")
            if not isinstance(payload, dict):
                continue
            kind, when = payload.get("type"), stamp(item.get("timestamp"))
            if kind in ("custom_tool_call", "function_call"):
                text = payload.get("input") or payload.get("arguments")
                if isinstance(text, str):
                    workdir = WORKDIR.search(text)
                    calls = [(when, workdir.group(1) if workdir else cwd, command) for command in commands_in_codex(text)]
                    if calls:
                        pending[payload.get("call_id")] = calls
                    polled = [int(n) for n in POLL.findall(text) if int(n) in running]
                    if polled:
                        polls[payload.get("call_id")] = polled
            elif kind in ("custom_tool_call_output", "function_call_output"):
                call = payload.get("call_id")
                still = SESSION.search(line)
                if call in polls:
                    for session in polls.pop(call):
                        if not still or int(still.group(1)) != session:
                            for started, workdir, command in running.pop(session, ()):
                                gap = when - started if when and started else None
                                # A poll long after the yield (a resumed session) times nothing useful.
                                yield started, workdir, command, gap if gap is not None and gap <= POLL_LIMIT else None
                if call not in pending:
                    continue
                wall = WALL_TIME.search(line)
                for started, workdir, command in pending.pop(call):
                    if BACKGROUND.search(command):
                        yield started, workdir, command, None
                    elif still:
                        running.setdefault(int(still.group(1)), []).append((started, workdir, command))
                    elif b'exit_code' in line:
                        yield started, workdir, command, float(wall.group(1)) if wall else (
                            when - started if when and started else None)
                    else:
                        yield started, workdir, command, None
    for calls in (*pending.values(), *running.values()):
        for started, workdir, command in calls:
            yield started, workdir, command, None


def transcripts(since):
    for path in CLAUDE_PROJECTS.glob("*/*.jsonl"):
        yield "claude", path.stem, path, since
        for sub in path.with_suffix("").glob("subagents/*.jsonl"):
            yield "claude", path.stem, sub, since
    for path in CODEX_SESSIONS.glob("*/*/*/rollout-*.jsonl"):
        yield "codex", path.stem[-36:], path, since


def week(when):
    day = datetime.fromtimestamp(when).date()
    return (day - timedelta(days=day.weekday())).isoformat()


def audit(days=30, now=None, sources=None, threads=None):
    now = now or time.time()
    since = now - days * 86400
    sessions = defaultdict(lambda: dict(heavy=0, queued=0, explicit=0, exempt=0, shapes=Counter(), cwd=None, last=0))
    overruns = defaultdict(lambda: dict(count=0, seconds=0., longest=0., unknown=0))
    weeks = defaultdict(lambda: dict(exempt=0, exempt_seconds=0., overruns=0))
    scanned = 0
    for harness, session, path, _ in sources if sources is not None else transcripts(since):
        try:
            if path.stat().st_mtime < since:
                continue
        except OSError:
            continue
        scanned += 1
        calls = claude_calls(path) if harness == "claude" else codex_calls(path)
        try:
            for when, cwd, command, seconds in calls:
                if when is not None and when < since:
                    continue
                result = classify(command, cwd)
                if not result:
                    continue
                _, queued, explicit, name, exemptable = result
                row = sessions[(harness, session)]
                row["heavy"] += 1
                row["cwd"] = row["cwd"] or cwd
                row["last"] = max(row["last"], when or 0)
                bucket = weeks[week(when or now)]
                if exemptable and seconds is not None and seconds <= SHORT_SECONDS:
                    row["exempt"] += 1
                    bucket["exempt"] += 1
                    bucket["exempt_seconds"] += seconds
                    continue
                row["queued"] += queued
                row["explicit"] += explicit
                if not queued:
                    row["shapes"][name] += 1
                if exemptable:
                    over = overruns[name]
                    over["count"] += 1
                    bucket["overruns"] += 1
                    if seconds is None:
                        over["unknown"] += 1
                    else:
                        over["seconds"] += seconds
                        over["longest"] = max(over["longest"], seconds)
        except OSError:
            continue
    totals, by_harness, rows = Counter(), defaultdict(Counter), []
    for (harness, session), row in sessions.items():
        for key in ("heavy", "queued", "explicit", "exempt"):
            totals[key] += row[key]
            by_harness[harness][key] += row[key]
        thread = threads.by_worktree(row["cwd"], row["last"]) if threads and row["cwd"] else None
        rows.append(dict(harness=harness, session=session, thread=thread,
                         title=threads.titles.get(thread) if thread else None,
                         heavy=row["heavy"], queued=row["queued"], explicit=row["explicit"], exempt=row["exempt"],
                         unqueued=dict(row["shapes"].most_common(5))))
    rows.sort(key=lambda row: -(row["heavy"] - row["exempt"] - row["queued"]))
    unqueued = Counter()
    for row in rows:
        unqueued.update(row["unqueued"])
    over_rows = sorted(({"shape": shape, **{k: round(v, 1) if isinstance(v, float) else v for k, v in over.items()}}
                        for shape, over in overruns.items()), key=lambda row: -row["count"])
    result = dict(
        generated=now, days=days, files=scanned, sessions=len(rows), totals=dict(totals),
        short_seconds=SHORT_SECONDS,
        by_harness=[dict(harness=h, **c) for h, c in sorted(by_harness.items())],
        top_unqueued=dict(unqueued.most_common(10)), worst_sessions=rows[:TOP_SESSIONS],
        exempt_overruns=over_rows[:TOP_SESSIONS],
        weeks=[dict(week=key, **{k: round(v, 1) if isinstance(v, float) else v for k, v in value.items()})
               for key, value in sorted(weeks.items())],
    )
    heavy, queued, exempt = totals["heavy"], totals["queued"], totals["exempt"]
    due = heavy - exempt
    if heavy:
        worst = next((r for r in rows if r["heavy"] - r["exempt"] > r["queued"]), None)
        top = next(iter(result["top_unqueued"]), None)
        result["finding"] = dict(
            text=f"Agents ran {heavy} heavy commands in {days} days; {exempt} were short exempt runs "
                 f"(javac, java -jar or ffmpeg done within {SHORT_SECONDS}s). Of the other {due}, "
                 f"{queued / max(due, 1):.0%} went through agent-run and {totals['explicit'] / max(due, 1):.0%} "
                 f"gave explicit cores, memory and time." + (f" The most common unqueued command is {top}." if top else ""),
            action=(f"Start with {worst['title'] or worst['harness'] + ' session ' + worst['session'][:8]}, "
                    f"which ran {worst['heavy'] - worst['exempt'] - worst['queued']} unqueued." if worst else None))
        overrun_count = sum(row["count"] for row in over_rows)
        if exempt or overrun_count:
            lead = over_rows[0] if over_rows else None
            result["exempt_finding"] = dict(
                text=f"{exempt} exemptable runs finished within {SHORT_SECONDS}s; {overrun_count} ran unqueued "
                     f"for longer or in the background ({overrun_count / max(exempt + overrun_count, 1):.0%})."
                     + (f" Most overruns: {lead['shape']} ({lead['count']}, longest {lead['longest']:.0f}s)." if lead else ""),
                action=("Overruns are unqueued heavy work. If their share rises week on week, narrow the exemption "
                        "or tell agents to queue those commands." if overrun_count else None))
    return result


def write(state, result):
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = state / (AUDIT_NAME + ".tmp")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(result, stream)
    temporary.replace(state / AUDIT_NAME)


def main(state, days=30, out=sys.stdout):
    from agent_run_analytics import Threads

    started = time.time()
    result = audit(days, threads=Threads().refresh())
    write(state, result)
    totals = result["totals"]
    print(f"Scanned {result['files']} transcripts from the last {days} days in {time.time() - started:.0f}s: "
          f"{totals.get('heavy', 0)} heavy commands, {totals.get('exempt', 0)} short exempt runs, "
          f"{totals.get('queued', 0)} through agent-run, "
          f"{totals.get('explicit', 0)} with explicit cores, memory and time.", file=out)
    for key in ("finding", "exempt_finding"):
        if result.get(key):
            print(result[key]["text"], file=out)
    return 0
