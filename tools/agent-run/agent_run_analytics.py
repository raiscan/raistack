"""Aggregate completed-job telemetry into bottleneck and agent-behaviour views.

Everything here is read-only and computed from the raw records on demand:
telemetry.jsonl (one event per completed job), bypasses.jsonl (heavy work
seen outside the queue), T3's thread table for titles and worktree paths, and
the optional transcript audit cache. Each view carries a one-line finding
that names the action its numbers point to.
"""
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import sqlite3
import threading
import time

from agent_run import TELEMETRY, request_flags
from agent_run_bypass import LOG_NAME as BYPASSES
import agent_run_logs as logs
from agent_run_usage import recommend

AUDIT_NAME = "transcript-audit.json"
T3_STATE = Path.home() / ".t3/userdata/statev2.sqlite"
TOP_ROWS = 40
PROVIDERS = {"claudeAgent": "claude", "codex": "codex"}
STREAK = 3  # The third consecutive failure of the same job counts as a repeat.

# Admission reasons, as written by launchers and the dashboard, grouped by the
# lever an operator can pull. Order is display order.
CATEGORIES = (
    ("CPU reservations", "reserved capacity is held by running jobs; trim --cores on over-asking labels"),
    ("CPU live load", "real CPU load (including work outside the queue) left no headroom"),
    ("Memory reservations", "reserved memory is held by running jobs; trim --mem on over-asking labels"),
    ("Memory live", "real memory use left no headroom"),
    ("GPU", "VRAM or exclusive GPU use"),
    ("Exclusive jobs", "a machine-exclusive job ran or was draining the machine"),
    ("Queue order", "an earlier or aged waiter went first"),
    ("Background policy", "background limits, protected turns or room kept for normal jobs"),
    ("Slots", "all lease slots were occupied"),
    ("Admission lag", "ready but not yet admitted between polls"),
    ("Other", "a reason this version does not recognise"),
    ("Unrecorded", "wait from launchers that predate wait-reason logging, or before a ticket re-attached"),
)

ACTIONS = {
    "CPU reservations": "Trim --cores on the groups under Reserved above peak; if that total is small, "
                        "demand exceeds the core budget.",
    "CPU live load": "Look for CPU use outside the queue: bypasses below and Outside agent-run on the Queue tab.",
    "Memory reservations": "Trim --mem using the suggested flags in Where the wait went.",
    "Memory live": "Look for resident memory outside the queue on the Queue tab.",
    "GPU": "Check which agents use --gpu-exclusive or large --vram requests.",
    "Exclusive jobs": "Keep --exclusive for timing work; check exclusive runs per agent below.",
    "Queue order": "Jobs waited behind other admitted work, so demand exceeds capacity: cut repeat failures "
                   "and unqueued work, or run fewer agents at once.",
    "Slots": "All 64 lease slots were busy; many tiny jobs may be better batched.",
}


def category(reason):
    text = reason.lower()
    if text.startswith(("background ", "keeping ", "protecting ", "reserving a background", "waiting for legacy")):
        return "Background policy"
    if "exclusive gpu" in text or "gpu in use" in text or "vram" in text:
        return "GPU"
    if "exclusive" in text or "running jobs to finish" in text:
        return "Exclusive jobs"
    if "reserved cpu" in text:
        return "CPU reservations"
    if "cpu" in text:
        return "CPU live load"
    if "reserved memory" in text:
        return "Memory reservations"
    if "memory" in text:
        return "Memory live"
    if "slot" in text:
        return "Slots"
    if "earlier waiter" in text or "draining" in text:
        return "Queue order"
    if "ready" in text:
        return "Admission lag"
    return "Other"


def finite(value, minimum=0):
    return value if type(value) in (int, float) and math.isfinite(value) and value >= minimum else None


def clean(event):
    """Keep events whose timing fields are usable, with derived wall-clock bounds."""
    wait, hold, when = (finite(event.get(key)) for key in ("wait_seconds", "hold_seconds", "time"))
    cores, mem = finite(event.get("cores"), 1e-9), finite(event.get("mem"), 1)
    if None in (wait, hold, when, cores, mem) or type(event.get("exit_code")) is not int or when > 8.64e12:
        return None
    usage = event.get("usage") if isinstance(event.get("usage"), dict) else None
    if usage and None in (finite(usage.get(key)) for key in ("wall_seconds", "avg_cores", "peak_cores", "peak_rss")):
        usage = None
    reasons = event.get("wait_reasons") if isinstance(event.get("wait_reasons"), dict) else None
    agent = event.get("agent") if isinstance(event.get("agent"), dict) else {}
    return dict(
        time=when, start=when - hold, queued=when - hold - wait, wait=wait, hold=hold,
        label=str(event.get("label") or "?"), command=str(event.get("command") or ""),
        cwd=str(event.get("cwd") or ""), cores=cores, mem=mem, vram=finite(event.get("vram")) or 0,
        estimate=finite(event.get("estimate"), 1) or 600, code=event["exit_code"],
        exclusive=event.get("exclusive") is True,
        gpu_exclusive=event.get("gpu_exclusive") is True and event.get("exclusive") is not True,
        usage=usage, reasons={str(k): v for k, v in (reasons or {}).items() if finite(v) is not None} if reasons else None,
        agent={key: str(agent[key]) for key in ("harness", "thread", "session") if agent.get(key)},
    )


def load(state, since=None):
    """Telemetry and bypass records from every segment that can hold records after ``since``."""
    events = [row for row in map(clean, logs.records(state, TELEMETRY, since)) if row]
    bypasses = list(logs.records(state, BYPASSES, since))
    try:
        audit = json.loads((state / AUDIT_NAME).read_text())
        audit = audit if isinstance(audit, dict) else None
    except (OSError, ValueError):
        audit = None
    return events, bypasses, audit


class Threads:
    """T3 thread titles and worktree paths, read-only and cached by database mtime."""

    def __init__(self, path=T3_STATE):
        self.path, self.mtime, self.titles, self.worktrees, self.providers = path, None, {}, {}, {}
        self.roots = set()

    def full_id(self, prefix):
        """The one known thread id starting with a truncated id, else the id as given."""
        matches = [thread for thread in self.titles if thread.startswith(prefix)]
        return matches[0] if len(matches) == 1 else prefix

    def refresh(self):
        try:
            mtime = self.path.stat().st_mtime
        except OSError:
            return self
        if mtime == self.mtime:
            return self
        titles, worktrees, providers = {}, defaultdict(list), {}
        try:
            db = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=1)
            try:
                for thread, title, provider, payload in db.execute(
                        "select thread_id, title, default_provider, payload_json from orchestration_v2_projection_threads"):
                    titles[thread] = title
                    providers[thread] = PROVIDERS.get(provider, provider)
                    try:
                        data = json.loads(payload)
                        path, created = data.get("worktreePath"), data.get("createdAt")
                    except (ValueError, AttributeError):
                        continue
                    if isinstance(path, str) and isinstance(created, str):
                        worktrees[path.rstrip("/")].append((iso_seconds(created), thread))
                # A project's own checkout is shared by every thread without a worktree.
                roots = {row[0].rstrip("/") for row in db.execute("select workspace_root from projection_projects")
                         if isinstance(row[0], str)}
            finally:
                db.close()
        except sqlite3.Error:
            return self
        self.roots = roots
        self.mtime, self.titles, self.worktrees, self.providers = mtime, titles, dict(worktrees), providers
        return self

    def by_worktree(self, cwd, when):
        """The one T3 thread whose worktree holds cwd, or None when it is shared or unknown."""
        path = cwd.rstrip("/")
        while path and path != "/":
            if path in self.roots:
                return None
            if path in self.worktrees:
                live = [thread for created, thread in self.worktrees[path] if created is None or created <= when]
                return live[0] if len(live) == 1 else None
            path = path.rpartition("/")[0]
        return None


def iso_seconds(text):
    from datetime import datetime
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def attribute(event, threads):
    """Who submitted the job: stamped by the launcher, else inferred from a T3 worktree."""
    agent = event["agent"]
    if agent.get("thread") or agent.get("session"):
        return dict(agent, source="stamped")
    thread = threads.by_worktree(event["cwd"], event["time"]) if threads else None
    if thread:
        return dict(harness=agent.get("harness") or threads.providers.get(thread), thread=thread, source="worktree")
    return dict(harness=agent.get("harness"), source=None)


def agent_key(who):
    if who.get("thread"):
        return "thread:" + who["thread"]
    if who.get("session"):
        return "session:" + who["session"]
    return "unattributed"


def percentile(sorted_values, q):
    """Nearest-rank percentile, matching the dashboard's earlier wait chart."""
    if not sorted_values:
        return None
    return sorted_values[max(0, math.ceil(len(sorted_values) * q) - 1)]


def median(values):
    values = sorted(values)
    return percentile(values, .5)


def split_reasons(event):
    """Wait seconds by category. Combined reasons share their interval equally."""
    out = Counter()
    recorded = 0.
    for reason, seconds in (event["reasons"] or {}).items():
        parts = {category(part) for part in reason.split(" · ") if part}
        for part in parts:
            out[part] += seconds / len(parts)
        recorded += seconds
    out["Unrecorded"] += max(0., event["wait"] - recorded)
    return out


def used_core_seconds(event):
    usage = event["usage"]
    return usage["avg_cores"] * usage["wall_seconds"] if usage else None


def trimmable_core_seconds(event):
    """Reserved cores above the measured peak, held for the whole run."""
    usage = event["usage"]
    if not usage:
        return None
    return max(0, event["cores"] - max(1, math.ceil(round(usage["peak_cores"], 1)))) * event["hold"]


def overlap(start, end, lo, hi):
    return max(0., min(end, hi) - max(start, lo))


def timeline(events, since, now, total_cores):
    span = now - since
    width = 3600 if span <= 2 * 86400 else 6 * 3600 if span <= 14 * 86400 else 86400
    first = math.floor(since / width) * width
    count = max(1, math.ceil((now - first) / width))
    if count > 400:
        width = math.ceil((now - first) / 400 / 3600) * 3600
        count = math.ceil((now - first) / width)
    bins = [dict(t=first + i * width, reserved=0., used=0., measured_reserved=0., waiting=0.) for i in range(count)]
    for event in events:
        lo = max(0, int((event["queued"] - first) // width))
        hi = min(count - 1, int((event["time"] - first) // width))
        for i in range(lo, hi + 1):
            b = bins[i]
            start, end = b["t"], b["t"] + width
            held = overlap(event["start"], event["time"], start, end)
            b["reserved"] += event["cores"] * held / width
            b["waiting"] += overlap(event["queued"], event["start"], start, end) / width
            if event["usage"]:
                b["measured_reserved"] += event["cores"] * held / width
                b["used"] += used_core_seconds(event) / max(event["hold"], 1e-9) * held / width
    for b in bins:
        for key in ("reserved", "used", "measured_reserved", "waiting"):
            b[key] = round(b[key], 3)
    return dict(width=width, total_cores=total_cores, bins=bins)


def group_rows(events, key):
    groups = defaultdict(list)
    for event in events:
        groups[key(event)].append(event)
    rows = []
    for name, jobs in groups.items():
        waits = sorted(job["wait"] for job in jobs)
        measured = [job for job in jobs if job["usage"]]
        reserved_measured = sum(job["cores"] * job["hold"] for job in measured)
        used = sum(used_core_seconds(job) for job in measured)
        good = [job for job in measured if job["code"] == 0][-5:]
        suggestion = None
        if good:
            # The largest recent measurement per resource, as --suggest does.
            picks = [recommend(job["usage"], job["vram"]) for job in good]
            merged = {k: max(p.get(k, 0) for p in picks) for k in set().union(*picks)}
            suggestion = request_flags(merged)
        rows.append(dict(
            name=name, runs=len(jobs), failed=sum(job["code"] != 0 for job in jobs),
            wait_total=sum(waits), wait_p50=percentile(waits, .5), wait_p90=percentile(waits, .9),
            wait_max=waits[-1], reserved_core_hours=sum(job["cores"] * job["hold"] for job in jobs) / 3600,
            measured=len(measured), used_core_hours=used / 3600,
            unused_core_hours=max(0., reserved_measured - used) / 3600,
            trimmable_core_hours=sum(trimmable_core_seconds(job) for job in measured) / 3600,
            overused=sum(job["usage"]["peak_cores"] > job["cores"] + .05 or job["usage"]["peak_rss"] > job["mem"]
                         for job in measured),
            cores=median(job["cores"] for job in jobs), mem=median(job["mem"] for job in jobs),
            peak_cores=median(job["usage"]["peak_cores"] for job in measured) if measured else None,
            peak_rss=median(job["usage"]["peak_rss"] for job in measured) if measured else None,
            suggested_flags=suggestion,
        ))
    return rows


def streaks(events):
    """Mark the third and later consecutive failure of the same job in the same directory."""
    run = Counter()
    repeats = set()
    for event in sorted(events, key=lambda e: e["time"]):
        key = (event["label"], event["cwd"])
        run[key] = run[key] + 1 if event["code"] != 0 else 0
        if run[key] >= STREAK:
            repeats.add(id(event))
    return repeats


def default_label(event):
    return bool(event["command"]) and event["label"] == event["command"].split(" ")[0]


def finding(text, action=None):
    return dict(text=text, action=action)


def pct(part, whole):
    return f"{part / whole:.0%}" if whole else "—"


def hours(seconds):
    return f"{seconds / 3600:,.1f} h"


def analyze(events, bypasses, now, *, hours_back=168, label=None, group="label", threads=None,
            audit=None, total_cores=None):
    since = now - hours_back * 3600 if hours_back else min((e["queued"] for e in events), default=now)
    scope = [e for e in events if e["time"] >= since and (not label or e["label"] == label)]
    who = {id(e): attribute(e, threads) for e in scope}
    names = threads.titles if threads else {}
    waits = sorted(e["wait"] for e in scope)
    measured = [e for e in scope if e["usage"]]
    reserved_cs = sum(e["cores"] * e["hold"] for e in scope)
    measured_reserved_cs = sum(e["cores"] * e["hold"] for e in measured)
    used_cs = sum(used_core_seconds(e) for e in measured)
    failed = [e for e in scope if e["code"] != 0]
    repeats = streaks(scope)
    out = dict(since=since, now=now, hours=hours_back, label=label, group=group)

    stamped = sum(who[id(e)]["source"] == "stamped" for e in scope)
    inferred = sum(who[id(e)]["source"] == "worktree" for e in scope)
    in_range_bypasses = [b for b in bypasses if finite(b.get("time")) and b["time"] >= since]
    out["coverage"] = dict(
        events=len(scope), all_events=len(events), measured=len(measured),
        stamped=stamped, inferred=inferred, reasons=sum(e["reasons"] is not None for e in scope),
        bypasses=len(in_range_bypasses),
        audit_generated=audit.get("generated") if audit else None,
    )
    out["summary"] = dict(
        runs=len(scope), failed=len(failed), wait_hours=sum(waits) / 3600,
        wait_p50=percentile(waits, .5), wait_p90=percentile(waits, .9), wait_p99=percentile(waits, .99),
        wait_max=waits[-1] if waits else None, reserved_core_hours=reserved_cs / 3600,
        used_core_hours=used_cs / 3600, measured_reserved_core_hours=measured_reserved_cs / 3600,
        efficiency=used_cs / measured_reserved_cs if measured_reserved_cs else None,
        failed_core_hours=sum(e["cores"] * e["hold"] for e in failed) / 3600,
        repeat_failures=len(repeats),
        repeat_core_hours=sum(e["cores"] * e["hold"] for e in scope if id(e) in repeats) / 3600,
    )

    # Why jobs waited.
    by_category = Counter()
    runs_by_category = Counter()
    for e in scope:
        split = split_reasons(e)
        by_category.update(split)
        for name, seconds in split.items():
            if seconds >= 1:
                runs_by_category[name] += 1
    total_wait = sum(by_category.values())
    notes = dict(CATEGORIES)
    out["reasons"] = [dict(category=name, seconds=by_category[name], runs=runs_by_category[name], note=notes[name])
                      for name, _ in CATEGORIES if by_category[name] > 0]
    recorded = {k: v for k, v in by_category.items() if k != "Unrecorded"}
    if recorded:
        top = max(recorded, key=recorded.get)
        out["reasons_finding"] = finding(
            f"{top} accounts for {pct(recorded[top], sum(recorded.values()))} of recorded wait "
            f"({hours(recorded[top])}). {notes[top][0].upper() + notes[top][1:]}."
            + (f" Only {out['coverage']['reasons']} of {len(scope)} runs recorded reasons so far, so treat "
               "this as early." if out["coverage"]["reasons"] < len(scope) / 2 else ""),
            ACTIONS.get(top))
    elif total_wait:
        out["reasons_finding"] = finding(
            "No completed job in this range recorded why it waited. Launchers from this version log "
            "wait reasons; the split fills in as they complete.", None)

    # Reserved vs used capacity.
    out["timeline"] = timeline(scope, since, now, total_cores)
    if measured_reserved_cs:
        out["capacity_finding"] = finding(
            f"Measured jobs averaged {pct(used_cs, measured_reserved_cs)} of the cores they reserved over their "
            f"run. Builds burst, so average use below the reservation is expected; the gap only frees "
            f"capacity where reservations sit above each run's peak (see the next view).",
            "Trim reservations above peak first; if waits stay long after that, the machine needs more "
            "capacity or fewer concurrent agents.")

    # Labels or command shapes.
    keyed = (lambda e: e["command"].split(" ")[0] or "?") if group == "command" else (lambda e: e["label"])
    rows = group_rows(scope, keyed)
    out["groups_total"] = len(rows)
    out["groups"] = sorted(rows, key=lambda r: -r["wait_total"])[:TOP_ROWS]
    trimmable = sum(r["trimmable_core_hours"] for r in rows)
    out["summary"]["trimmable_core_hours"] = trimmable
    out["idle_groups"] = sorted((r for r in rows if r["trimmable_core_hours"] > 0),
                                key=lambda r: -r["trimmable_core_hours"])[:10]
    if out["idle_groups"]:
        top = out["idle_groups"][0]
        share = sum(r["trimmable_core_hours"] for r in out["idle_groups"][:3]) / trimmable
        out["idle_finding"] = finding(
            f"{hours(trimmable * 3600)} of reserved core-time sat above each run's own measured peak; the top 3 "
            f"groups hold {share:.0%} of it. {top['name']} typically reserves {top['cores']:g} cores and peaks at "
            f"{top['peak_cores'] or 0:.1f}.",
            (f"Change its default or skill prompt to {top['suggested_flags']}"
             + (" (its typical run exceeds today's reservation, so the trim is on its smaller runs)."
                if (top["peak_cores"] or 0) > top["cores"] else ".")) if top["suggested_flags"] else None)
    singletons = sum(1 for r in rows if r["runs"] == 1)
    defaults = sum(default_label(e) for e in scope)
    out["hygiene"] = dict(groups=len(rows), singletons=singletons, default_labels=defaults)
    if group == "label" and rows:
        out["hygiene_finding"] = finding(
            f"{singletons} of {len(rows)} labels were used once and {defaults} runs kept the default "
            "executable label; --suggest and per-label history only work on reused labels.",
            "Ask agents for stable labels per job kind (for example \"OpenGGF Maven\"), with task details elsewhere."
            if singletons > len(rows) / 2 else None)

    # Agents.
    by_agent = defaultdict(list)
    for e in scope:
        by_agent[agent_key(who[id(e)])].append(e)
    bypass_by_agent = defaultdict(list)
    for b in in_range_bypasses:
        bypass_by_agent[agent_key(dict(thread=b.get("thread"), session=b.get("session")))].append(b)
    agents = []
    for key in by_agent.keys() | bypass_by_agent.keys():
        jobs, skipped = by_agent.get(key, []), bypass_by_agent.get(key, [])
        sample = who[id(jobs[0])] if jobs else dict(harness=skipped[0].get("harness"), thread=skipped[0].get("thread"),
                                                    session=skipped[0].get("session"))
        harness = next((who[id(e)].get("harness") for e in jobs if who[id(e)].get("harness")), None) or \
            next((b.get("harness") for b in skipped if b.get("harness")), None)
        thread = sample.get("thread")
        if thread and thread not in names and len(thread) == 96:  # Launchers once cut ids at 96 characters.
            thread = threads.full_id(thread) if threads else thread
        title = names.get(thread) or next((b.get("title") for b in skipped if b.get("title")), None)
        got = [e for e in jobs if e["usage"]]
        agents.append(dict(
            key=key, harness=harness, thread=thread, session=sample.get("session"), title=title,
            source=sample.get("source"), runs=len(jobs), bypasses=len(skipped),
            bypass_rate=len(skipped) / (len(skipped) + len(jobs)) if skipped or jobs else None,
            failed=sum(e["code"] != 0 for e in jobs), repeat_failures=sum(id(e) in repeats for e in jobs),
            wait_hours=sum(e["wait"] for e in jobs) / 3600,
            reserved_core_hours=sum(e["cores"] * e["hold"] for e in jobs) / 3600,
            idle_core_hours=sum(trimmable_core_seconds(e) for e in got) / 3600,
            cores_ratio=median(e["usage"]["peak_cores"] / e["cores"] for e in got) if got else None,
            mem_ratio=median(e["usage"]["peak_rss"] / e["mem"] for e in got) if got else None,
            time_ratio=median(e["usage"]["wall_seconds"] / e["estimate"] for e in got) if got else None,
            exclusive_runs=sum(e["exclusive"] or e["gpu_exclusive"] for e in jobs),
            exclusive_hours=sum(e["hold"] for e in jobs if e["exclusive"]) / 3600,
            default_labels=sum(default_label(e) for e in jobs),
        ))
    agents.sort(key=lambda a: -(a["reserved_core_hours"] + a["bypasses"]))
    out["agents_total"] = len(agents)
    out["agents"] = agents[:TOP_ROWS]
    harnesses = defaultdict(lambda: Counter())
    for a in agents:
        h = harnesses[a["harness"] or "unknown"]
        h["agents"] += 1
        for k in ("runs", "bypasses", "failed", "repeat_failures", "default_labels", "exclusive_runs"):
            h[k] += a[k]
        h["reserved_core_hours"] += a["reserved_core_hours"]
        h["idle_core_hours"] += a["idle_core_hours"]
    out["harnesses"] = [dict(harness=name, **counts) for name, counts in
                        sorted(harnesses.items(), key=lambda item: -item[1]["runs"])]
    attributed = stamped + inferred
    leaders = [a for a in agents if a["bypasses"]]
    if leaders:
        worst = max(leaders, key=lambda a: a["bypasses"])
        out["agents_finding"] = finding(
            f"{len(in_range_bypasses)} heavy commands ran outside the queue; "
            f"{worst['title'] or worst['key']} ({worst['harness'] or 'unknown'}) ran {worst['bypasses']}.",
            "Check that agent's instructions load the agent-run skill before heavy work.")
    else:
        out["agents_finding"] = finding(
            f"{pct(attributed, len(scope))} of runs are attributed to an agent. No heavy work outside the "
            "queue was logged in this range (scans run only while a launcher is alive or --watch-bypasses runs).",
            None)
    if len(repeats):
        out["repeat_finding"] = finding(
            f"{len(repeats)} runs were the third or later consecutive failure of the same job in the same "
            f"directory, holding {hours(out['summary']['repeat_core_hours'] * 3600)} of reserved core-time.",
            "Agents retrying a failing build should read the failure first; consider a skill note.")

    # Wait by completion hour of week, UTC.
    heat = [[0., 0] for _ in range(168)]
    for e in scope:
        t = time.gmtime(e["time"])
        cell = heat[((t.tm_wday + 1) % 7) * 24 + t.tm_hour]  # Sunday first, as the page draws it.
        cell[0] += e["wait"]
        cell[1] += 1
    out["heatmap"] = heat

    exceeded = []
    for name, key, metric in (("CPU", "cores", "peak_cores"), ("Memory", "mem", "peak_rss"),
                              ("Runtime", "estimate", "wall_seconds"), ("VRAM", "vram", "peak_vram")):
        jobs = [e for e in measured if finite(e["usage"].get(metric)) is not None and (key != "vram" or e["vram"])]
        over = sum((round(e["usage"][metric], 1) if key == "cores" else e["usage"][metric]) > e[key] for e in jobs)
        exceeded.append(dict(resource=name, over=over, of=len(jobs)))
    out["exceeded"] = exceeded
    out["exclusive"] = dict(
        runs=sum(e["exclusive"] for e in scope), gpu_runs=sum(e["gpu_exclusive"] for e in scope),
        hours=sum(e["hold"] for e in scope if e["exclusive"]) / 3600,
        blocked_hours=by_category["Exclusive jobs"] / 3600)
    if audit:
        out["audit"] = audit
    out["labels"] = sorted({e["label"] for e in events if e["time"] >= since})
    return out


class Analytics:
    """Serve analyze() for the dashboard, cached by file state and query."""

    def __init__(self, state, threads=None, ttl=30):
        self.state, self.threads, self.ttl = state, threads or Threads(), ttl
        self.cache = {}
        self.lock = threading.Lock()  # Threaded HTTP handlers share the cache.

    def signature(self):
        parts = [tuple(path.name for path in logs.segments(self.state, name)) for name in (TELEMETRY, BYPASSES)]
        for name in (TELEMETRY, BYPASSES, AUDIT_NAME):
            try:
                info = (self.state / name).stat()
                parts.append((info.st_size, info.st_mtime_ns))
            except OSError:
                parts.append(None)
        return tuple(parts)

    def __call__(self, hours_back=168, label=None, group="label", total_cores=None):
        with self.lock:
            return self.compute(hours_back, label, group, total_cores)

    def compute(self, hours_back, label, group, total_cores):
        key = (hours_back, label, group, total_cores)
        signature, now = self.signature(), time.time()
        hit = self.cache.get(key)
        if hit and hit[0] == signature and now - hit[1] < self.ttl:
            return hit[2]
        events, bypasses, audit = load(self.state, now - hours_back * 3600 if hours_back else None)
        result = analyze(events, bypasses, now, hours_back=hours_back, label=label, group=group,
                         threads=self.threads.refresh(), audit=audit, total_cores=total_cores)
        result["generated_in"] = round(time.time() - now, 3)
        if len(self.cache) > 32:
            self.cache.clear()
        self.cache[key] = (signature, now, result)
        return result

