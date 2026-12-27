"""A shared Linux admission queue for cooperative batch jobs."""
import argparse
from collections import defaultdict, deque
from contextlib import contextmanager
from dataclasses import dataclass, replace
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time

from agent_run_cpu import mark_running, measure_cpu, write_state
import agent_run_logs as logs
import agent_run_net as network
import agent_run_priority as priorities
from agent_run_priority import background, legacy
import agent_run_scope as scope
from agent_run_usage import UsageSampler, accuracy, recommend

GIB = 1 << 30
SLOTS = 64
TELEMETRY = "telemetry.jsonl"
TELEMETRY_SEGMENT = 16 << 20  # Live log size that starts a new compressed segment.
POLL_SECONDS = .25
SUGGEST_RUNS = 5
LEASE_ENV = "AGENT_RUN_LEASE_FD"
EXCLUSIVE_DRAIN = "exclusive-drain"
FORWARDED_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGQUIT)


def quantity(value, multipliers):
    match = re.fullmatch(r"([1-9][0-9]*)([A-Za-z]*)", value)
    if not match or match[2].upper() not in multipliers:
        raise ValueError(f"Invalid quantity {value!r}")
    return int(match[1]) * multipliers[match[2].upper()]


def memory(value):
    return quantity(value, {"": 1, "B": 1, "K": 1 << 10, "M": 1 << 20, "G": GIB})


def duration(value):
    return quantity(value, {"": 1, "S": 1, "M": 60, "H": 3600})


def display_memory(amount):
    for unit, size in (("G", GIB), ("M", 1 << 20), ("K", 1 << 10)):
        if amount >= size:
            return f"{amount / size:.3g}{unit}"
    return f"{amount}B"


def resources(cores, mem, vram=0):
    word = "core" if cores == 1 else "cores"
    gpu = f" / {display_memory(vram)} VRAM" if vram else ""
    return f"{cores} {word} / {display_memory(mem)}{gpu}"


def job_resources(job):
    text = resources(job["cores"], job["mem"], job.get("vram", 0))
    if job.get("exclusive"):
        return text + " / exclusive machine"
    return text + " / exclusive GPU" if job.get("gpu_exclusive") else text


def display_duration(seconds):
    if seconds < 60:
        return f"{seconds:.2f}".rstrip("0").rstrip(".") + "s"
    minutes, rest = divmod(round(seconds), 60)
    return f"{minutes}m" + (f"{rest:02d}s" if rest else "")


def request_flags(request):
    def size(amount):
        for unit, step in (("G", GIB), ("M", 1 << 20), ("K", 1 << 10)):
            if amount % step == 0:
                return f"{amount // step}{unit}"
        return str(amount)

    flags = (f"--cores {request['cores']} --mem {size(request['mem'])} "
             f"--est {display_duration(request['estimate'])}")
    if "vram" in request:
        flags += f" --vram {size(request['vram'])}"
    return flags


def feedback(job):
    used = job["usage"]
    vram = "" if used["peak_vram"] is None else f", peak {display_memory(used['peak_vram'])} VRAM"
    if used["peak_vram"] is None and uses_gpu(job):
        vram = ", VRAM unmeasured"
    overused, overasked = accuracy(job)
    notes = []
    if overused:
        notes.append("OVER-USED " + ", ".join(overused))
    if overasked:
        notes.append("over-asked " + ", ".join(overasked))
    assessment = ("; ".join(notes) + ". ") if notes else ""
    return (f"agent-run: requested {job_resources(job)} / {display_duration(job['estimate'])}; "
            f"used peak {used['peak_cores']:.1f} cores (avg {used['avg_cores']:.1f}), "
            f"peak {display_memory(used['peak_rss'])} RSS{vram}, ran {display_duration(used['wall_seconds'])}. "
            f"{assessment}Next time: {request_flags(recommend(used, job['vram']))}")


def uses_gpu(job):
    return bool(job.get("vram") or job.get("gpu_exclusive"))


def gpu_conflict(job, running):
    """Name what stops a GPU job sharing the device, or None."""
    if job.get("gpu_exclusive"):
        return "GPU in use" if any(uses_gpu(other) for other in running) else None
    if uses_gpu(job) and any(other.get("gpu_exclusive") for other in running):
        return "Exclusive GPU job running"
    return None


def host_resources():
    mem = {}
    with open("/proc/meminfo") as info:
        for line in info:
            key, _, value = line.partition(":")
            if key in ("MemTotal", "MemAvailable"):
                mem[key] = int(value.split()[0]) << 10
    return os.sysconf("SC_NPROCESSORS_ONLN"), mem["MemTotal"], mem["MemAvailable"], os.getloadavg()[0]


def gpu_resources(selector=None, drm=Path("/sys/class/drm")):
    """Return (PCI address, total VRAM, used VRAM) for one GPU, or None without one.

    Reads the amdgpu sysfs counters. Without a selector, the card with the most
    VRAM is chosen, which skips small integrated GPUs. A selector may be a DRM
    card name such as card1 or a PCI address such as 0000:03:00.0.
    """
    best = None
    for card in sorted(drm.glob("card*")):
        if not card.name[4:].isdigit():
            continue  # Connector entries such as card1-DP-1.
        device = card / "device"
        try:
            total = int((device / "mem_info_vram_total").read_text())
            used = int((device / "mem_info_vram_used").read_text())
            address = device.resolve().name
        except (OSError, ValueError):
            continue
        if selector is not None:
            if selector in (card.name, address):
                return address, total, used
        elif best is None or total > best[1]:
            best = (address, total, used)
    if selector is not None:
        raise ValueError(f"GPU {selector!r} has no readable VRAM counters")
    return best


@dataclass(frozen=True)
class Budget:
    cores: int
    mem: int
    live_cores: float
    live_mem: int
    aging: int
    reserve_cores: int
    reserve_mem: int
    vram: int = 0
    live_vram: int = 0
    reserve_vram: int = 0
    total_vram: int = 0
    gpu: str = None
    cpu_signal: str = "load average fallback"
    cpu_settling: bool = False
    total_cores: int = 0
    ticket_seconds: int = 1200
    reattach: bool = True
    ticket_offline_pause: bool = True
    log_bypasses: bool = True
    log_agents: bool = True
    connectivity_targets: tuple = network.TARGETS
    policy: priorities.Policy = priorities.Policy()
    background_cores: float = None

    def allows(self, job):
        return (job["cores"] <= self.cores and job["mem"] <= self.mem and job.get("vram", 0) <= self.vram
                and (not background(job) or (job["mem"] <= self.policy.max_mem
                                             and job.get("vram", 0) <= self.policy.max_vram)))


def cpu_budget(budget, reading, running, now):
    if reading.source == "load average fallback":
        return budget
    live = spare = 0
    if reading.source == "short window":
        new = [job for job in running if now - job["started"] < reading.window]
        free = (budget.total_cores or budget.cores) - budget.reserve_cores - reading.busy
        spare = free - sum(job["cores"] for job in new)
        live = free + reading.background - sum(job["cores"] for job in new if not background(job))
    return replace(budget, live_cores=live, background_cores=spare,
                   cpu_signal=reading.source, cpu_settling=reading.settling)


def sample_budget(root, budget, running, now, waiting, *, write=False):
    # Give an aged normal head its fresh CPU window when the last normal
    # lease leaves, even if a background command is still running.
    active = bool(running) if any(map(legacy, waiting)) else any(not background(j) for j in running)
    reading = measure_cpu(root, active, write=write, cores=budget.total_cores,
                          background=[job for job in running if background(job)])
    return cpu_budget(budget, reading, running, now), reading


def read_budget(config_path):
    try:
        config = json.loads(config_path.read_text())
    except FileNotFoundError:
        config = {}
    return budget_for(config, host_resources(), configured_gpu(config), priorities.policy(config_path.parent, memory))


def configured_gpu(config):
    selector = config.get("gpu") if isinstance(config, dict) else None
    if selector is not None and not isinstance(selector, str):
        raise ValueError("gpu must be a DRM card name or PCI address string")
    return gpu_resources(selector)


def budget_for(config, host, gpu=None, policy=priorities.Policy()):
    if not isinstance(config, dict):
        raise ValueError("config.json must contain an object")
    unknown = config.keys() - {
        "reserve_cores", "reserve_mem", "max_cores", "max_mem", "aging_seconds", "maven_repos",
        "gpu", "reserve_vram", "max_vram", "ticket_seconds", "reattach",
        "ticket_offline_pause", "connectivity_targets", "log_bypasses", "log_agents",
    }
    if unknown:
        raise ValueError(f"Unknown config keys: {', '.join(sorted(unknown))}")

    def integer(key, default, minimum):
        value = config.get(key, default)
        if type(value) is not int or value < minimum:
            raise ValueError(f"{key} must be an integer >= {minimum}")
        return value

    def size(key, default, allow_zero=False):
        value = config.get(key, default)
        if allow_zero and value in ("0", "0B", "0b"):
            return 0
        if not isinstance(value, str):
            raise ValueError(f"{key} must be a size string such as 6G")
        return memory(value)

    total_cores, total_mem, available, load = host
    # Leave enough capacity for at least one small job on small machines.
    reserve_cores = integer("reserve_cores", min(4, total_cores // 4), 0)
    reserve_mem = size("reserve_mem", str(min(6 * GIB, total_mem // 4)), allow_zero=True)
    cores = min(total_cores - reserve_cores, integer("max_cores", total_cores, 1))
    mem = min(total_mem - reserve_mem, size("max_mem", str(total_mem)))
    if cores <= 0 or mem <= 0:
        raise ValueError("Desktop reserves leave no capacity for agent-run")
    flags = {key: config.get(key, True) for key in ("reattach", "ticket_offline_pause", "log_bypasses", "log_agents")}
    for key, value in flags.items():
        if type(value) is not bool:
            raise ValueError(f"{key} must be true or false")
    targets = config.get("connectivity_targets", network.TARGETS)
    if (not isinstance(targets, (list, tuple)) or not targets or not all(
            isinstance(target, str) and re.fullmatch(r"[A-Za-z0-9.-]+:[0-9]+", target)
            for target in targets)):
        raise ValueError("connectivity_targets must be a non-empty list of host:port strings")
    # VRAM is a third reserved resource. Without a readable GPU the budget is
    # zero, so only jobs that request VRAM are refused.
    address, total_vram, used_vram = gpu or (None, 0, 0)
    reserve_vram = size("reserve_vram", str(min(GIB, total_vram // 8)), allow_zero=True)
    max_vram = size("max_vram", str(total_vram), allow_zero=True)
    vram = max(0, min(total_vram - reserve_vram, max_vram))
    return Budget(cores, mem, total_cores - reserve_cores - load, available - reserve_mem,
                  integer("aging_seconds", 300, 1), reserve_cores, reserve_mem,
                  vram, total_vram - used_vram - reserve_vram, reserve_vram, total_vram, address,
                  total_cores=total_cores, ticket_seconds=integer("ticket_seconds", 1200, 0),
                  connectivity_targets=tuple(targets), policy=policy, **flags)


def exclusive_claim(state):
    try:
        return os.readlink(state / EXCLUSIVE_DRAIN)
    except FileNotFoundError:
        return None


def ordered_waiters(waiting, now, aging, claim=None, *, budget=None, running=()):
    # Only one old background waiter can join the aged normal queue. A new
    # turn goes behind normals that were waiting at the previous start.
    candidate = None
    if budget and not any(job.get("protected") for job in running) and not any(map(legacy, waiting)):
        oldest = min((job for job in waiting if background(job) and budget.allows(job)),
                     key=lambda j: (j["queued"], j["id"]), default=None)
        if oldest:
            last = budget.policy.last_turn
            due = oldest["queued"] + budget.policy.after_seconds
            if 0 < last <= now:
                due = max(due, last + aging)
            if now >= due:
                candidate = oldest

    def priority(job):
        arrival = job["queued"]
        if job is candidate:
            return (0, due - aging, job["id"])
        if background(job):
            return (2, arrival, job["id"])
        if job.get("exclusive") and job["id"] == claim:
            return (-1, arrival, job["id"])
        if now - arrival >= aging:
            return (0, arrival, job["id"])
        return (1, job["estimate"], arrival, job["id"])

    return [dict(job, protected=job is candidate) if background(job) else job
            for job in sorted(waiting, key=priority)]


def headroom(running, budget, *, spare=False):
    # Reservations constrain total demand, while live counters protect against
    # desktop apps and jobs outside the queue. Neither is a hard OS quota.
    live = budget.background_cores if spare and budget.background_cores is not None else budget.live_cores
    cores = min(budget.cores - sum(job["cores"] for job in running if spare or not background(job)), live)
    mem = min(budget.mem - sum(job["mem"] for job in running), budget.live_mem)
    vram = min(budget.vram - sum(job.get("vram", 0) for job in running), budget.live_vram)
    return cores, mem, vram


def fits(job, cores, mem, vram):
    # Jobs without a GPU request never wait on VRAM, even when the desktop has
    # pushed live VRAM headroom below zero.
    need = job.get("vram", 0)
    return job["cores"] <= cores and job["mem"] <= mem and (not need or need <= vram)


def exclusive_turn(waiting, running, budget):
    for job in running:
        if job.get("exclusive"):
            return job, "running"
    head = next((job for job in waiting if budget.allows(job)
                 and (not background(job) or job.get("protected"))), None)
    if head and head.get("exclusive"):
        return head, "draining"
    return None, None


def backfill_window(running, now):
    """Seconds an exclusive drain is expected to take, for backfilling.

    A job inside its estimate is expected to end on time. A job past its
    estimate is expected to run about as long again as it has overrun, so
    backfill can delay the exclusive job by at most its overrun so far.
    """
    return max((abs(job["started"] + job["estimate"] - now) for job in running), default=0)


def backfills(job, turn, window):
    # A shorter job may use the capacity an exclusive drain leaves idle.
    blocker, phase = turn
    return (phase == "draining" and blocker["id"] != job["id"] and not job.get("exclusive")
            and job["estimate"] <= window)


def exclusive_wait_reason(job, running, turn, window=0):
    blocker, phase = turn
    if blocker and backfills(job, turn, window):
        return None
    if blocker and (phase == "running" or blocker["id"] != job["id"] or running):
        if phase == "draining" and not running:
            phase = "has priority"
        return f"Exclusive job {blocker.get('label') or blocker['id']} {phase}"
    if job.get("exclusive") and running:
        return "Waiting for running jobs to finish"
    if job.get("exclusive") and not blocker and (not background(job) or job.get("protected")):
        return "Exclusive job must reach the front"
    return None


def should_drain(job, running, budget, now, mixed, available):
    # An idle queue cannot free more capacity by waiting for its own jobs.
    if background(job):
        return bool(running) and job.get("protected")
    return (bool(running) and now - job["queued"] >= budget.aging
            and (mixed or any(not background(other) for other in running)
                 or not fits(job, budget.cores, *available[1:]) or gpu_conflict(job, running)))


def cpu_retry(waiting, running, budget, now):
    if not budget.cpu_settling or any(not background(job) for job in running):
        return False
    head = next((job for job in waiting if budget.allows(job)), None)
    if head and background(head):
        return False
    return bool(head and now - head["queued"] >= budget.aging
                and head["cores"] > budget.live_cores
                and fits(head, budget.cores, budget.live_mem, budget.live_vram))


def leaves_room(job, other, available):
    """CPU is reclaimable. Both requests must fit together on everything else."""
    _, mem, vram = available
    return (not job.get("exclusive") and not other.get("exclusive")
            and job["mem"] + other["mem"] <= mem and not gpu_conflict(job, [other])
            and (not job.get("vram") or not other.get("vram")
                 or job["vram"] + other["vram"] <= vram))


def limits(job, running, budget, available):
    cores, mem, vram = available
    reasons = []
    if job["cores"] > cores and not job.get("protected"):
        if budget.cpu_signal == "sampling":
            reasons.append("Sampling CPU")
        elif job["cores"] > budget.live_cores:
            reasons.append("Live CPU usage" if budget.cpu_signal == "short window" else "Live CPU load")
        else:
            reasons.append("Reserved CPU capacity")
    if job["mem"] > mem:
        reasons.append("Live memory headroom" if job["mem"] > budget.live_mem
                       else "Reserved memory capacity")
    if job.get("vram") and job["vram"] > vram:
        reasons.append("Live VRAM headroom" if job["vram"] > budget.live_vram
                       else "Reserved VRAM capacity")
    if conflict := gpu_conflict(job, running):
        reasons.append(conflict)
    return " · ".join(reasons)


def background_limit(job, running, normal, budget, spare, window):
    policy = budget.policy
    active = [other for other in running if background(other)]
    if job["mem"] + sum(other["mem"] for other in active) > policy.max_mem:
        return "Background memory ceiling"
    if job.get("vram") and job["vram"] + sum(other.get("vram", 0) for other in active) > policy.max_vram:
        return "Background VRAM ceiling"
    if job.get("protected"):
        return None
    if min(budget.mem, job["mem"] + policy.keep_mem) > spare[1]:
        return "Keeping memory free for normal jobs"
    if job.get("vram") and min(budget.vram, job["vram"] + policy.keep_vram) > spare[2]:
        return "Keeping VRAM free for normal jobs"
    for other in normal:
        # Use only the existing normal drain. Background work cannot extend
        # its own backfill window by starting another job.
        if other.get("exclusive") and not job.get("exclusive") and job["estimate"] <= window:
            continue
        if not leaves_room(job, other, spare) or len(running) + 1 >= SLOTS:
            return "Protecting a blocked normal waiter"
    return None


def select(waiting, running, budget, now, has_slot, turn, *, explain=False):
    """One decision for admission, waiting messages and dashboard snapshots."""
    spare = headroom(running, budget, spare=True)
    normal = [job for job in waiting if not background(job) and budget.allows(job)]
    # An old launcher can vote for a different normal waiter if it sees
    # fewer free cores than we do. Use its accounting until it has started.
    mixed = any(map(legacy, normal))
    available = spare if mixed else headroom(running, budget)
    retry = cpu_retry(waiting, running, budget, now)
    window = backfill_window(running, now)
    normal_window = backfill_window([job for job in running if not background(job)], now)
    draining = selected = None
    for position, job in enumerate(waiting, 1):
        low = background(job) and not job.get("protected")
        if not budget.allows(job):
            reason = "Exceeds background ceiling" if background(job) else "Exceeds machine budget"
        elif mixed and low:
            reason = "Waiting for legacy launchers"
        elif conflict := exclusive_wait_reason(job, running, turn, normal_window if low else window):
            reason = conflict
        elif not has_slot:
            reason = "All lease slots occupied"
        elif retry:
            reason = "Refreshing CPU after queue drained"
        elif selected:
            reason = "Earlier waiter can start"
        elif draining and not (draining.get("protected") and not background(job)
                               and leaves_room(job, draining, available)):
            reason = "Reserving a background turn" if background(draining) else "Draining for aged waiter"
        else:
            reason = limits(job, running, budget, spare if low else available)
            if not reason and background(job):
                reason = background_limit(job, running, normal, budget, spare, normal_window)
            if not reason:
                selected = job["id"]
                if not explain:
                    return selected
                reason = "Ready in this snapshot"
            elif should_drain(job, running, budget, now, mixed, available):
                draining = job
        if explain:
            job.update(position=position, admission=reason)
    return selected


def admission_reasons(waiting, running, budget, now, complete):
    if not budget or not complete:
        for position, job in enumerate(waiting, 1):
            job.update(position=position, admission="Admission unknown")
        return None
    return select(waiting, running, budget, now, len(running) < SLOTS,
                  exclusive_turn(waiting, running, budget), explain=True)


def acquire(stream):
    try:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def write_record(stream, job):
    stream.seek(0)
    stream.truncate()
    json.dump(job, stream)
    stream.flush()


def ticket_clock(sample, now):
    if sample is None:
        return "paused: connectivity not observed recently; windows restart when it is"
    if not sample["online"]:
        return "paused: model APIs unreachable"
    return f"counting: online for {display_duration(now - sample['since'])}"


def ticket_left(ticket, lifetime, sample, now):
    if sample is None or not sample["online"]:
        return "expiry paused"
    start = max(ticket.get("detached", now), sample["since"])
    return f"expires in {display_duration(max(0, lifetime - (now - start)))} unless re-run"


def state_path():
    configured = os.environ.get("XDG_STATE_HOME")
    base = Path(configured) if configured else Path.home() / ".local/state"
    if not base.is_absolute():
        raise ValueError("XDG_STATE_HOME must be absolute to share admission across projects")
    return (base / "agent-run").resolve()


class Queue:
    def __init__(self, root):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.waiting = root / "waiting"
        self.waiting.mkdir(exist_ok=True, mode=0o700)
        # Old launchers may count our leases, but must never elect a waiter
        # that is deferring to them. Both directories share the same gate.
        self.background = root / "waiting-background"
        self.background.mkdir(exist_ok=True, mode=0o700)

    def directory(self, job):
        return self.background if background(job) else self.waiting

    @contextmanager
    def gate(self):
        with (self.root / "admission.lock").open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            yield

    def budget(self):
        return read_budget(self.root / "config.json")

    def waiters(self, *, prune=None, detached=None):
        """Return live waiters, expiring detached tickets when given a budget.

        A launcher killed while waiting leaves an unlocked ticket. The ticket
        keeps its arrival time for a re-run of the same command to attach to,
        but takes no part in admission, so it cannot hold up the queue.
        """
        waiting = []
        self.tickets = 0
        sample = network.entry(self.root)
        paths = (path for folder in (self.waiting, self.background) for path in folder.glob("*.json"))
        for path in paths:
            with path.open("r+") as stream:
                if not acquire(stream):
                    waiting.append(json.load(stream))
                    continue
                try:
                    ticket = json.load(stream)
                except ValueError:
                    ticket = {}
                if prune:
                    self.tickets += self.expire(path, stream, ticket, prune, sample)
                elif detached is not None and "key" in ticket:
                    detached.append(ticket)
        return waiting

    @staticmethod
    def expire(path, stream, ticket, budget, sample):
        """Delete an expired ticket, or mark when it detached. Return whether it stays."""
        now = network.now()  # Boot time, so a suspend is an unobserved gap.
        detached = ticket.get("detached", now)
        if not budget.ticket_offline_pause and sample is not None:
            sample = dict(sample, online=True)
        # Older launchers leave no key, and a reboot restarts both clocks.
        if ("key" not in ticket or not budget.ticket_seconds or detached > now
                or ticket.get("queued", 0) > time.monotonic()
                or network.expired(detached, budget.ticket_seconds, sample, now)):
            path.unlink()
            return False
        if "detached" not in ticket:
            ticket["detached"] = now
            write_record(stream, ticket)
        return True

    def attach(self, job):
        """Lock the detached ticket for the same command and inherit its place."""
        for path in self.directory(job).glob("*.json"):
            stream = path.open("r+")
            try:
                free = acquire(stream)
                ticket = json.load(stream)
                if ticket.get("key") == job["key"]:
                    if free:
                        job.update(id=path.stem, queued=ticket["queued"])
                        write_record(stream, job)
                        return stream, path
                    print(f"agent-run: the same command is already waiting (pid {ticket['pid']}); "
                          "queueing this call separately", file=sys.stderr, flush=True)
            except BaseException:
                stream.close()
                raise
            stream.close()
        return None, None

    def slots(self):
        running, free = [], None
        # Keep the namespace fixed so every active slot stays visible.
        for index in range(SLOTS):
            path = self.root / f"slot-{index}.lock"
            try:
                stream = path.open()
            except FileNotFoundError:
                if free is None:
                    free = path
                continue
            with stream:
                if not acquire(stream):
                    running.append(json.load(stream))
                elif free is None:
                    free = path
        return running, free

    @contextmanager
    def admission(self, job, signals, keyed=False):
        waiter = None
        lease = None
        blocked = None  # (since, reason) for this launcher's last poll
        try:
            notice = 0
            while not signals.pending:
                with self.gate():
                    now = time.monotonic()
                    budget = self.budget()
                    self.check_size(job, budget)
                    if waiter is None and budget.log_bypasses:
                        # A launcher takes its turn scanning for heavy work outside the queue.
                        from agent_run_bypass import scan_in_background

                        scan_in_background(self.root)
                    if waiter is None and budget.log_agents and "agent" not in job:
                        from agent_run_bypass import agent_identity

                        if identity := agent_identity():
                            job["agent"] = identity
                    if waiter is None and "key" in job:
                        if not budget.ticket_seconds or not (budget.reattach or keyed):
                            del job["key"]
                        else:
                            self.waiters(prune=budget)
                            waiter, path = self.attach(job)
                            if waiter is not None:
                                print(f"agent-run: re-attached to its queued ticket from "
                                      f"{display_duration(now - job['queued'])} ago", file=sys.stderr)
                    if waiter is None:
                        prefix = "bg-" if background(job) else "tmp"
                        fd, name = tempfile.mkstemp(prefix=prefix, suffix=".json", dir=self.directory(job))
                        path = Path(name)
                        waiter = os.fdopen(fd, "w")
                        try:
                            acquire(waiter)
                            job.update(id=path.stem, queued=now)
                            write_record(waiter, job)
                        except BaseException:
                            waiter.close()
                            waiter = None
                            path.unlink()
                            raise
                    claim = exclusive_claim(self.root)
                    running, free = self.slots()
                    waiting = ordered_waiters(self.waiters(prune=budget), now, budget.aging, claim,
                                              budget=budget, running=running)
                    budget, _ = sample_budget(self.root, budget, running, now, waiting, write=True)
                    turn = exclusive_turn(waiting, running, budget)
                    blocker, phase = turn
                    next_claim = blocker["id"] if phase == "draining" else None
                    drain = self.root / EXCLUSIVE_DRAIN
                    # Pin the draining turn against shorter arrivals. The marker
                    # only has meaning while the referenced waiter holds its lock.
                    if next_claim != claim:
                        drain.unlink(missing_ok=True)
                        if next_claim is not None:
                            drain.symlink_to(next_claim)
                    selected = select(waiting, running, budget, now, free is not None, turn, explain=True)
                    mine = next(candidate for candidate in waiting if candidate["id"] == job["id"])
                    if blocked is not None:
                        reasons = job.setdefault("wait_reasons", {})
                        reasons[blocked[1]] = round(reasons.get(blocked[1], 0) + now - blocked[0], 3)
                    if selected != job["id"]:
                        # Attribute the time until the next poll to what blocks this job now.
                        blocked = (now, mine["admission"] or "Unknown")
                    if selected == job["id"] and not signals.pending:
                        lease = free.open("a+")
                        if not acquire(lease):
                            raise RuntimeError("Slot unexpectedly changed under the admission gate")
                        job["started"] = now
                        if mine.get("protected"):
                            job["protected"] = True
                            write_state(self.root, {"started": now}, priorities.LAST_TURN)
                        if uses_gpu(job):
                            job["gpu"] = budget.gpu
                        write_record(lease, job)
                        if not background(job) and not any(not background(j) for j in running):
                            mark_running(self.root)
                        path.unlink()
                        if next_claim == selected:
                            drain.unlink()
                        break
                    ahead = mine["position"] - 1
                if now >= notice:
                    if not notice and "key" in job:
                        print(f"agent-run: if this call is stopped while waiting, re-run the same command "
                              f"within {display_duration(budget.ticket_seconds)} to keep its place",
                              file=sys.stderr)
                    print(f"agent-run: {job['priority']} waiting for {job_resources(job)}; "
                          f"{ahead} {'job' if ahead == 1 else 'jobs'} ahead "
                          f"({now - job['queued']:.0f}s waited) · {json.dumps(mine['admission'])[1:-1]}",
                          file=sys.stderr, flush=True)
                    notice = now + 15
                if self.tickets:
                    # Outside the gate: the probe runs in a background thread.
                    network.refresh(self.root, budget.connectivity_targets, budget.ticket_offline_pause)
                time.sleep(POLL_SECONDS)
            if lease is None:
                raise InterruptedError
            yield lease.fileno()
        finally:
            if lease is not None:
                lease.close()  # Never unlock an open-file description inherited by a child.
            if waiter is not None:
                with self.gate():
                    # A signalled caller leaves its ticket for a re-run to attach to.
                    if not (signals.pending and "key" in job):
                        path.unlink(missing_ok=True)
                    waiter.close()

    @staticmethod
    def check_size(job, budget):
        needs_gpu = job.get("vram") or (job.get("gpu_exclusive") and not job.get("exclusive"))
        if needs_gpu and not budget.total_vram:
            raise ValueError("Request needs the GPU, but no GPU with readable amdgpu VRAM counters was found")
        if background(job) and (job["mem"] > budget.policy.max_mem or job.get("vram", 0) > budget.policy.max_vram):
            raise ValueError(f"Request exceeds background ceiling of {display_memory(budget.policy.max_mem)}"
                             f" / {display_memory(budget.policy.max_vram)} VRAM")
        if not budget.allows(job):
            raise ValueError(f"Request {job_resources(job)} exceeds machine budget "
                             f"of {resources(budget.cores, budget.mem, job.get('vram') and budget.vram)}")

    def status(self):
        with self.gate():
            budget = self.budget()
            now = time.monotonic()
            running, _ = self.slots()
            detached = []
            waiting = ordered_waiters(self.waiters(detached=detached), now, budget.aging,
                                      exclusive_claim(self.root), budget=budget, running=running)
            budget, _ = sample_budget(self.root, budget, running, now, waiting)
            admission_reasons(waiting, running, budget, now, True)
        sample = network.entry(self.root)
        if sample is not None and not budget.ticket_offline_pause:
            sample = dict(sample, online=True)
        boot = network.now()
        detached = [ticket for ticket in detached if budget.ticket_seconds and not network.expired(
            ticket.get("detached", boot), budget.ticket_seconds, sample, boot)]
        print(f"Machine budget {resources(budget.cores, budget.mem)}  |  "
              f"Live headroom {max(0, budget.live_cores):.1f} cores / "
              f"{display_memory(max(0, budget.live_mem))}  |  CPU: {budget.cpu_signal}")
        if budget.total_vram:
            print(f"GPU {budget.gpu} budget {display_memory(budget.vram)} VRAM  |  "
                  f"Live headroom {display_memory(max(0, budget.live_vram))}")
        print(f"{len(running)} running, {len(waiting)} waiting, {len(detached)} detached")
        if detached:
            print("Detached tickets " + ticket_clock(sample, boot))
        for state, jobs, since in (("running", running, "started"), ("waiting", waiting, "queued"),
                                   ("detached", detached, "queued")):
            for job in jobs:
                # Escape control characters before displaying caller-supplied text.
                label = json.dumps(job["label"], ensure_ascii=True)[1:-1]
                cwd = json.dumps(job["cwd"], ensure_ascii=True)[1:-1]
                suffix = ""
                if state == "waiting":
                    suffix = "  |  " + json.dumps(job["admission"])[1:-1]
                elif state == "detached":
                    suffix = "  |  " + ticket_left(job, budget.ticket_seconds, sample, boot)
                priority = job.get("priority", "normal") + (" (protected)" if job.get("protected") else "")
                print(f"{state} {label}  |  {priority}  |  pid {job['pid']}  |  "
                      f"{job_resources(job)}  |  "
                      f"{now - job[since]:.1f}s  |  {cwd}{suffix}")

    def record(self, job, code):
        event = dict(job, time=time.time(), exit_code=code,
                     wait_seconds=job["started"] - job["queued"],
                     hold_seconds=time.monotonic() - job["started"])
        with self.gate():
            with (self.root / TELEMETRY).open("a+b") as log:
                if log.tell():
                    log.seek(-1, os.SEEK_END)
                    if log.read(1) != b"\n":
                        log.write(b"\n")  # Isolate a previous interrupted write.
                log.write((json.dumps(event) + "\n").encode("ascii"))
                rotated = logs.rotate(self.root, TELEMETRY, log.tell(), TELEMETRY_SEGMENT)
        if rotated:
            try:
                logs.compress(self.root, TELEMETRY)
            except OSError:
                pass  # The segment stays readable uncompressed; the next rotation retries.

    def events(self):
        yield from logs.records(self.root, TELEMETRY)

    def stats(self):
        count = failures = exclusive = 0
        totals, maxima = [0., 0.], [0., 0.]
        labels = defaultdict(lambda: [0, 0, 0])
        classes = defaultdict(lambda: [0, 0., 0.])
        reasons = defaultdict(float)
        for event in self.events():
            count += 1
            failures += event["exit_code"] != 0
            exclusive += event.get("exclusive") is True
            priority = event.get("priority", "normal")
            group = classes[priority]
            group[0] += 1
            group[1] += event["wait_seconds"]
            group[2] = max(group[2], event["wait_seconds"])
            if background(event):
                for reason, seconds in event.get("wait_reasons", {}).items():
                    reasons[reason] += seconds
            for i, name in enumerate(("wait_seconds", "hold_seconds")):
                totals[i] += event[name]
                maxima[i] = max(maxima[i], event[name])
            if event.get("usage"):
                overused, overasked = accuracy(event)
                counts = labels[priority, event["label"]]
                counts[0] += 1
                counts[1] += bool(overused)
                counts[2] += bool(overasked)
        print(f"{count} completed, {failures} nonzero exits, {exclusive} machine-exclusive")
        if count:
            for label, total, maximum in zip(("wait", "hold"), totals, maxima):
                print(f"{label}: mean {total / count:.2f}s, max {maximum:.2f}s")
        for priority, (runs, wait, longest) in sorted(classes.items()):
            print(f"{priority}: {runs} completed, wait mean {wait/runs:.2f}s, max {longest:.2f}s")
        for reason, seconds in sorted(reasons.items(), key=lambda pair: -pair[1]):
            print(f"background waited {seconds:.2f}s for {json.dumps(reason)[1:-1]}")
        for (priority, label), (measured, overused, overasked) in sorted(labels.items()):
            label = json.dumps(label)[1:-1]
            print(f"[{priority}] {label}: {measured} measured, {overused} over-used, {overasked} over-asked")

    def suggest(self, label, shape):
        recent = defaultdict(lambda: deque(maxlen=SUGGEST_RUNS))
        for event in self.events():
            if event.get("label") != label or event["exit_code"] != 0 or not event.get("usage"):
                continue
            command = event["command"]
            if shape is None or command == shape:
                latest = command
                recent[command].append(recommend(event["usage"], event.get("vram", 0)))
        if not recent:
            print(f"agent-run: No measured successful runs for {json.dumps(label)}", file=sys.stderr)
            return 1
        request = {}
        for run in recent[latest]:
            for key, value in run.items():
                request[key] = max(value, request.get(key, 0))
        print(request_flags(request))
        return 0


class Signals:
    def __init__(self):
        self.pending = None
        self.child = None
        self.scope = None
        self.cancelled = False

    @contextmanager
    def installed(self):
        previous = {sig: signal.signal(sig, self.handle) for sig in FORWARDED_SIGNALS}
        try:
            yield self
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)

    def forward(self, signum):
        try:
            os.killpg(self.child.pid, signum)
        except ProcessLookupError:
            pass

    def handle(self, signum, _frame):
        if self.child is None:
            self.pending = self.pending or signum
        else:
            self.cancel(signum)

    def cancel(self, signum):
        self.forward(signum)
        if self.scope and not self.cancelled:
            self.cancelled = True
            signal.alarm(2)  # A background command can ignore the forwarded signal.

    def kill_group(self, *_):
        if self.child:
            self.forward(signal.SIGKILL)

    def run(self, command, lease, java_cores, job):
        if self.pending:
            return 128 + self.pending, None

        environment = dict(os.environ, **{LEASE_ENV: str(lease)}, AGENT_RUN_PRIORITY=job["priority"])
        if background(job):
            self.scope = scope.unit(job)
            command = [sys.executable, "-I", "-S", scope.__file__, self.scope, *command]
            previous_alarm = signal.signal(signal.SIGALRM, self.kill_group)
        if java_cores is not None:
            options = environment.get("JAVA_TOOL_OPTIONS", "")
            environment["JAVA_TOOL_OPTIONS"] = f"{options} -XX:ActiveProcessorCount={java_cores}".strip()
        started = time.monotonic()
        try:
            self.child = subprocess.Popen(command, env=environment, pass_fds=(lease,),
                                          start_new_session=True)
        except FileNotFoundError as error:
            print(f"agent-run: {error}", file=sys.stderr)
            return 127, None
        except PermissionError as error:
            print(f"agent-run: {error}", file=sys.stderr)
            return 126, None

        # A signal received while Popen was creating the group is still pending.
        if self.pending:
            self.cancel(self.pending)
        sampler = UsageSampler(self.child.pid, started, job.get("gpu"))
        try:
            _, status, rusage = os.wait4(self.child.pid, 0)
            ended = time.monotonic()
            code = self.child.returncode = os.waitstatus_to_exitcode(status)
        finally:
            if self.scope:
                signal.alarm(0)
                signal.signal(signal.SIGALRM, previous_alarm)
                if self.cancelled:
                    self.kill_group()
                    # Even descendants that changed sessions stay in the scope.
                    scope.quiet("systemctl", "--user", "kill", "--signal=KILL", self.scope)
            self.child = None
            sampler.stop()
        return (128 - code if code < 0 else code), sampler.usage(ended, rusage)


def defaults(command):
    name = Path(command[0]).name
    if name in ("mvn", "mvnw"):
        return 4, 4 * GIB, 600
    if name == "java" and "-jar" in command:
        jar = command.index("-jar")
        if command[jar + 2:jar + 4] == ["bench", "run"]:
            args = command[jar + 4:]
            cores = 4
            for i, token in enumerate(args):
                if token == "--jobs" and i + 1 < len(args):
                    cores = quantity(args[i + 1], {"": 1})
                elif token.startswith("--jobs="):
                    cores = quantity(token.split("=", 1)[1], {"": 1})
            return cores, 3 * GIB, 600
    return 4, 2 * GIB, 600


# Display common build operations without persisting arbitrary argv values.
DISPLAY_ARGUMENTS = frozenset({
    "build", "check", "clean", "compile", "install", "lint", "package", "run",
    "test", "verify", "bench", "--release", "--no-daemon", "--offline", "-B", "-q",
})


def display_command(command):
    if not command:
        return None
    executable = Path(command[0]).name or "command"
    parts = [executable[:256]]
    for index, arg in enumerate(command[1:]):
        if index == 8 or arg not in DISPLAY_ARGUMENTS:
            parts.append("…")
            break
        parts.append(arg)
    return " ".join(parts)


def update(source=None, out=sys.stdout):
    """Fast-forward the Git checkout holding this file, wherever it is installed."""
    source = Path(source or Path(__file__).resolve().parent)

    def git(*args, capture=True):
        return subprocess.run(["git", "-C", str(source), *args], text=True, check=True,
                              stdout=subprocess.PIPE if capture else None,
                              stderr=subprocess.PIPE if capture else None).stdout

    try:
        root = git("rev-parse", "--show-toplevel").strip()
    except FileNotFoundError:
        raise OSError("--update needs git on PATH") from None
    except subprocess.CalledProcessError:
        raise ValueError(f"{source} is not inside a Git checkout; reinstall from a clone") from None
    try:
        upstream = git("rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{upstream}").strip()
    except subprocess.CalledProcessError:
        raise ValueError(f"{root} has no upstream branch to update from") from None
    before = git("rev-parse", "HEAD").strip()
    try:
        git("fetch", "--quiet", capture=False)
        git("merge", "--ff-only", "--quiet", "@{upstream}", capture=False)
    except subprocess.CalledProcessError:
        raise ValueError(f"could not fast-forward {root} to {upstream}; "
                         "resolve its local changes or commits, then retry") from None
    after = git("rev-parse", "HEAD").strip()
    if before == after:
        print(f"agent-run is up to date at {after[:9]} ({root})", file=out)
        return 0
    print(f"Updated {root} to {upstream} {after[:9]}:", file=out)
    print(git("log", "--oneline", "--no-decorate", f"{before}..{after}").rstrip(), file=out)
    if git("diff", "--name-only", before, after, "--", "install.sh").strip():
        print(f"install.sh changed; run {root}/install.sh to link new commands and skills.", file=out)
    print("Restart any running dashboard to load the new version.", file=out)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, usage=(
        "%(prog)s [--mem 4G] [--cores 4] [--vram 8G] [--gpu-exclusive] [--exclusive] "
        "[--est 10m] [--label LABEL] [--key KEY] [--java-cores] [--priority CLASS] -- COMMAND ...\n"
        "       %(prog)s --set-priority PATTERN CLASS | --remove-priority PATTERN | --list-priorities\n"
        "       %(prog)s --suggest --label LABEL [-- COMMAND ...]\n"
        "       %(prog)s --status | --stats | --bypasses | --watch-bypasses | --dashboard [--port N]"
        " | --audit-transcripts | --update"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--set-priority", nargs=2, metavar=("PATTERN", "CLASS"),
                      help="set a project path glob to normal or background")
    mode.add_argument("--remove-priority", metavar="PATTERN", help="remove a project priority rule")
    mode.add_argument("--list-priorities", action="store_true", help="list project priority rules")
    mode.add_argument("--status", action="store_true", help="show running and waiting jobs")
    mode.add_argument("--stats", action="store_true", help="summarize completed-job telemetry")
    mode.add_argument("--bypasses", action="store_true",
                      help="show heavy work that agents ran outside the queue")
    mode.add_argument("--watch-bypasses", action="store_true",
                      help="scan for heavy work outside the queue until stopped")
    mode.add_argument("--suggest", action="store_true", help="recommend reservations from recent runs")
    mode.add_argument("--audit-transcripts", action="store_true",
                      help="count heavy commands agents ran with and without agent-run (last 30 days)")
    mode.add_argument("--dashboard", action="store_true", help="serve the local read-only dashboard")
    mode.add_argument("--update", action="store_true", help="fast-forward this installation's Git checkout")
    parser.add_argument("--port", type=int, help="dashboard port (default: 8767)")
    parser.add_argument("--mem", help="estimated memory, such as 4G")
    parser.add_argument("--priority", choices=priorities.CLASSES, help="override the environment and project class")
    parser.add_argument("--cores", type=int, help="estimated CPU cores")
    parser.add_argument("--vram", help="estimated GPU memory, such as 8G (default: no GPU use)")
    parser.add_argument("--gpu-exclusive", action="store_true",
                        help="run only while no other queued GPU job is running")
    parser.add_argument("--exclusive", action="store_true", help="run alone on the shared machine")
    parser.add_argument("--est", help="expected run time for queue ordering, such as 10m")
    parser.add_argument("--label", help="name to show in the queue")
    parser.add_argument("--key", help="re-attach to a stopped call's queue place by this name "
                        "instead of by the same command in the same directory")
    parser.add_argument("--java-cores", action="store_true", help="export a JVM processor-count hint")
    argv = sys.argv[1:] if argv is None else argv
    split = argv.index("--") if "--" in argv else len(argv)
    args = parser.parse_args(argv[:split])
    command = argv[split + 1:]
    manage = args.set_priority is not None or args.remove_priority is not None or args.list_priorities
    observation = (manage or args.status or args.stats or args.dashboard or args.update or args.suggest
                   or args.bypasses or args.watch_bypasses or args.audit_transcripts)
    if args.port is not None and (not args.dashboard or not 0 <= args.port <= 65535):
        parser.error("--port requires --dashboard and must be between 0 and 65535")
    reservations = (args.java_cores or args.gpu_exclusive or args.exclusive or any(
        value is not None for value in (args.mem, args.cores, args.vram, args.est, args.key, args.priority)))
    if args.suggest:
        if not args.label or reservations or (split < len(argv) and not command):
            parser.error("--suggest requires --label and accepts an optional command shape after --")
    elif observation and (split < len(argv) or reservations or args.label is not None):
        parser.error("this operation does not take a command or resource options")
    if not observation and not command:
        parser.error("supply a command after --")

    try:
        if args.update:
            return update()
        state = state_path()
        if args.audit_transcripts:
            from agent_run_audit import main as audit

            return audit(state)
        if args.bypasses or args.watch_bypasses:
            from agent_run_bypass import show, watch

            if args.bypasses:
                return show(state)
            try:
                watch(state)
            except KeyboardInterrupt:
                pass
            return 0
        if args.dashboard:
            from agent_run_dashboard import DEFAULT_PORT, serve

            serve(state, DEFAULT_PORT if args.port is None else args.port)
            return 0
        queue = Queue(state)
        if manage:
            priorities.manage(queue, args)
            return 0
        if args.suggest:
            return queue.suggest(args.label, display_command(command))
        if observation:
            queue.status() if args.status else queue.stats()
            return 0
        cores, mem, estimate = defaults(command)
        cores = cores if args.cores is None else args.cores
        mem = mem if args.mem is None else memory(args.mem)
        estimate = estimate if args.est is None else duration(args.est)
        if cores <= 0:
            raise ValueError("--cores must be positive")
        job = dict(cores=cores, mem=mem, vram=0 if args.vram is None else memory(args.vram),
                   priority=priorities.resolve(state, args.priority, os.getcwd()),
                   exclusive=args.exclusive, gpu_exclusive=args.gpu_exclusive or args.exclusive,
                   estimate=estimate, pid=os.getpid(), cwd=os.getcwd(),
                   label=args.label or Path(command[0]).name, command=display_command(command))
        # Only a digest of the command is stored, like the display command.
        identity = json.dumps([job["cwd"], command if args.key is None else ["--key", args.key]])
        job["key"] = hashlib.sha256(identity.encode()).hexdigest()[:32]
        with Signals().installed() as signals:
            try:
                with queue.admission(job, signals, keyed=args.key is not None) as lease:
                    code, used = signals.run(command, lease, cores if args.java_cores else None, job)
                    if used is not None:
                        job["usage"] = used
                    try:
                        queue.record(job, code)
                    except OSError as error:
                        print(f"agent-run: could not record telemetry: {error}", file=sys.stderr)
                if used is not None:
                    try:
                        print(feedback(job), file=sys.stderr, flush=True)
                    except OSError:
                        pass  # Feedback is advisory and the command has already exited.
                return code
            except InterruptedError:
                if signals.pending:
                    return 128 + signals.pending
                raise
    except (OSError, ValueError, KeyError) as error:
        print(f"agent-run: {error}", file=sys.stderr)
        return 2
