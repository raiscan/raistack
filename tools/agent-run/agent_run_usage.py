"""Linux process-tree measurements and reservation recommendations."""

from dataclasses import dataclass
import math
import os
from pathlib import Path
from threading import Event, Thread
import time

SAMPLE_SECONDS = .5
PAGE_SIZE = os.sysconf("SC_PAGE_SIZE")
TICKS_PER_SECOND = os.sysconf("SC_CLK_TCK")
MEMORY_STEP = 64 << 20
VRAM_UNITS = {"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30}


@dataclass(frozen=True)
class Process:
    pid: int
    name: str
    parent: int
    session: int
    start: int
    ticks: int
    reaped_ticks: int
    rss: int


def process_rows(proc):
    rows = {}
    for path in proc.iterdir():
        if not path.name.isascii() or not path.name.isdecimal():
            continue
        try:
            name, _, fields = (path / "stat").read_text(errors="replace").rpartition(")")
            fields = fields.split()
            pid = int(path.name)
            rows[pid] = Process(
                pid, name.partition("(")[2], int(fields[1]), int(fields[3]), int(fields[19]),
                int(fields[11]) + int(fields[12]), int(fields[13]) + int(fields[14]),
                max(0, int(fields[21])) * PAGE_SIZE,
            )
        except (OSError, ValueError, IndexError):
            continue  # A process can exit during the scan.
    return rows


def process_tree(rows, roots):
    children = {}
    for process in rows.values():
        children.setdefault(process.parent, []).append(process.pid)
    members = set(roots)
    pending = list(members)
    while pending:
        for child in children.get(pending.pop(), ()):
            if child not in members:
                members.add(child)
                pending.append(child)
    return members


def resident_vram(proc, members, device):
    clients = {}
    for pid in members:
        path = proc / str(pid)
        try:
            fds = list((path / "fd").iterdir())
        except OSError:
            continue
        for fd in fds:
            try:
                if not os.readlink(fd).startswith("/dev/dri/"):
                    continue
                with (path / "fdinfo" / fd.name).open() as stream:
                    info = dict(line.split(":", 1) for line in stream.read(8192).splitlines() if ":" in line)
                if info["drm-pdev"].strip() != device:
                    continue
                key = info["drm-client-id"].strip()
                amount, unit = (info.get("drm-resident-vram") or info["drm-memory-vram"]).split()
                size = int(amount) * VRAM_UNITS[unit]
            except (OSError, KeyError, ValueError):
                continue
            # Forks and dup() can expose the same DRM client several times.
            clients[key] = max(size, clients.get(key, 0))
    return sum(clients.values()) if clients else None


class UsageSampler:
    def __init__(self, pid, started, gpu, proc=Path("/proc")):
        self.pid = pid
        self.proc = proc
        self.started = self.sampled = started
        self.gpu = gpu
        self.observed = set()
        self.ticks = 0
        self.peak_cores = 0.
        self.peak_rss = 0
        self.peak_vram = None
        self.done = Event()
        self.thread = Thread(target=self.sample_until_exit, daemon=True)
        try:
            self.thread.start()
        except RuntimeError:
            self.thread = None  # The child can still run and return kernel accounting.

    def sample_until_exit(self):
        while not self.done.wait(SAMPLE_SECONDS):
            now = time.monotonic()
            try:
                self.sample(now)
            except OSError:
                # Keep final kernel accounting if /proc is unavailable.
                return

    def sample(self, now):
        rows = process_rows(self.proc)
        # The command starts a fresh session. Follow its ancestry and retain
        # observed children that later reparent or move into another session.
        roots = [p.pid for p in rows.values() if p.session == self.pid or (p.pid, p.start) in self.observed]
        members = process_tree(rows, roots)
        rss = ticks = 0
        for pid in members:
            process = rows[pid]
            key = pid, process.start
            rss += process.rss
            ticks += process.ticks + process.reaped_ticks
            self.observed.add(key)
        self.peak_rss = max(rss, self.peak_rss)
        # Reaping transfers CPU ticks to the parent's counters. Compare tree
        # totals so the same ticks aren't counted again after that transfer.
        delta = max(0, ticks - self.ticks)
        self.ticks = max(ticks, self.ticks)
        self.peak_cores = max(self.peak_cores, delta / TICKS_PER_SECOND / (now - self.sampled))
        self.sampled = now
        if self.gpu and (vram := resident_vram(self.proc, members, self.gpu)) is not None:
            self.peak_vram = max(vram, self.peak_vram or 0)

    def stop(self):
        self.done.set()
        if self.thread is not None:
            self.thread.join()

    def usage(self, ended, rusage):
        wall = ended - self.started
        average = (rusage.ru_utime + rusage.ru_stime) / wall
        return dict(wall_seconds=wall, avg_cores=average, peak_cores=max(average, self.peak_cores),
                    peak_rss=max(self.peak_rss, rusage.ru_maxrss << 10), peak_vram=self.peak_vram)


def recommend(usage, reserved_vram=0):
    def reserve_memory(peak):
        return max(1, math.ceil(peak * 1.15 / MEMORY_STEP)) * MEMORY_STEP

    seconds = max(1, math.ceil(usage["wall_seconds"] * 1.2))
    request = dict(cores=max(1, math.ceil(round(usage["peak_cores"], 1))),
                   mem=reserve_memory(usage["peak_rss"]),
                   estimate=seconds if seconds < 60 else ((seconds + 59) // 60) * 60)
    if usage["peak_vram"]:
        request["vram"] = reserve_memory(usage["peak_vram"])
    elif reserved_vram:
        request["vram"] = reserved_vram
    return request


def accuracy(job):
    usage = job["usage"]
    next_request = recommend(usage)
    overused, overasked = [], []
    for label, key, metric in (("cores", "cores", "peak_cores"), ("memory", "mem", "peak_rss"),
                               ("time", "estimate", "wall_seconds"), ("VRAM", "vram", "peak_vram")):
        reserved = job.get(key, 0)
        measured = round(usage[metric], 1) if key == "cores" else usage[metric]
        if measured is not None and measured > reserved:
            overused.append(label)
        elif key in next_request and reserved > next_request[key]:
            overasked.append(label)
    return overused, overasked
