"""Shared, short-window Linux CPU samples for the admission queue."""

from dataclasses import dataclass
from functools import lru_cache
import json
import os
from pathlib import Path
import stat
import time

WINDOW = 1.0
MAX_WINDOW = 2.5
CACHE_NAME = "cpu-sample.json"


@dataclass(frozen=True)
class Anchor:
    time: float
    boot: str
    cpus: tuple
    ticks: tuple


@dataclass(frozen=True)
class CpuReading:
    source: str
    busy: float = 0
    window: float = 0
    settling: bool = False


@lru_cache(maxsize=1)
def boot_id():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def read_anchor():
    cpus, counters = [], []
    try:
        with open("/proc/stat") as stream:
            stream.readline()  # The aggregate also includes offline CPUs.
            for line in stream:
                name, *fields = line.split()
                if not name.startswith("cpu") or not name[3:].isdigit():
                    break
                cpus.append(int(name[3:]))
                counters.append(tuple(map(int, fields[:8])))
        if cpus and all(len(row) == 8 for row in counters):
            return Anchor(time.clock_gettime(time.CLOCK_BOOTTIME), boot_id(),
                          tuple(cpus), tuple(map(sum, zip(*counters))))
    except (OSError, ValueError):
        pass
    return None


def read_state(root, name=CACHE_NAME):
    try:
        fd = os.open(root / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return {}
            data = stream.read(65537)
        if len(data) <= 65536:
            value = json.loads(data)
            if isinstance(value, dict):
                return value
    except (OSError, ValueError, RecursionError):
        pass
    return {}


def write_state(root, state):
    # All writers already hold the queue's admission gate.
    staging = root / (CACHE_NAME + ".tmp")
    staging.unlink(missing_ok=True)
    fd = os.open(staging, os.O_WRONLY | os.O_EXCL | os.O_CREAT, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(state, stream)
    staging.replace(root / CACHE_NAME)


def compatible(raw, anchor):
    if not isinstance(raw, list) or len(raw) != 2:
        return False
    timestamp, ticks = raw
    return (type(timestamp) in (int, float) and anchor.time - MAX_WINDOW <= timestamp <= anchor.time
            and isinstance(ticks, list) and len(ticks) == 8
            and all(type(tick) is int and 0 <= tick <= now for tick, now in zip(ticks, anchor.ticks)))


def measure_cpu(root, running, *, write=False, cores=None):
    anchor = read_anchor()
    fallback = CpuReading("load average fallback")
    if anchor is None or (cores is not None and len(anchor.cpus) != cores):
        return fallback
    state = read_state(root)
    if state.get("boot") != anchor.boot or state.get("cpus") != list(anchor.cpus):
        state = {}
    current, previous = (state.get(key) for key in ("current", "previous"))
    current = current if compatible(current, anchor) else None
    previous = previous if compatible(previous, anchor) else None
    drained = state.get("running") is True and not running
    idle = anchor.time if drained else state.get("idle_since")
    settling = (not running and type(idle) in (int, float) and anchor.time - WINDOW < idle <= anchor.time)
    rotate = current is None or drained or anchor.time - current[0] >= WINDOW
    if write and (rotate or state.get("running") is not running):
        try:
            write_state(root, dict(boot=anchor.boot, cpus=anchor.cpus,
                                   current=(anchor.time, anchor.ticks) if rotate else current,
                                   previous=current if rotate else previous,
                                   running=running, idle_since=idle if settling else None))
        except OSError:
            return fallback

    for point in (current, previous):
        if point is None or anchor.time - point[0] < WINDOW:
            continue
        delta = [now - old for old, now in zip(point[1], anchor.ticks)]
        total = sum(delta)
        if total:
            busy = len(anchor.cpus) * (total - delta[3] - delta[4]) / total
            return CpuReading("short window", busy, anchor.time - point[0], settling)
        return fallback
    return CpuReading("sampling", settling=settling)


def mark_running(root):
    state = read_state(root)
    if state and state.get("running") is not True:
        state.update(running=True, idle_since=None)
        try:
            write_state(root, state)
        except OSError:
            pass  # A disposable cache must not make an admitted job fail.
