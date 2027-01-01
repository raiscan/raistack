"""Stop agent GPU jobs that skipped the queue when the graphics card is nearly full.

A full card stalls the whole desktop. Queued jobs, desktop apps and work the
user started are never candidates: only a job that an agent's shell started
outside agent-run, and that itself holds a large share of VRAM, can be
stopped. Without --enforce the guard only reports what it would stop.
"""
import argparse
import os
from pathlib import Path
import signal
import subprocess
import time

from agent_run import GIB, display_memory, gpu_resources
from agent_run_bypass import Scanner, argv, tags, thread_title
from agent_run_usage import process_rows, process_tree, resident_vram

PROC = Path("/proc")
MIN_FREE = 2 * GIB  # Act below this much free VRAM.
MIN_HELD = 2 * GIB  # Only ever stop a job holding at least this much.
SAMPLES = 3  # Consecutive one-second samples below MIN_FREE before acting.
GRACE_SECONDS = 5


def unqueued_jobs(rows, scanner):
    """Jobs started by an agent's shell with no agent-run launcher above them."""
    return {job for pid in rows if (job := scanner.job(rows, pid)) is not None}


def unqueued_members(rows, pid, proc=PROC):
    """The job's processes, without any queued work it launched through agent-run."""
    members = process_tree(rows, [pid])
    launchers = [member for member in members
                 if any(Path(arg).name in ("agent-run", "agent_run.py") for arg in argv(proc, member)[:2])]
    return members - process_tree(rows, launchers)


def largest(rows, jobs, device, proc=PROC, measure=resident_vram):
    sizes = [(measure(proc, unqueued_members(rows, pid, proc), device) or 0, pid, start) for pid, start in jobs]
    return max(sizes, default=(0, None, None))


def alive(proc, members):
    """The members still running as the same process, not a reused pid."""
    rows = process_rows(proc)
    return [pid for pid, start in members if pid in rows and rows[pid].start == start]


def stop(members, proc=PROC, grace=GRACE_SECONDS, kill=os.kill, sleep=time.sleep):
    for signum, wait in ((signal.SIGTERM, grace), (signal.SIGKILL, 0)):
        for pid in alive(proc, members):
            try:
                kill(pid, signum)
            except ProcessLookupError:
                pass
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline and alive(proc, members):
            sleep(.1)


class Guard:
    def __init__(self, scanner, enforce=False, min_free=MIN_FREE, min_held=MIN_HELD, samples=SAMPLES,
                 gpu=gpu_resources, rows=lambda: process_rows(PROC), measure=resident_vram, halt=stop):
        self.scanner, self.enforce = scanner, enforce
        self.min_free, self.min_held, self.samples = min_free, min_held, samples
        self.gpu, self.rows, self.measure, self.halt = gpu, rows, measure, halt
        self.low, self.reported = 0, set()

    def step(self):
        """Take one sample. Return the job acted on as (pid, VRAM held), or None."""
        device, total, used = self.gpu()
        self.low = self.low + 1 if total - used < self.min_free else 0
        if self.low < self.samples:
            return None
        rows = self.rows()
        held, pid, start = largest(rows, unqueued_jobs(rows, self.scanner), device, measure=self.measure)
        if held < self.min_held or (not self.enforce and (pid, start) in self.reported):
            return None
        self.reported.add((pid, start))
        members = [(member, rows[member].start) for member in unqueued_members(rows, pid) if member in rows]
        report(pid, held, total - used, self.enforce)
        if self.enforce:
            self.halt(members)
        self.low = 0  # Let the card settle before choosing another job.
        return pid, held


def report(pid, held, free, enforce):
    thread = tags(PROC, pid).get("T3CODE_THREAD_ID")
    agent = (thread and (thread_title(thread) or thread)) or "unknown agent"
    command = Path((argv(PROC, pid) or ["?"])[0]).name
    text = (f"{'Stopped' if enforce else 'Would stop'} {command} (pid {pid}) from {agent}: it held "
            f"{display_memory(held)} VRAM outside agent-run with {display_memory(free)} free")
    print(text, flush=True)
    try:
        subprocess.run(["notify-send", "-a", "agent-run", "Graphics memory nearly full", text],
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=2)
    except (OSError, subprocess.TimeoutExpired):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--enforce", action="store_true", help="stop the job instead of only reporting it")
    parser.add_argument("--list", action="store_true", help="show current candidates and exit")
    args = parser.parse_args()
    scanner = Scanner.__new__(Scanner)  # Only its ancestry rules are needed, not its log.
    scanner.proc = PROC
    if gpu_resources() is None:
        raise SystemExit("No GPU with readable amdgpu VRAM counters was found")
    if args.list:
        device, total, used = gpu_resources()
        rows = process_rows(PROC)
        print(f"{display_memory(total - used)} VRAM free of {display_memory(total)}")
        for pid, _ in unqueued_jobs(rows, scanner):
            held = resident_vram(PROC, unqueued_members(rows, pid), device) or 0
            print(f"{pid}  {display_memory(held)}  {Path(argv(PROC, pid)[0]).name if argv(PROC, pid) else '?'}")
        return
    guard = Guard(scanner, enforce=args.enforce)
    while True:
        guard.step()
        time.sleep(1)


if __name__ == "__main__":
    main()
