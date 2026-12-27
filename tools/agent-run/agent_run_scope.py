"""Enter a low-weight user scope, then exec in the original child session."""

import os
from pathlib import Path
import signal
import subprocess
import sys
import time


def unit(job):
    return f"agent-run-{job['id']}.scope"


def scope_path(name):
    uid = os.getuid()
    return Path(f"/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice") / name


def quiet(*args):
    try:
        return subprocess.run(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, timeout=2).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def own_unit():
    """The innermost scope or service we were started in, if the user manager knows it."""
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if line.startswith("0::"):
            _, manager, path = line.partition(f"/user@{os.getuid()}.service/")
            units = [part for part in path.split("/") if part.endswith((".scope", ".service"))]
            return units[-1] if manager and units else None
    return None


def start(name, weight):
    # The same scope as systemd-run --user --scope, with this PID as its
    # member. The agent's own unit takes it along when it is stopped, as it
    # does with the jobs that stay inside.
    properties = [("PIDs", "au", "1", str(os.getpid())), ("Slice", "s", "app.slice"),
                  ("CPUWeight", "t", weight), ("IOWeight", "t", "1"),
                  ("CollectMode", "s", "inactive-or-failed")]
    if agent := own_unit():
        properties += [("BindsTo", "as", "1", agent), ("After", "as", "1", agent)]
    return quiet("busctl", "--user", "call", "org.freedesktop.systemd1", "/org/freedesktop/systemd1",
                 "org.freedesktop.systemd1.Manager", "StartTransientUnit", "ssa(sv)a(sa(sv))",
                 name, "fail", str(len(properties)), *(word for entry in properties for word in entry), "0")


def enter(name):
    try:  # Should memory run out in spite of the queue, this job goes first.
        Path("/proc/self/oom_score_adj").write_text("500")
    except OSError:
        pass
    # Weight 0 is "idle" (systemd 252 and later), which gives way at once.
    # Only the setup can fail or time out. The command is exec'd exactly
    # once, with its original argv and lease.
    if start(name, "0") or start(name, "1"):
        # StartTransientUnit queues the move asynchronously.
        try:
            for _ in range(50):
                if any(line.endswith("/" + name) for line in Path("/proc/self/cgroup").read_text().splitlines()):
                    group = scope_path(name)
                    if (group / "cpu.weight").exists() and (group / "io.weight").exists():
                        return
                    break
                time.sleep(.01)
        except OSError:
            pass
    print("agent-run: weighted background scope unavailable, using nice and best-effort idle I/O",
          file=sys.stderr, flush=True)
    os.setpriority(os.PRIO_PROCESS, 0, 19)
    quiet("ionice", "-c", "3", "-p", str(os.getpid()))


if __name__ == "__main__":
    enter(sys.argv[1])
    # Match Popen's restore_signals after this Python interpreter ignored them.
    for signum in (signal.SIGPIPE, signal.SIGXFSZ):
        signal.signal(signum, signal.SIG_DFL)
    try:
        os.execvp(sys.argv[2], sys.argv[2:])
    except OSError as error:
        print(f"agent-run: {error}", file=sys.stderr)
        sys.exit(127 if isinstance(error, FileNotFoundError) else 126)
