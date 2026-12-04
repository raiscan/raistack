"""Shared connectivity samples that pause detached-ticket expiry while offline.

Agents cannot re-run a stopped command while their model APIs are unreachable,
so a detached ticket's lifetime only runs during continuous connectivity. A
waiting launcher refreshes the shared sample in a background thread, never
under the admission gate. Samples are kept per network namespace, so a
sandboxed launcher without network cannot mark the host offline.
"""
import fcntl
import json
import os
from pathlib import Path
import socket
import ssl
import threading
import time

from agent_run_cpu import boot_id, read_state

CACHE_NAME = "network-sample.json"
REFRESH_SECONDS = 30
# An unobserved gap longer than this (no launcher polling, or a suspend)
# counts as unknown connectivity and restarts every ticket's window.
GAP_SECONDS = 180
TIMEOUT = 2.0
TARGETS = ("api.anthropic.com:443", "chatgpt.com:443", "api.openai.com:443")


def now():
    # Unlike CLOCK_MONOTONIC, CLOCK_BOOTTIME advances during suspend, so a
    # suspend shows up as an unobserved gap rather than as no time at all.
    return time.clock_gettime(time.CLOCK_BOOTTIME)


def namespace():
    try:
        return str(os.stat("/proc/self/ns/net").st_ino)
    except OSError:
        return "unknown"


def handshake(target, results):
    host, _, port = target.rpartition(":")
    try:
        context = ssl.create_default_context()
        with socket.create_connection((host, int(port)), timeout=TIMEOUT) as raw:
            with context.wrap_socket(raw, server_hostname=host):
                results.append(True)  # A verified handshake only; no request is sent.
    except (OSError, ValueError):
        pass


def probe(targets, timeout=TIMEOUT):
    """Return True when any target completes a verified TLS handshake in time.

    TLS rather than TCP: a captive portal or proxy accepts TCP connections.
    Name resolution has no timeout of its own, so each attempt runs in a
    daemon thread and a slow one is simply abandoned.
    """
    results = []
    threads = [threading.Thread(target=handshake, args=(target, results), daemon=True)
               for target in targets]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + timeout
    while not results and any(thread.is_alive() for thread in threads):
        if time.monotonic() >= deadline:
            break
        time.sleep(.02)
    return bool(results)


def entry(root, at=None):
    """Return this namespace's latest sample, or None when missing or stale."""
    at = now() if at is None else at
    sample = read_state(Path(root), CACHE_NAME).get(namespace())
    if (not isinstance(sample, dict) or sample.get("boot") != boot_id()
            or type(sample.get("checked")) not in (int, float)
            or not 0 <= at - sample["checked"] <= GAP_SECONDS):
        return None
    return sample


def advance(previous, online, at):
    """Fold one observation into the sample for a namespace."""
    since = None
    if online:
        continuous = (previous is not None and previous.get("online") is True
                      and type(previous.get("since")) in (int, float))
        since = previous["since"] if continuous else at
    return dict(boot=boot_id(), checked=at, online=online, since=since)


def record(root, online, at=None):
    at = now() if at is None else at
    previous = entry(root, at)
    state = {name: sample for name, sample in read_state(Path(root), CACHE_NAME).items()
             if isinstance(sample, dict) and sample.get("boot") == boot_id()}
    state[namespace()] = advance(previous, online, at)
    staging = Path(root) / f"{CACHE_NAME}.{os.getpid()}.tmp"
    fd = os.open(staging, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(state, stream)
    staging.replace(Path(root) / CACHE_NAME)


def due(root):
    sample = entry(root)
    return sample is None or now() - sample["checked"] >= REFRESH_SECONDS


_probing = threading.Lock()


def refresh(root, targets, enabled=True):
    """Start a background refresh when the sample is due; never block.

    One launcher at a time probes, by a non-blocking lock shared across
    processes, so a crowded queue does not multiply the handshakes.
    """
    if not due(root) or not _probing.acquire(blocking=False):
        return

    def run():
        try:
            with open(Path(root) / "network.lock", "a") as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return
                if due(root):
                    record(root, probe(targets) if enabled else True)
        except OSError:
            pass  # A disposable cache must not disturb admission.
        finally:
            _probing.release()

    threading.Thread(target=run, daemon=True).start()


def expired(ticket_detached, lifetime, sample, at):
    """A ticket expires after `lifetime` of continuous, observed connectivity
    since it detached or the last outage or unobserved gap ended."""
    if sample is None or sample.get("online") is not True:
        return False
    return at - max(ticket_detached, sample["since"]) >= lifetime
