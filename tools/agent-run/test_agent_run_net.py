import json
import os
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import agent_run_net as network
from agent_run_net import GAP_SECONDS, advance, entry, expired, record

LIFETIME = 1200


class TicketClockTests(unittest.TestCase):
    """Drive the sample with explicit boot-clock times; no network is used."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def observe(self, start, stop, online, step=30):
        at = start
        while at < stop:
            record(self.root, online, at)
            at += step
        return at

    def left(self, detached, at):
        return expired(detached, LIFETIME, entry(self.root, at), at)

    def test_ticket_survives_long_outage_and_expires_a_full_window_after_return(self):
        self.observe(0, 300, True)
        back = self.observe(300, 300 + 4 * 3600, False)
        self.assertFalse(self.left(100, back - 30))
        end = self.observe(back, back + LIFETIME, True)
        self.assertFalse(self.left(100, back + LIFETIME - 1))
        record(self.root, True, end)
        self.assertTrue(self.left(100, back + LIFETIME))

    def test_flapping_network_restarts_the_window_each_time(self):
        at = 0
        for _ in range(8):
            at = self.observe(at, at + 900, True)
            self.assertFalse(self.left(0, at - 30))
            at = self.observe(at, at + 60, False)
        start = at
        at = self.observe(at, at + LIFETIME + 30, True)
        self.assertTrue(self.left(0, start + LIFETIME))

    def test_unobserved_gap_or_suspend_counts_as_unknown_and_resets(self):
        self.observe(0, 1000, True)
        # Nobody polled (or the machine slept) for longer than the gap allowance.
        resume = 1000 + GAP_SECONDS + 1
        self.assertIsNone(entry(self.root, resume))
        self.assertFalse(self.left(0, resume))  # Unknown never expires a ticket.
        record(self.root, True, resume)
        self.assertEqual(entry(self.root, resume)["since"], resume)
        self.assertFalse(self.left(0, resume + LIFETIME - 1))
        self.observe(resume + 30, resume + LIFETIME + 30, True)
        self.assertTrue(self.left(0, resume + LIFETIME))

    def test_short_gap_keeps_the_streak(self):
        last = self.observe(0, 600, True) - 30
        record(self.root, True, last + GAP_SECONDS - 10)
        self.assertEqual(entry(self.root, last + GAP_SECONDS)["since"], 0)

    def test_samples_are_per_network_namespace_and_owner_only(self):
        record(self.root, True, 10)
        with patch("agent_run_net.namespace", return_value="sandbox"):
            record(self.root, False, 11)
            self.assertFalse(entry(self.root, 12)["online"])
        self.assertTrue(entry(self.root, 12)["online"])
        path = self.root / network.CACHE_NAME
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(len(json.loads(path.read_text())), 2)

    def test_previous_boot_samples_are_ignored(self):
        record(self.root, True, 10)
        with patch("agent_run_net.boot_id", return_value="next boot"):
            self.assertIsNone(entry(self.root, 20))
            self.assertEqual(advance(None, True, 20)["since"], 20)


class ProbeTests(unittest.TestCase):
    """Probe failure modes against local sockets only."""

    def server(self, reply):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        self.addCleanup(listener.close)

        def serve():
            try:
                while True:
                    client, _ = listener.accept()
                    if reply:
                        client.recv(4096)
                        client.sendall(reply)
                        client.close()
                    else:
                        self.addCleanup(client.close)  # Accept, then say nothing.
            except OSError:
                pass

        threading.Thread(target=serve, daemon=True).start()
        return f"localhost:{listener.getsockname()[1]}"

    def test_plain_tcp_portal_is_offline(self):
        portal = self.server(b"HTTP/1.1 302 Found\r\nLocation: http://portal/\r\n\r\n")
        self.assertFalse(network.probe([portal]))

    def test_silent_endpoint_is_bounded_by_timeout(self):
        silent = self.server(None)
        started = time.monotonic()
        self.assertFalse(network.probe([silent], timeout=.3))
        self.assertLess(time.monotonic() - started, 1)

    def test_refresh_never_blocks_the_caller(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or "/var/tmp")
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        release = threading.Event()

        def slow(targets):
            release.wait(5)
            return True

        with patch("agent_run_net.probe", slow):
            started = time.monotonic()
            network.refresh(root, ["example.invalid:443"])
            network.refresh(root, ["example.invalid:443"])
            self.assertLess(time.monotonic() - started, .1)
            self.assertIsNone(entry(root))
            release.set()
            deadline = time.monotonic() + 5
            while entry(root) is None and time.monotonic() < deadline:
                time.sleep(.02)
        self.assertTrue(entry(root)["online"])


if __name__ == "__main__":
    unittest.main()
