import os
import queue
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from zkcoord.client import Client, CoordinationError, EPHEMERAL, SEQUENTIAL, server_info
from zkcoord.cluster import Cluster, local_ports
from zkcoord.recipes import Candidate, Mutex


class ClusterTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cluster = Cluster(tmp.name)
        self.addCleanup(self.cluster.stop)
        self.leader = self.cluster.start(**local_ports(3))
        self.addresses = self.cluster.addresses()

    def client(self, first=1, expiry=5):
        addrs = self.addresses[first-1:] + self.addresses[:first-1]
        client = Client(addrs, fixed_order=True, session_timeout=expiry)
        self.addCleanup(client.abandon)
        return client

    def eventually(self, fn, timeout=7):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if fn():
                return
            time.sleep(.04)
        self.fail("condition did not become true")

    def test_data_versions_watches_and_binary_limit(self):
        a, b = self.client(), self.client(2)
        a.create("/parent")
        b.sync()
        _, _, children = b.children_w("/parent")
        exists, _, created = b.exists_w("/parent/item")
        self.assertFalse(exists)
        a.create("/parent/item", b"\x00\xff")
        self.assertEqual(created.get(timeout=2)["type"], "created")
        self.assertEqual(children.get(timeout=2)["type"], "children")
        data, stat, changed = b.get_w("/parent/item")
        self.assertEqual((data, stat["Version"]), (b"\x00\xff", 0))
        with self.assertRaisesRegex(CoordinationError, "version conflict"):
            a.set_data("/parent/item", b"wrong", 1)
        self.assertEqual(a.set_data("/parent/item", b"y", 0)["Version"], 1)
        self.assertEqual(changed.get(timeout=2)["type"], "changed")
        a.set_data("/parent/item", b"z")
        with self.assertRaises(queue.Empty):
            changed.get(timeout=.15)
        first = a.create("/parent/n-", mode=SEQUENTIAL)
        a.delete(first)
        second = a.create("/parent/n-", mode=SEQUENTIAL)
        self.assertGreater(int(second[-10:]), int(first[-10:]))
        a.create("/big", b"x" * (1 << 20))
        self.assertEqual(len(a.get("/big")[0]), (1 << 20))
        with self.assertRaisesRegex(CoordinationError, "bad arguments"):
            a.create("/too-large", b"x" * ((1 << 20) + 1))
        with self.assertRaisesRegex(CoordinationError, "bad arguments"):
            a.create("/parent/../bad")

    def test_same_session_failover_watch_restore_and_restart(self):
        a = self.client(self.leader)
        b = self.client(self.leader % 3 + 1)
        a.create("/keep", b"persistent")
        a.create("/live", mode=EPHEMERAL)
        sid = a.session_id
        _, _, watcher = a.get_w("/keep")
        a.freeze(1.1)
        self.cluster.kill(self.leader)
        replacement = self.cluster.leader()
        self.assertNotEqual(replacement, self.leader)
        b.set_data("/keep", b"updated")
        event = watcher.get(timeout=5)
        self.assertEqual((event["type"], event["path"]), ("changed", "/keep"))
        self.assertEqual(a.session_id, sid)
        self.assertEqual(a.get("/keep")[0], b"updated")
        self.assertEqual(a.get("/live")[1]["EphemeralOwner"], sid)
        self.cluster.restart(self.leader)
        self.eventually(lambda: len({server_info(a)["digest"] for a in self.addresses}) == 1
                        if all(x[2] for x in self.cluster.infos()) else False)
        a.abandon()
        b.abandon()
        config = self.cluster.load()
        self.cluster.stop()
        self.cluster.start(base_client=config["base_client"], base_peer=config["base_peer"])
        new = self.client()
        new.sync()
        self.assertEqual(new.get("/keep")[0], b"updated")

    def test_expiry_and_lock_and_election_handoff(self):
        a, b, b2 = self.client(expiry=2), self.client(2), self.client(3)
        a.create("/short-lived", mode=EPHEMERAL)
        a_lock = Mutex(a, "/locks/demo")
        a_lock.lock(timeout=4)
        old = a_lock.token()
        second = Mutex(b, "/locks/demo")
        third = Mutex(b2, "/locks/demo")
        done = queue.Queue()
        def wait(lock, name):
            try:
                lock.lock(timeout=9)
                done.put((name, lock.token()))
            except Exception as exc:
                done.put(exc)
        for i, (name, lock) in enumerate((("b", second), ("c", third)), 2):
            threading.Thread(target=wait, args=(lock, name), daemon=True).start()
            def queued():
                b.sync()
                return len(b.children("/locks/demo")[0]) == i
            self.eventually(queued)
        a.abandon()
        name, token = done.get(timeout=6)
        self.assertEqual(name, "b")
        self.assertGreater(token, old)
        self.assertFalse(b.exists("/short-lived")[0])
        self.assertTrue(a_lock.lost.wait(1))
        with self.assertRaises(queue.Empty):
            done.get(timeout=.1)
        second.unlock()
        self.assertEqual(done.get(timeout=4)[0], "c")
        third.unlock()
        first = Candidate(b, "/election/demo", "B")
        next_ = Candidate(b2, "/election/demo", "C")
        first.campaign(3)
        b2.sync()
        self.assertEqual(next_.leader(), "B")
        first.resign()
        next_.campaign(3)
        self.assertEqual(next_.leader(), "C")
        next_.resign()
        with self.assertRaisesRegex(CoordinationError, "node does not exist"):
            next_.leader()

    def test_retry_same_sequence_and_majority_recovery(self):
        a = self.client()
        def create_same(seq):
            with a.lock:
                return a._round(dict(op="create", path="/once-", data="", mode=SEQUENTIAL, seq=seq),
                                time.monotonic() + 4)
        first = create_same(1)
        # Same session + sequence is a retry, not a second sequential child.
        self.assertEqual(first["path"], create_same(1)["path"])
        a.seq = 1
        stopped = [i for i in (1, 2, 3) if i != self.leader]
        for i in stopped:
            self.cluster.kill(i)
        self.eventually(lambda: not server_info(self.addresses[self.leader - 1])["serving"])
        with self.assertRaises(TimeoutError):
            a.create("/no-quorum", timeout=.35)
        self.assertFalse(a.expired.is_set())
        self.cluster.restart(stopped[0])
        self.cluster.leader()
        a.sync()
        self.assertFalse(a.exists("/no-quorum")[0])
        self.assertEqual(a.create("/recovered"), "/recovered")

    def test_restart_running_and_catch_up_before_first_read(self):
        c = self.client(self.leader)
        follower = self.leader % 3 + 1
        c.create("/many")
        pid = self.cluster.load()["nodes"][follower-1]["pid"]
        self.cluster.restart(follower)
        self.assertNotEqual(self.cluster.load()["nodes"][follower-1]["pid"], pid)
        self.cluster.wait_converged()
        self.cluster.kill(follower)
        for _ in range(300):
            c.create("/many/n-", mode=SEQUENTIAL)
        self.cluster.restart(follower)
        with Client([self.addresses[follower-1]]) as fresh:
            self.assertEqual(len(fresh.children("/many")[0]), 300)
        self.cluster.wait_converged()

    def test_restart_reports_bind_failure(self):
        follower = self.leader % 3 + 1
        self.cluster.kill(follower)
        with socket.socket() as held:
            held.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            held.bind(("127.0.0.1", self.cluster.load()["base_peer"] + follower))
            held.listen()
            with self.assertRaisesRegex(RuntimeError, "failed to restart"):
                self.cluster.restart(follower)
        self.cluster.restart(follower)
        self.cluster.wait_converged()

    def test_paused_leader_rejoins_after_new_writes(self):
        c = self.client(self.leader % 3 + 1)
        c.create("/paused", b"before")
        pid = self.cluster.load()["nodes"][self.leader-1]["pid"]
        os.kill(pid, signal.SIGSTOP)
        try:
            self.assertNotEqual(self.cluster.leader(), self.leader)
            c.set_data("/paused", b"after", timeout=6)
        finally:
            os.kill(pid, signal.SIGCONT)
        self.cluster.wait_converged()
        with Client([self.addresses[self.leader-1]]) as fresh:
            self.assertEqual(fresh.get("/paused")[0], b"after")

    def test_cli(self):
        def cli(*args):
            return subprocess.run([sys.executable, "-m", "zkcoord.cli", "-servers",
                                   ",".join(self.addresses), *args], capture_output=True, text=True, timeout=10)
        self.assertEqual(cli("create", "/greeting", "hello").stdout.strip(), "/greeting")
        self.assertEqual(cli("get", "/greeting").stdout.strip(), "hello")
        self.assertEqual(cli("set", "/greeting", "world", "-v", "0").stdout.strip(), "version 1")
        self.assertIn("version conflict", cli("set", "/greeting", "bad", "-v", "0").stderr)
        self.assertEqual(cli("ls", "/").stdout.splitlines(), ["greeting"])
        self.assertEqual(len(cli("info").stdout.splitlines()), 3)
        self.assertEqual(cli("set", "/greeting", "-v", "1", "v2").stdout.strip(), "version 2")
        self.assertEqual(cli("set", "-v", "2", "/greeting", "--", "-flag").returncode, 0)
        self.assertEqual(cli("get", "/greeting").stdout.strip(), "-flag")
        self.assertEqual(cli("set", "/greeting", "stale", "-v", "0").stderr.strip(),
                         "zkcli: zk: version conflict")
        self.assertIn("RELEASED", cli("lock", "-hold", "1ms").stdout)

