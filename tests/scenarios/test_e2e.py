"""Process-level scenarios D1 through D7, smoke test and CLI contract."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep
import unittest

from zkcoord.client import Client, server_info
from zkcoord.cluster import Cluster, local_ports
from zkcoord.recipes import Candidate
from zkcoord.testing import eventually


class Processes(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.cl = Cluster(self.work / "nodes")
        self.addCleanup(self.cl.stop)
        self.leader = self.cl.start(**local_ports(3))
        self.follower = self.leader % 3 + 1
        self.addresses = self.cl.addresses()
        self.logs = {}

    def order(self, i):
        return self.addresses[i-1:] + self.addresses[:i-1]

    def client(self, i):
        c = Client(self.order(i), fixed_order=True)
        self.addCleanup(c.abandon)
        return c

    def command(self, i, *args):
        return [sys.executable, "-m", "zkcoord.cli", "-servers", ",".join(self.order(i)),
                "-fixed", "-timeout", "2s", *args]

    def launch(self, i, *args):
        path = self.work / f"cli-{i}.log"
        with path.open("wb") as log:
            proc = subprocess.Popen(self.command(i, *args), stdout=log, stderr=subprocess.STDOUT)
        self.logs[proc] = path
        self.addCleanup(self.kill, proc)
        return proc

    def kill(self, p):
        if p.poll() is None:
            p.kill()
        p.wait(timeout=3)

    def winner(self, procs, text, timeout=10):
        def scan():
            hits = []
            for p in procs:
                output = self.logs[p].read_text()
                self.assertIsNone(p.poll(), output)
                if text in output:
                    hits.append(p)
            self.assertLessEqual(len(hits), 1)
            return hits and hits[0]
        return eventually(scan, timeout, f"waiting for {text}")

    def test_E2ELeaderCrash(self):
        term = server_info(self.addresses[self.leader-1])["term"]
        c = self.client(self.follower)
        c.create("/d1")
        completed, stop = [], Event()

        def write():
            while not stop.is_set():
                c.set_data("/d1", str(len(completed)).encode(), timeout=10)
                completed.append(monotonic())

        with ThreadPoolExecutor(1) as pool:
            job = pool.submit(write)
            try:
                sleep(.5)
                cut = monotonic()
                self.cl.kill(self.leader)
                sleep(2)
            finally:
                stop.set()
            job.result()
        self.assertLess(completed[0], cut)
        self.assertGreater(completed[-1], cut)
        self.assertLess(max(b-a for a, b in zip(completed, completed[1:])), 3)
        self.assertGreater(server_info(self.addresses[self.cl.leader()-1])["term"], term)

    def test_E2EFollowerRestart(self):
        self.cl.kill(self.follower)
        c = self.client(self.leader)
        c.ensure_path("/d2")
        for i in range(200):
            c.create(f"/d2/n{i:03d}")
        self.cl.restart(self.follower)
        self.cl.wait_converged(15)
        self.assertEqual(len(self.client(self.follower).children("/d2")[0]), 200)

    def test_E2ESessionExpiry(self):
        c = self.client(2)
        c.ensure_path("/app")
        holder = self.launch(1, "hold", "/app/w1", "worker one")
        self.winner([holder], "holding /app/w1")
        c.sync()
        kids, _, ch = c.children_w("/app")
        self.assertEqual(kids, ["w1"])
        self.kill(holder)
        self.assertEqual(ch.get(timeout=6)["type"], "children")
        for i in range(1, 4):
            self.assertEqual(self.client(i).children("/app")[0], [])

    def test_E2EReconnect(self):
        c = self.client(1)
        c.ensure_path("/app")
        holder = self.launch(2, "hold", "/app/w1")
        self.winner([holder], "holding /app/w1")
        sid = self.logs[holder].read_text().split("session ")[1].split()[0]
        self.cl.kill(2)
        self.winner([holder], f"session {sid} is connected")
        sleep(4)
        self.assertEqual(c.get("/app/w1")[1]["EphemeralOwner"], int(sid, 16))

    def test_E2ELockHandoff(self):
        procs = [self.launch(i, "lock", "-dir", "/locks/d5", "-id", f"p{i}", "-hold", "0")
                 for i in range(1, 4)]
        first = self.winner(procs, "ACQUIRED")
        self.kill(first)
        procs.remove(first)
        self.winner(procs, "ACQUIRED", 4)
        sleep(1)
        self.assertEqual(sum(self.logs[p].read_text().count("ACQUIRED") for p in procs), 1)

    def test_E2EElection(self):
        procs = {self.launch(i, "elect", "-dir", "/election/d6", "-id", f"cand{i}"): f"cand{i}"
                 for i in range(1, 4)}
        first = self.winner(procs, "is LEADER")
        self.kill(first)
        del procs[first]
        second = self.winner(procs, "is LEADER", 4)
        c = self.client(1)
        c.sync("/election/d6")
        self.assertEqual(Candidate(c, "/election/d6", "observer").leader(), procs[second])

    def test_E2EMajorityLoss(self):
        c = self.client(1)
        c.create("/d7")
        self.cl.kill(1)
        self.cl.kill(2)
        with self.assertRaises(TimeoutError):
            c.set_data("/d7", b"lost", timeout=3)
        eventually(lambda: not server_info(self.addresses[2])["serving"], 2)
        self.cl.restart(1)
        c.set_data("/d7", b"back")
        self.assertEqual(c.get("/d7")[0], b"back")

    def test_E2EStartKillRestart(self):
        c = self.client(1)
        c.create("/a", b"1")
        self.cl.kill(self.leader)
        start = monotonic()
        c.create("/b", b"2", timeout=10)
        self.assertLess(monotonic() - start, 3)
        self.cl.restart(self.leader)
        self.cl.wait_converged(10)
        self.assertEqual(len({(s["last_applied"], s["digest"]) for _, _, s in self.cl.infos()}), 1)

    def test_E2ECLI(self):
        def run(*args, fail=False):
            result = subprocess.run(self.command(1, *args), capture_output=True, text=True, timeout=15)
            self.assertEqual(result.returncode, int(fail), result.stderr)
            return (result.stderr if fail else result.stdout).strip()
        run("create", "/greeting", "hello")
        run("set", "/greeting", "hi there")
        self.assertEqual(run("get", "/greeting"), "hi there")
        run("create", "/greeting/child", "x")
        self.assertEqual(run("ls", "/greeting"), "child")
        self.assertEqual(run("set", "/greeting", "from A", "-v", "1"), "version 2")
        self.assertIn("version conflict", run("set", "/greeting", "from B", "-v", "1", fail=True))
        self.assertEqual(run("get", "/greeting"), "from A")
        info = run("info")
        self.assertEqual(len(info.splitlines()), 3)
        self.assertIn("leader", info)
