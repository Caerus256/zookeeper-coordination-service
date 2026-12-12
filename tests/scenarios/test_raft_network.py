"""Raft election, replication and crash schedules on real TCP and private WALs."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
from threading import Event, Lock, enumerate as threads
from time import monotonic, sleep
import unittest

from zkcoord.cluster import unused_base
from zkcoord.raft import Raft, RaftUnavailable
from zkcoord.testing import eventually


class Network:
    """Inject faults on either side of the real RPC handler, keeping durable disks."""

    def __init__(self, n, unreliable=False):
        self.ids = range(1, n+1)
        self.rng = Random(17)
        self.unreliable = unreliable
        self.reorder = False
        self.append_count = self.delayed = self.dropped = 0
        self.nodes, self.leaders, self.history, self.logs = {}, {}, {}, {}
        self.violations = []
        self.lock = Lock()
        self.up = set(self.ids)
        self.group = {}
        base = unused_base(n)
        self.addresses = {i: ("127.0.0.1", base+i) for i in self.ids}
        self.tmp = TemporaryDirectory()
        try:
            for i in self.ids:
                self.boot(i)
        except BaseException:
            self.close()
            raise

    def linked(self, i, j):
        return i in self.up and j in self.up and self.group.get(i) == self.group.get(j)

    def boot(self, i):
        self.crash(i)
        log = self.logs[i] = []

        def apply(ix, cmd):
            with self.lock:
                expected = self.history.setdefault(ix, cmd)
                if ix != len(log)+1 or expected != cmd:
                    self.violations.append((i, ix, cmd, expected))
                log.append(cmd)

        peers = {j: a for j, a in self.addresses.items() if j != i}
        node = Raft(i, peers, Path(self.tmp.name)/str(i), apply, listen=self.addresses[i],
                    peer_filter=lambda j: self.linked(i, j))
        receive, lead = node._receive, node._lead

        def elected():
            lead()
            with self.lock:
                if self.leaders.setdefault(node._term, i) != i:
                    self.violations.append(("two leaders", node._term, self.leaders[node._term], i))

        def deliver(req):
            if req["op"] == "append":
                with self.lock:
                    self.append_count += 1
            if self.unreliable:
                node._halt.wait(self.rng.randrange(27) / 1000)
                if self.rng.randrange(10) == 0:
                    self.dropped += 1
                    return None
            result = receive(req)
            if not self.linked(i, req["id"]) or (self.unreliable and self.rng.randrange(10) == 0):
                self.dropped += 1
                return None
            if self.reorder and self.rng.randrange(3) == 0:
                self.delayed += 1
                node._halt.wait(.2 + self.rng.random()*2)
            return result

        node._receive = deliver
        node._lead = elected
        self.nodes[i] = node
        self.up.add(i)
        node.start()

    def crash(self, i):
        self.up.discard(i)
        if node := self.nodes.pop(i, None):
            node.close()

    def heal(self):
        self.group.clear()
        for i in self.ids:
            if i not in self.nodes:
                self.boot(i)
            self.up.add(i)

    def close(self):
        for i in self.ids:
            self.crash(i)
        self.tmp.cleanup()
        if self.violations:
            raise AssertionError(self.violations[:5])

    def leaders_up(self):
        return [i for i, n in self.nodes.copy().items() if i in self.up and n.info()["role"] == "leader"]

    def leader(self):
        def unique():
            ids = self.leaders_up()
            return ids[0] if len(ids) == 1 and self.nodes[ids[0]].info()["serving"] else None
        return eventually(unique, 6, "waiting for a unique serving leader")

    def count(self, ix, data):
        with self.lock:
            return sum(len(self.logs[i]) >= ix and self.logs[i][ix-1] == data for i in self.nodes)

    def one(self, value, count):
        data = {"v": value}
        end = monotonic()+10
        while monotonic() < end:
            for i in self.leaders_up():
                try:
                    ix = self.nodes[i].propose(data, timeout=2)
                except RaftUnavailable:
                    continue
                until = min(end, monotonic()+2)
                while monotonic() < until:
                    if self.count(ix, data) >= count:
                        return ix
                    sleep(.002)
            sleep(.01)
        raise AssertionError(f"no agreement on {value} at {count} nodes")

    def try_all(self, value):
        for i, node in self.nodes.copy().items():
            if i in self.up:
                try:
                    node.submit({"v": value})
                except RaftUnavailable:
                    pass


class NetworkCases(unittest.TestCase):
    def network(self, n=3, unreliable=False):
        net = Network(n, unreliable)
        self.addCleanup(net.close)
        return net

    def test_InitialElection3(self):
        c = self.network()
        leader = c.leader()
        term = c.nodes[leader].info()["term"]
        self.assertGreaterEqual(term, 1)
        sleep(1)
        self.assertEqual({n.info()["term"] for n in c.nodes.values()}, {term})
        self.assertEqual(c.leader(), leader)

    def test_ReElection(self):
        c = self.network()
        old = c.leader()
        c.up.remove(old)
        self.assertNotEqual(c.leader(), old)
        c.up.add(old)
        leader = c.leader()
        other = leader % 3 + 1
        c.up.difference_update((leader, other))
        sleep(1)
        self.assertEqual(c.leaders_up(), [])
        c.up.add(other)
        c.leader()
        c.up.add(leader)
        c.leader()

    def test_ManyElections5(self):
        c = self.network(5)
        c.leader()
        for _ in range(10):
            cut = c.rng.sample(c.ids, 2)
            c.up.difference_update(cut)
            self.assertNotIn(c.leader(), cut)
            c.up.update(cut)
        c.leader()

    def test_LeaderStepsDownWithoutQuorum(self):
        c = self.network()
        old = c.leader()
        c.up.remove(old)
        node = c.nodes[old]
        eventually(lambda: node.info()["role"] != "leader" and not node.info()["quorum_active"], 1)

    def test_StopLeavesNoThreads(self):
        before = set(threads())
        c = self.network(unreliable=True)
        c.leader()
        c.close()
        eventually(lambda: not set(threads()).difference(before), 1, "leaked Raft threads")

    def test_EvenSplit4(self):
        c = self.network(4)
        c.leader()
        c.group = {1: 1, 2: 1, 3: 2, 4: 2}
        sleep(1.2)
        self.assertFalse(c.leaders_up())
        c.heal()
        c.leader()

    def test_BasicAgree(self):
        c = self.network()
        ix = [c.one(f"cmd {i}", 3) for i in range(3)]
        self.assertTrue(0 < ix[0] < ix[1] < ix[2])

    def test_FollowerFailure(self):
        c = self.network()
        c.one("a", 3)
        leader = c.leader()
        c.up.remove(leader % 3+1)
        c.one("b", 2)
        c.one("c", 2)
        c.up = {leader}
        ix, _ = c.nodes[leader].submit({"v": "d"})
        sleep(1)
        self.assertNotIn(ix, c.history)

    def test_LeaderFailure(self):
        c = self.network()
        c.one("a", 3)
        old = c.leader()
        c.up.remove(old)
        c.nodes[old].submit({"v": "lost"})
        c.one("b", 2)
        c.heal()
        c.one("c", 3)
        self.assertNotIn({"v": "lost"}, c.history.values())

    def test_Rejoin(self):
        c = self.network()
        c.one("101", 3)
        old = c.leader()
        c.up.remove(old)
        for v in ("102", "103", "104"):
            c.nodes[old].submit({"v": v})
        c.one("103b", 2)
        other = c.leader()
        c.up.remove(other)
        c.up.add(old)
        c.one("104b", 2)
        c.heal()
        c.one("105", 3)
        for v in ("102", "103", "104"):
            self.assertNotIn({"v": v}, c.history.values())

    def test_Backup(self):
        c = self.network(5)
        c.one("start", 5)
        first = c.leader()
        pair = {first, first % 5+1}
        others = set(c.ids) - pair
        c.up = pair.copy()
        for i in range(50):
            c.nodes[first].submit({"v": f"lost1 {i}"})
        sleep(.25)
        c.up = others.copy()
        for i in range(50):
            c.one(f"good1 {i}", 3)
        second = c.leader()
        gone = min(others - {second})
        c.up.remove(gone)
        for i in range(50):
            c.nodes[second].submit({"v": f"lost2 {i}"})
        sleep(.25)
        c.up = pair | {gone}
        for i in range(50):
            c.one(f"good2 {i}", 3)
        c.heal()
        c.one("end", 5)
        self.assertFalse(any(cmd and cmd["v"].startswith("lost") for cmd in c.history.values()))

    def test_ConcurrentProposals(self):
        c = self.network()
        c.one("start", 3)
        leader = c.nodes[c.leader()]

        def worker(g):
            rows = []
            for i in range(10):
                cmd = {"v": f"g{g}-{i}"}
                rows.append((leader.submit(cmd)[0], cmd))
            return rows

        with ThreadPoolExecutor(5) as pool:
            rows = [r for batch in pool.map(worker, range(5)) for r in batch]
        self.assertEqual(len(dict(rows)), 50)
        eventually(lambda: all(c.count(ix, cmd) == 3 for ix, cmd in rows), 3)

    def test_RPCCount(self):
        c = self.network()
        c.one("warm up", 3)
        before = c.append_count
        for i in range(10):
            c.one(f"cmd {i}", 3)
        self.assertLessEqual(c.append_count - before, 3*11*2)

    def test_UnreliableAgree(self):
        c = self.network(5, True)
        with ThreadPoolExecutor(20) as pool:
            tasks = []
            for i in range(20):
                tasks.append(pool.submit(c.one, f"u{i}", 1))
                if i % 5 == 0:
                    sleep(c.rng.random()*.02)
            for job in tasks:
                job.result()
        c.one("end", 5)

    def test_PersistRestartAll(self):
        c = self.network()
        indices = [c.one(f"p{i}", 3) for i in range(10)]
        for i in c.ids:
            c.crash(i)
        c.heal()
        c.one("after", 3)
        self.assertEqual(c.count(indices[0], {"v": "p0"}), 3)

    def test_PersistLeaderCrash(self):
        c = self.network()
        c.one("a", 3)
        old = c.leader()
        c.nodes[old].submit({"v": "maybe"})
        c.crash(old)
        c.one("b", 2)
        c.boot(old)
        c.one("c", 3)

    def test_PersistFollowerRestarts(self):
        c = self.network()
        for i in range(5):
            c.one(f"r{i}", 3)
            c.boot(c.leader() % 3 + 1)
        c.one("end", 3)

    def test_Figure8Unreliable(self):
        c = self.network(5, True)
        c.reorder = True
        c.one("start", 1)
        for i in range(1000):
            c.try_all(f"f{i}")
            sleep(c.rng.randrange(200 if c.rng.randrange(20) == 0 else 13)/1000)
            if c.rng.randrange(2) and (leaders := c.leaders_up()):
                victim = leaders[0]
                if c.rng.randrange(2):
                    c.crash(victim)
                else:
                    c.up.remove(victim)
            while len(c.up) < 3:
                member = c.rng.choice(sorted(set(c.ids) - c.up))
                if member not in c.nodes:
                    c.boot(member)
                c.up.add(member)
        c.reorder = False
        c.heal()
        c.one("end", 5)
        self.assertGreater(c.dropped, 0)
        self.assertGreater(c.delayed, 0)

    def test_Churn(self):
        c = self.network(5, True)
        stop = Event()

        def writer(i):
            seq = 0
            while not stop.is_set():
                c.try_all(f"c{i}-{seq}")
                seq += 1
                sleep(c.rng.random()*.02)

        with ThreadPoolExecutor(3) as pool:
            jobs = [pool.submit(writer, i) for i in range(3)]
            try:
                until = monotonic()+5
                while monotonic() < until:
                    i = c.rng.choice(c.ids)
                    if i not in c.up:
                        if i not in c.nodes:
                            c.boot(i)
                        else:
                            c.up.add(i)
                    elif len(c.up) > 3:
                        if c.rng.randrange(2):
                            c.crash(i)
                        else:
                            c.up.remove(i)
                    sleep(c.rng.random()*.1)
            finally:
                stop.set()
            for job in jobs:
                job.result()
        c.unreliable = False
        c.heal()
        self.assertGreaterEqual(c.one("end", 5), 5)
