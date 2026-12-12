"""Raft safety and recovery checks. Uses only loopback and private temporary data."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from threading import Event
import random
import unittest
from unittest.mock import patch

from zkcoord.raft import Raft, RaftUnavailable
from zkcoord.cluster import unused_base


class RaftTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(prefix="zkcoord-raft-")
        self.addCleanup(tmp.cleanup)
        self.data = Path(tmp.name)
        self.nodes = {}
        self.applied = {}
        self.groups = {}
        self.addresses = {}
        self.addCleanup(self.shutdown)

    def shutdown(self):
        for i in list(self.nodes):
            self.stop(i)

    def stop(self, i):
        node = self.nodes.pop(i)
        node.close()
        self.assertFalse(any(t.is_alive() for t in node._threads))

    def boot(self, i):
        entries = self.applied[i] = []
        others = {j: a for j, a in self.addresses.items() if j != i}
        node = self.nodes[i] = Raft(
            i, others, self.data / str(i), lambda ix, cmd: entries.append((ix, cmd)),
            listen=self.addresses[i], peer_filter=lambda j: self.groups[i] == self.groups[j],
            prepare=lambda cmd: cmd.update(leader=i),
        )
        self.assertFalse(node.info()["serving"])
        node.start()

    def cluster(self, count):
        base = unused_base(count)
        for i in range(1, count + 1):
            self.addresses[i] = ("127.0.0.1", base + i)
            self.groups[i] = 0
        for i in self.addresses:
            self.boot(i)
        return self.until(self.leader)

    def until(self, condition, timeout=6):
        end = monotonic() + timeout
        while monotonic() < end:
            if result := condition():
                return result
            sleep(.01)
        self.fail(f"condition timed out; {[n.info() for n in self.nodes.values()]}")

    def leader(self):
        infos = [n.info() for n in self.nodes.values()]
        leaders = [s["id"] for s in infos if s["role"] == "leader" and s["serving"]]
        return leaders[0] if len(leaders) == 1 else None

    def converge(self):
        def equal():
            expected = self.applied[next(iter(self.nodes))]
            return all(node.info()["serving"] and self.applied[i] == expected
                       and node.info()["last_applied"] == len(expected)
                       for i, node in self.nodes.items())
        self.until(equal)

    def test_single_node_replay_and_torn_tail(self):
        self.cluster(1)
        node = self.nodes[1]
        node.start()  # idempotent
        cmd = {"key": ["old"]}
        self.assertEqual(node.propose(cmd), 2)
        cmd["key"].append("unrelated")
        original = [(1, None), (2, {"key": ["old"], "leader": 1})]
        self.assertEqual(self.applied[1], original)
        self.stop(1)
        with (self.data / "1" / "raft.wal").open("ab") as f:
            f.write(b"\x00\x00\x00\x30\x01\x02")
        with self.assertLogs("zkcoord.raft", "WARNING"):
            self.boot(1)
        self.until(self.leader)
        self.assertEqual(self.applied[1], original + [(3, None)])
        self.assertEqual(self.nodes[1].propose({"later": True}), 4)

    def test_bad_checksum_and_foreign_wal(self):
        self.cluster(1)
        self.nodes[1].propose({"keep": 1})
        self.nodes[1].propose({"damaged": 2})
        self.stop(1)
        path = self.data / "1" / "raft.wal"
        raw = bytearray(path.read_bytes())
        raw[-1] ^= 1
        path.write_bytes(raw)
        with self.assertLogs("zkcoord.raft", "WARNING"):
            self.boot(1)
        self.until(self.leader)
        self.assertEqual(self.applied[1][1:], [(2, {"keep": 1, "leader": 1}), (3, None)])
        self.stop(1)
        path.write_bytes(b"some other application's data")
        with self.assertRaises(ValueError):
            self.boot(1)
        self.assertEqual(path.read_bytes(), b"some other application's data")

    def test_concurrent_proposals_and_follower_catchup(self):
        leader = self.cluster(3)
        r = self.nodes[leader]
        other = next(i for i in self.nodes if i != leader)
        with self.assertRaises(RaftUnavailable):
            self.nodes[other].propose({"wrong": True})
        self.stop(other)
        # More than a full AppendEntries batch must be sent on rejoin.
        with ThreadPoolExecutor(max_workers=10) as pool:
            indexes = list(pool.map(lambda v: r.propose({"v": v}, timeout=6), range(300)))
        self.assertEqual(sorted(indexes), list(range(2, 302)))
        self.boot(other)
        self.converge()
        for value, ix in enumerate(indexes):
            self.assertEqual(self.applied[other][ix - 1], (ix, {"v": value, "leader": leader}))

    def test_large_records_catch_up_with_bounded_batches(self):
        leader = self.cluster(3)
        other = next(i for i in self.nodes if i != leader)
        self.stop(other)
        # 1 MiB of node data, after Base64 encoding, is ~1.4 MiB per record.
        payload = "A" * (4 * (((1 << 20) + 2) // 3))
        for v in range(4):
            self.nodes[leader].propose({"v": v, "data": payload}, timeout=6)
        self.boot(other)
        self.converge()
        self.assertEqual(self.applied[other][-1][1]["data"], payload)

    def test_storage_failure_stops_serving_without_ack(self):
        self.cluster(1)
        node = self.nodes[1]
        with patch.object(node._wal, "save", side_effect=OSError("simulated disk error")):
            with self.assertRaises(RaftUnavailable):
                node.propose({"must_not_apply": True})
        self.assertFalse(node.info()["serving"])
        self.assertEqual(self.applied[1], [(1, None)])

    def test_partition_repairs_minority_suffix(self):
        old = self.cluster(3)
        self.nodes[old].propose({"kept": True})
        self.converge()
        self.groups[old] = 1
        with self.assertRaises(RaftUnavailable):
            self.nodes[old].propose({"minority": True})
        self.until(lambda: not self.nodes[old].info()["serving"])
        new = self.until(self.leader)
        self.assertNotEqual(new, old)
        self.nodes[new].propose({"new": True})
        self.groups[old] = 0
        self.converge()
        commands = [v for _, v in self.applied[old] if v is not None]
        self.assertEqual(commands, [{"kept": True, "leader": old}, {"new": True, "leader": new}])

    def test_four_nodes_split_evenly_no_service(self):
        self.cluster(4)
        self.converge()
        self.groups.update({1: 1, 2: 1})
        self.until(lambda: not any(n.info()["serving"] for n in self.nodes.values()))
        for n in self.nodes.values():
            with self.assertRaises(RaftUnavailable):
                n.propose({"minority": True}, timeout=.15)
        self.groups.update({1: 0, 2: 0})
        leader = self.until(self.leader)
        self.nodes[leader].propose({"back": True})
        self.converge()
        self.assertTrue(all(not v or "minority" not in v for _, v in self.applied[1]))

    def test_five_nodes_leader_loss_and_full_restart(self):
        old = self.cluster(5)
        self.nodes[old].propose({"first": 1})
        self.stop(old)
        new = self.until(self.leader)
        self.nodes[new].propose({"second": 2})
        self.boot(old)
        self.converge()
        prefix = self.applied[old].copy()
        self.shutdown()
        for i in self.addresses:
            self.boot(i)
        new = self.until(self.leader)
        self.nodes[new].propose({"third": 3})
        self.converge()
        self.assertEqual(self.applied[new][:len(prefix)], prefix)
        self.assertEqual(self.applied[new][-1][1]["third"], 3)

    def test_churn_committed_prefix_is_stable(self):
        self.cluster(5)
        stop = Event()
        seen, acknowledged = {}, {}

        def check_prefix():
            for log in self.applied.values():
                for index, command in log.copy():
                    self.assertEqual(seen.setdefault(index, command), command)

        def writer():
            value = 0
            while not stop.is_set():
                for node in self.nodes.copy().values():
                    if node.info()["role"] != "leader":
                        continue
                    value += 1
                    try:
                        ix = node.propose({"value": value}, timeout=.4)
                    except RaftUnavailable:
                        continue
                    self.assertNotIn(ix, acknowledged)
                    acknowledged[ix] = value
                stop.wait(.006)

        with ThreadPoolExecutor(1) as pool:
            task = pool.submit(writer)
            try:
                self.until(lambda: len(acknowledged) > 2)
                for step in range(5):
                    leader = self.until(self.leader)
                    other = random.choice([i for i in self.nodes if i != leader])
                    if step % 2:
                        self.groups.update({leader: 1, other: 1})
                        sleep(.6)
                        self.groups.update({leader: 0, other: 0})
                    else:
                        self.stop(leader)
                        self.stop(other)
                        sleep(.55)
                        check_prefix()
                        self.boot(leader)
                        self.boot(other)
                    sleep(.2)
                    check_prefix()
            finally:
                stop.set()
            task.result()
        self.until(self.leader)
        self.converge()
        check_prefix()
        for ix, value in acknowledged.items():
            self.assertEqual(seen[ix]["value"], value)

    def test_old_term_entry_needs_current_term_commit(self):
        node = Raft(1, {2: ("127.0.0.1", 1), 3: ("127.0.0.1", 2)},
                    self.data, lambda *_: None)
        self.addCleanup(node.close)
        with node._cv:
            node._append(1, [[1, {"value": "old"}]])
            node._term = 2
            node._lead()
            node._match[2] = 1
            node._advance()
            self.assertEqual(node.info()["commit_index"], 0)
            node._match[2] = 2
            node._advance()
            self.assertEqual(node.info()["commit_index"], 2)
            with self.assertRaises(RaftUnavailable):
                node.propose({"op": "close"}, expected_term=1)
            self.assertEqual(node.info()["last_index"], 2)

    def test_vote_persistence_log_freshness_and_append_boundaries(self):
        # Direct requests let us deliver an old/short RPC deterministically,
        # without elections or network scheduling interfering.
        def offline():
            return Raft(1, {2: ("127.0.0.1", 1), 3: ("127.0.0.1", 2)},
                        self.data, lambda *_: self.fail("offline node applied an entry"))
        vote = dict(id=2, term=1, op="vote", index=0, last_term=0)
        first = offline()
        self.addCleanup(first.close)
        self.assertTrue(first._receive(vote)["ok"])
        first.close()
        node = offline()
        self.addCleanup(node.close)
        self.assertFalse(node._receive({**vote, "id": 3})["ok"])
        req = dict(id=2, term=1, op="append", index=0, last_term=0, commit=0,
                   entries=[[1, None], [1, {"x": 2}], [1, {"x": 3}]])
        self.assertTrue(node._receive(req)["ok"])
        short = dict(req, commit=3, entries=req["entries"][:1])
        self.assertTrue(node._receive(short)["ok"])
        self.assertEqual(node.info()["last_index"], 3)
        self.assertEqual(node.info()["commit_index"], 1)
        self.assertFalse(node._receive(dict(vote, id=3, term=2))["ok"])
        self.assertEqual(node._receive(req), dict(term=2, ok=False))
        conflict = node._receive(dict(req, term=2, index=3, last_term=2, entries=[]))
        self.assertEqual(conflict, dict(term=2, ok=False, conflict=1, clash=1))
        self.assertTrue(node._receive(dict(req, term=2, index=1, last_term=1,
                                           entries=[[2, None]], commit=2))["ok"])
        self.assertEqual(node.info()["last_index"], 2)
        self.assertEqual(node.info()["commit_index"], 2)


if __name__ == "__main__":
    unittest.main()
