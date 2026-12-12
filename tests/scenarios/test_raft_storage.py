"""Single-step election and log protocol tests, plus serialized journal recovery."""
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
import unittest

from zkcoord.raft import Raft, RaftUnavailable, _Journal, _MAGIC, _HEADER
from zkcoord.server import Service, parse_peers
from zkcoord.testing import eventually


class Storage(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.file = self.path / "raft.wal"

    def journal(self, directory=".", fsync=True):
        journal = _Journal(self.path / directory, fsync)
        self.addCleanup(journal.file.close)
        return journal

    def test_MemStorage(self):
        journal = _Journal(None, False)
        self.addCleanup(journal.file.close)
        journal.save([(0, 3, 2), (1, 1, {"key": "a"}), (2, 1, None), (3, 2, None)])
        journal.save([(2, 3, {"key": "b"})])
        hard, entries = journal.load_state()
        self.assertEqual(hard, (3, 2))
        self.assertEqual(entries, [[1, {"key": "a"}], [3, {"key": "b"}]])
        entries[0][1]["key"] = "z"
        self.assertEqual(journal.load_state()[1][0][1]["key"], "a")

    def entries(self, n):
        return [(i, 1, {"v": f"e{i}.1"}) for i in range(1, n+1)]

    def test_WALRoundTrip(self):
        journal = self.journal()
        journal.save([(0, 3, 2)])
        for record in self.entries(5):
            journal.save([record])
        journal.save([(4, 4, {"v": "e4.4"}), (5, 4, None)])
        journal.file.close()
        loaded = self.journal()
        self.assertEqual((loaded.term, loaded.vote), (3, 2))
        self.assertEqual(loaded.log[1:], [[t, d] for _, t, d in self.entries(3)]
                         + [[4, {"v": "e4.4"}], [4, None]])

    def test_WALEmptyDir(self):
        j = self.journal("new/node")
        self.assertEqual((j.term, j.vote, j.log[1:]), (0, 0, []))

    def test_WALTornTail(self):
        j = self.journal()
        j.save(self.entries(3))
        j.file.close()
        with self.file.open("ab") as stream:
            stream.write(bytes([0, 0, 0, 40, 1, 2, 3]))
        with self.assertLogs("zkcoord.raft", "WARNING"):
            j = self.journal()
        self.assertEqual(len(j.log)-1, 3)
        j.save(self.entries(4)[3:])
        j.file.close()
        self.assertEqual(self.journal().log[1:], [[t, d] for _, t, d in self.entries(4)])

    def test_WALCorruptCRC(self):
        j = self.journal()
        j.save(self.entries(5))
        j.file.close()
        raw = bytearray(self.file.read_bytes())
        size = (len(raw) - len(_MAGIC)) // 5
        raw[len(_MAGIC)+2*size+_HEADER.size+3] ^= 255
        self.file.write_bytes(raw)
        with self.assertLogs("zkcoord.raft", "WARNING"):
            j = self.journal()
        self.assertEqual(j.log[1:], [[t, d] for _, t, d in self.entries(2)])
        self.assertEqual(self.file.stat().st_size, len(_MAGIC)+2*size)

    def test_WALLoadIsNotQuadratic(self):
        j = self.journal(fsync=False)
        for base in range(0, 50000, 1000):
            j.save((i, 1, {"v": "x"}) for i in range(base+1, base+1001))
        j.file.close()
        start = monotonic()
        loaded = self.journal()
        self.assertLess(monotonic()-start, 2)
        self.assertEqual(len(loaded.log)-1, 50000)

    def node(self, node_id=1, terms=(), **options):
        addresses = {i: ("127.0.0.1", i) for i in (1, 2, 3) if i != node_id}
        if terms:
            j = self.journal()
            j.save([(0, terms[-1], 0)] + [(i, t, {"v": i}) for i, t in enumerate(terms, 1)])
            j.file.close()
        params = dict(node_id=node_id, peers=addresses, data_dir=self.path, apply=lambda *_: None)
        node = Raft(**{**params, **options})
        self.addCleanup(node.close)
        return node

    def test_NewRejectsBadConfig(self):
        self.node().close()
        for bad in [dict(peers=None), dict(data_dir=None), dict(node_id=0),
                    dict(peers={1: ("localhost", 1)}), dict(heartbeat=0), dict(election_min=1)]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.node(**bad)
        with self.assertRaises(ValueError):
            parse_peers("1=a:1,2=a:2,2=a:3")
        with self.assertRaises(ValueError):
            Service(1, {2: ("localhost", 2)}, {1: ("localhost", 1)}, self.path)

    def test_RoleString(self):
        node = self.node()
        self.assertEqual(node.info()["role"], "follower")
        node.start()
        eventually(lambda: node.info()["role"] == "candidate", 2)
        node.close()
        solo = self.node(peers={})
        solo.start()
        eventually(lambda: solo.info()["role"] == "leader", 2)

    def vote(self, node, peer, term, ix=0, last=0):
        return node._receive(dict(op="vote", id=peer, term=term, index=ix, last_term=last))

    def append(self, node, peer, term, ix, last, entries=(), commit=0):
        return node._receive(dict(op="append", id=peer, term=term, index=ix,
                                  last_term=last, entries=list(entries), commit=commit))

    def test_VotePersistsAcrossRestart(self):
        node = self.node()
        self.assertTrue(self.vote(node, 2, 5)["ok"])
        node.close()
        node = self.node()
        self.assertEqual(self.vote(node, 3, 5), dict(ok=False, term=5))
        self.assertTrue(self.vote(node, 2, 5)["ok"])

    def test_VoteRefusedForStaleLog(self):
        node = self.node(terms=[2, 3])
        self.assertFalse(self.vote(node, 2, 4, 5, 2)["ok"])
        self.assertFalse(self.vote(node, 2, 5, 1, 3)["ok"])
        self.assertTrue(self.vote(node, 2, 6, 2, 3)["ok"])

    def test_StaleRequestsRejected(self):
        node = self.node()
        self.vote(node, 2, 5)
        self.assertEqual(self.vote(node, 2, 4), dict(term=5, ok=False))
        self.assertEqual(self.append(node, 2, 3, 0, 0), dict(term=5, ok=False))
        self.assertEqual(node.info()["leader_id"], 0)

    def test_HigherTermMakesUsFollow(self):
        node = self.node()
        self.assertEqual(self.append(node, 3, 7, 0, 0, commit=4), dict(term=7, ok=True))
        state = node.info()
        self.assertEqual((state["term"], state["role"], state["leader_id"], node._leader_commit),
                         (7, "follower", 3, 4))

    def test_ProposeOnlyOnLeader(self):
        solo = self.node(peers={})
        solo.start()
        eventually(lambda: solo.info()["serving"], 2)
        before = solo.info()
        ix, term = solo.submit({"v": "x"})
        self.assertEqual((ix, term), (before["last_index"]+1, before["term"]))
        eventually(lambda: solo.info()["commit_index"] >= ix, 1)
        solo.close()
        follower = self.node()
        with self.assertRaises(RaftUnavailable):
            follower.propose({"v": "x"})

    def test_NoCommitByCountForOldTerm(self):
        node = self.node(terms=[1, 2])
        with node._cv:
            node._term = 3
            node._lead()
            node._match[2] = 2
            node._advance()
            self.assertEqual(node._commit, 0)
            node._match[2] = 3
            node._advance()
            self.assertEqual(node._commit, 3)

    def test_AppendTruncatesOnlyOnConflict(self):
        node = self.node(2, [1, 1, 1])
        self.assertTrue(self.append(node, 1, 1, 1, 1, [[1, {"v": 2}]])["ok"])
        self.assertEqual([t for t, _ in node._log[1:]], [1, 1, 1])
        self.assertTrue(self.append(node, 1, 2, 1, 1, [[2, None]])["ok"])
        self.assertEqual([t for t, _ in node._log[1:]], [1, 2])

    def test_AppendConflictHints(self):
        node = self.node(2, [1, 2, 2])
        self.assertEqual(self.append(node, 1, 3, 3, 3), dict(term=3, ok=False, conflict=2, clash=2))
        self.assertEqual(self.append(node, 1, 3, 7, 3), dict(term=3, ok=False, conflict=4))

    def test_FollowerCommitCappedByNewEntries(self):
        node = self.node(2, [1]*5)
        self.assertTrue(self.append(node, 1, 1, 2, 1, commit=10)["ok"])
        self.assertEqual(node.info()["commit_index"], 2)
