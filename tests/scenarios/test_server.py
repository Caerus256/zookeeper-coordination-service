"""Wire-level tests deliberately bypass the automatic client retry and pinger."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep
from unittest.mock import patch

from zkcoord.client import EPHEMERAL, SEQUENTIAL, server_info
from zkcoord.raft import Raft
from zkcoord.server import Service
from zkcoord.state import BAD, EXPIRED, MISSING, NOT_READY, encode_data
from zkcoord.testing import eventually
from zkcoord.wire import exchange, send
from .support import EnsembleCase


class WireCases(EnsembleCase):
    def setUp(self):
        self.node = self.start(1, catch_up_wait=.3).nodes[1]

    def test_CRUDOverWire(self):
        c = self.raw()
        self.assertEqual(c.call("create", "/a", data=encode_data(b"x"))["path"], "/a")
        result = c.call("get", "/a")
        self.assertEqual((result["data"], result["stat"]["Version"]), (encode_data(b"x"), 0))
        self.assertEqual(c.call("set", "/a", data=encode_data(b"y"), version=0)["stat"]["Version"], 1)
        self.assertEqual(c.call("children")["children"], ["a"])
        self.assertNotIn("error", c.call("delete", "/a", version=1))
        self.assertFalse(c.call("exists", "/a")["exists"])
        self.assertEqual(c.call("get", "/a")["error"], MISSING)
        self.assertEqual(c.call("create", "/a/b")["error"], MISSING)
        self.assertEqual(c.call("create", "bad")["error"], BAD)

    def test_FIFOPerConnection(self):
        c = self.raw()
        c.send("create", "/a", data=encode_data(b"v"), seq=1)
        c.send("get", "/a")
        self.assertEqual(c.frame()["response"]["path"], "/a")
        self.assertEqual(c.frame()["response"]["data"], encode_data(b"v"))

    def test_WatchEventPrecedesNewData(self):
        a, b = self.raw(), self.raw()
        a.call("create", "/a")
        self.assertEqual(a.call("get", "/a", watch=True)["stat"]["Version"], 0)
        self.assertEqual(b.call("set", "/a", version=0)["stat"]["Version"], 1)
        a.send("get", "/a")
        event = a.frame()["event"]
        self.assertEqual((event["type"], event["path"]), ("changed", "/a"))
        self.assertEqual(a.frame()["response"]["stat"]["Version"], 1)

    def test_DuplicateSeqOverWire(self):
        self.raw().call("create", "/q")
        c = self.raw()
        for _ in range(2):
            self.assertEqual(c.call("create", "/q/n-", mode=SEQUENTIAL, seq=1)["path"],
                             "/q/n-0000000000")
        self.assertEqual(c.call("children", "/q")["children"], ["n-0000000000"])

    def test_SlowConsumerDoesNotStallApply(self):
        slow, fast = self.raw(), self.raw()
        fast.call("create", "/w")
        for i in range(2000):
            self.assertNotIn("error", fast.call("create", f"/w/{i}"))
        for i in range(2000):
            self.assertNotIn("error", slow.call("get", f"/w/{i}", watch=True))
        self.assertEqual(self.node.info()["watches"], 2000)
        stuck, release = Event(), Event()

        def stall(sock, frame):
            if "event" in frame:
                stuck.set()
                release.wait(12)
            send(sock, frame)

        with patch("zkcoord.server.send", stall):
            try:
                start = monotonic()
                for i in range(2000):
                    self.assertNotIn("error", fast.call("set", f"/w/{i}", data=encode_data(b"x")))
                self.assertLess(monotonic() - start, 5)
                self.assertTrue(stuck.is_set())
                with self.assertRaises(EOFError):
                    slow.frame()
                eventually(lambda: not self.node.info()["watches"], 2)
            finally:
                release.set()

    def test_ServerInfoAdmin(self):
        self.raw().call("create", "/a")
        status = server_info(self.node.address)
        self.assertEqual([status[k] for k in ("role", "serving", "id", "sessions")],
                         ["leader", True, 1, 1])
        self.assertGreaterEqual(status["last_applied"], 1)
        bad = exchange(self.node.address, dict(admin=True, op="get", path="/a"))
        self.assertEqual(bad, dict(error=BAD))

    def test_SingleNodeLogOrder(self):
        # The Python development server uses one-node Raft, including its initial no-op.
        applied = []
        with TemporaryDirectory() as work:
            raft = Raft(1, {}, Path(work), lambda i, cmd: applied.append((i, cmd)), fsync=False)
            try:
                raft.start()
                eventually(lambda: raft.info()["serving"])
                base = raft.info()["last_applied"]
                for i in range(1, 301):
                    self.assertEqual(raft.submit({"byte": i % 256})[0], base + i)
                eventually(lambda: len(applied) == base + 300)
                self.assertEqual(applied[base:], [(base+i, {"byte": i % 256}) for i in range(1, 301)])
                self.assertEqual(raft.info()["commit_index"] - base, 300)
            finally:
                raft.close()

    def test_TimeoutClamped(self):
        for request, expected in ((.1, 2), (600, 60), (5, 5)):
            self.assertEqual(self.raw(timeout=request).hello["timeout"], expected)

    def test_SessionExpiresWithoutPings(self):
        c, w = self.raw(timeout=2), self.raw()
        c.call("create", "/e", mode=EPHEMERAL)
        self.assertTrue(w.call("exists", "/e", watch=True)["exists"])
        sleep(1)
        self.assertTrue(w.call("exists", "/e")["exists"])
        eventually(lambda: not w.call("exists", "/e")["exists"], 2)
        self.assertEqual([(e["type"], e["path"]) for e in w.events], [("deleted", "/e")])
        self.assertNotIn(c.sid, self.node.state.sessions)

    def test_PingsKeepSessionAlive(self):
        c, w = self.raw(timeout=2), self.raw(timeout=30)
        c.call("create", "/e", mode=EPHEMERAL)
        for _ in range(10):
            sleep(.6)
            self.assertNotIn("error", c.call("ping"))
        self.assertTrue(w.call("exists", "/e")["exists"])

    def test_CloseSessionDeletesEphemeralsNow(self):
        c, w = self.raw(), self.raw()
        c.call("create", "/e", mode=EPHEMERAL)
        self.assertNotIn("error", c.call("close"))
        eventually(lambda: not w.call("exists", "/e")["exists"], .2)
        c.sock.settimeout(1)
        with self.assertRaises(EOFError):
            c.frame()

    def test_ExpiredSessionNotified(self):
        c = self.raw(timeout=2)
        c.call("create", "/e", mode=EPHEMERAL)
        c.sock.settimeout(4)
        self.assertEqual(c.frame()["event"]["type"], "expired")
        c.sock.settimeout(1)
        with self.assertRaises(EOFError):
            c.frame()

    def test_ReconnectUnknownSession(self):
        ix = self.raw().call("create", "/x")["zxid"]
        self.assertEqual(self.raw(sid=ix).hello["error"], EXPIRED)

    def test_ResumeWaitsUntilSessionCreated(self):
        ahead = self.node.state.index + 1000
        self.assertEqual(self.raw(sid=ahead).hello["error"], NOT_READY)

    def test_ReconnectBehindClientZxid(self):
        sid = self.raw().sid
        start = monotonic()
        self.assertEqual(self.raw(sid=sid, seen=sid+1000).hello["error"], NOT_READY)
        self.assertTrue(.3 <= monotonic() - start <= .9)

    def test_ReconnectKeepsEphemerals(self):
        c = self.raw(timeout=2)
        c.call("create", "/e", mode=EPHEMERAL)
        seen = c.call("get", "/e")["zxid"]
        c.close()
        sleep(.3)
        resumed = self.raw(sid=c.sid, seen=seen)
        self.assertEqual(resumed.sid, c.sid)
        self.assertTrue(resumed.call("exists", "/e")["exists"])
        self.assertNotIn("error", resumed.call("set", "/e", data=encode_data(b"x")))

    def test_DroppedResponseRetrySafe(self):
        self.raw().call("create", "/q")
        c = self.raw()
        operate = self.node.operate
        reply = []

        def drop(sid, req, notify, output):
            operate(sid, req, notify, reply.append)
            raise EOFError

        with patch.object(self.node, "operate", drop):
            c.send("create", "/q/n-", seq=1, mode=SEQUENTIAL)
            with self.assertRaises(EOFError):
                c.frame()
        self.assertEqual(reply[0]["response"]["path"], "/q/n-0000000000")
        resumed = self.raw(sid=c.sid)
        self.assertEqual(resumed.call("create", "/q/n-", seq=1, mode=SEQUENTIAL)["path"],
                         "/q/n-0000000000")
        self.assertEqual(resumed.call("children", "/q")["children"], ["n-0000000000"])

    def test_ResumeRacingExpiryAnswersExpired(self):
        c = self.raw(timeout=2)
        c.call("create", "/e", mode=EPHEMERAL)
        c.close()
        entered, release = Event(), Event()
        connect = self.node.connect

        def pause(hello):
            response = connect(hello)
            entered.set()
            release.wait(6)
            return response

        with patch.object(self.node, "connect", pause), ThreadPoolExecutor(1) as pool:
            resume = pool.submit(exchange, self.node.address, dict(connect=True, sid=c.sid), 7)
            try:
                self.assertTrue(entered.wait(1))
                eventually(lambda: c.sid not in self.node.state.sessions, 5)
            finally:
                release.set()
            self.assertEqual(resume.result()["error"], EXPIRED)

    def test_RestartKeepsDataOnDisk(self):
        self.raw().call("create", "/k", data=encode_data(b"v"))
        self.cl.kill(1)
        self.cl.restart(1)
        self.cl.wait_converged()
        self.assertEqual(self.raw().call("get", "/k")["data"], encode_data(b"v"))

    def test_NewNeedsDataDirForRaft(self):
        with self.assertRaises(ValueError):
            Service(1, self.cl.peers, self.cl.clients, "")

    def test_LostWriteFailsFastWhenTermChanges(self):
        node = self.start(3).nodes
        leader = self.cl.leader()
        raft = node[leader].raft
        c = self.raw(leader)
        self.cl.partition([leader])
        index = raft.info()["last_index"]
        c.send("create", "/lost", seq=1)
        eventually(lambda: raft.info()["last_index"] > index, .2)
        sleep(.1)
        begin = monotonic()
        raft._filter = None
        raft._receive(dict(op="append", term=raft.info()["term"]+1, id=leader % 3 + 1,
                           index=0, last_term=0, commit=0, entries=[]))
        self.assertEqual(c.frame()["response"]["error"], NOT_READY)
        self.assertLess(monotonic() - begin, 1)
