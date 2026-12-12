"""Multi-server forwarding, convergence and TCP peer transport."""
from concurrent.futures import ThreadPoolExecutor
import socket
from time import monotonic, sleep
from unittest.mock import patch

from zkcoord.client import Client, CoordinationError, EPHEMERAL, EPHEMERAL_SEQUENTIAL
from zkcoord.state import encode_data
from zkcoord.testing import InProcess, eventually
from zkcoord.wire import receive, send
from .support import EnsembleCase


class ClusterCases(EnsembleCase):
    def test_WriteViaFollower(self):
        cl = self.start()
        c = self.client(cl.leader() % 3 + 1)
        c.create("/a", b"via-follower")
        cl.wait_converged()
        for i in cl.ids:
            self.assertEqual(self.client(i).get("/a")[0], b"via-follower")

    def test_ReadYourWritesOnFollower(self):
        cl = self.start()
        c = self.client(cl.leader() % 3 + 1)
        c.create("/a")
        for v in range(50):
            st = c.set_data("/a", str(v).encode(), v)
            self.assertEqual(st["Version"], v+1)
            self.assertEqual(c.get("/a")[1]["Version"], v+1)

    def test_ReplicasConverge(self):
        for n in (3, 4, 5):
            with self.subTest(n=n), InProcess(n) as cl:
                clients = []
                try:
                    for i in cl.ids:
                        clients.append(Client([cl.clients[i]]))
                    clients[0].ensure_path("/mix")
                    for i in range(500):
                        c, path = clients[i % n], f"/mix/n{i % 40}"
                        try:
                            if i % 4 == 0:
                                c.create(path, b"c")
                            elif i % 4 == 1:
                                c.set_data(path, str(i).encode())
                            elif i % 4 == 2:
                                c.create("/mix/seq-", mode=EPHEMERAL_SEQUENTIAL)
                            else:
                                c.delete(path)
                        except CoordinationError as exc:
                            self.assertIn(exc.code, ("ErrNoNode", "ErrNodeExists"))
                    cl.wait_converged()
                    self.assertEqual(len({s.info()["digest"] for s in cl.nodes.values()}), 1)
                finally:
                    for c in clients:
                        c.abandon()

    def test_SessionSurvivesLeaderFailover(self):
        cl = self.start()
        leader = cl.leader()
        c = self.client(leader % 3 + 1, timeout=2)
        c.create("/e", mode=EPHEMERAL)
        cl.kill(leader)
        sleep(4)
        self.assertTrue(c.exists("/e")[0])
        self.assertEqual(c.state, "connected")

    def test_ExpiryDecidedOnceAcrossServers(self):
        cl = self.start()
        c = self.client(2, timeout=2)
        c.create("/e", mode=EPHEMERAL)
        others = [self.client(i, timeout=30) for i in cl.ids]
        c.abandon()
        for other in others:
            eventually(lambda: not other.exists("/e")[0], 5)
        cl.wait_converged()
        states = [s.info() for s in cl.nodes.values()]
        self.assertEqual(len({(s["last_applied"], s["sessions"]) for s in states}), 1)
        for node in cl.nodes.values():
            closes = [cmd for _, cmd in node.raft._log if cmd and cmd["op"] == "close" and cmd["sid"] == c.session_id]
            self.assertEqual(len(closes), 1)

    def test_PartitionedServerStopsServing(self):
        cl = self.start()
        old = cl.leader()
        c = self.client(old)
        c.create("/a")
        cl.partition([old])
        eventually(lambda: not cl.nodes[old].info()["serving"], 1)
        eventually(lambda: c.state != "connected", 2)
        new = eventually(lambda: next((i for i, s in cl.nodes.items() if i != old
                         and s.info()["role"] == "leader" and s.info()["serving"]), None), 3)
        self.assertEqual(self.client(new).create("/b"), "/b")

    def test_RestartedServerDoesNotServeUntilCaughtUp(self):
        cl = self.start()
        cl.kill(3)
        c = self.client(cl.leader())
        c.ensure_path("/big")
        for i in range(2000):
            c.create(f"/big/n{i:04d}")
        cl.restart(3)
        with Client([cl.clients[3]], timeout=15) as fresh:
            self.assertEqual(len(fresh.children("/big")[0]), 2000)

    def test_NoMajorityNoWrites(self):
        cl = self.start()
        cl.kill(2)
        cl.kill(3)
        eventually(lambda: not cl.nodes[1].info()["serving"], 2)
        with self.assertRaises(TimeoutError):
            Client([cl.clients[1]], timeout=2)
        cl.restart(2)
        cl.leader()
        self.assertEqual(self.client(1, 2).create("/after"), "/after")


class PeerCases(EnsembleCase):
    def setUp(self):
        self.node = self.start(1).nodes[1]

    def echo(self, message, delay=0):
        address = self.node.peers.get(2, ("127.0.0.1", 0))
        listener = socket.create_server(address)
        listener.settimeout(2)
        self.node.peers[2] = listener.getsockname()

        def serve():
            with listener:
                sock, _ = listener.accept()
                with sock, sock.makefile("rb") as stream:
                    payload = receive(stream)
                    sleep(delay)
                    send(sock, dict(message=message or payload["message"]))
        pool = ThreadPoolExecutor(1)
        self.addCleanup(pool.shutdown)
        return pool.submit(serve)

    def test_CallRoundTrip(self):
        reply = self.echo(None)
        self.assertEqual(self.node.forward(2, 1, message="hi")["message"], "hi")
        reply.result()

    def test_FilterBlocksCall(self):
        self.cl.partition([1], [2])
        with patch("zkcoord.server.exchange") as dial:
            with self.assertRaises(ConnectionError):
                self.node.forward(2, 1, message="hi")
            dial.assert_not_called()

    def test_CallHonorsContext(self):
        job = self.echo(None, delay=1)
        start = monotonic()
        with self.assertRaises(TimeoutError):
            self.node.forward(2, .1, message="hi")
        self.assertLess(monotonic() - start, .2)
        job.result()

    def test_RedialAfterPeerRestart(self):
        for value in ("one", "two"):
            reply = self.echo(value)
            self.assertEqual(self.node.forward(2, 2, message="hi")["message"], value)
            reply.result()

    def test_RaftOverTCP(self):
        start = monotonic()
        cl = self.start(3)
        leader = cl.leader()
        self.assertLess(monotonic() - start, 2)
        eventually(lambda: all(s.raft.info()["leader_id"] == leader for s in cl.nodes.values()), 1)

    def test_RaftOverTCPCommits(self):
        cl = self.start(3)
        raft = cl.nodes[cl.leader()].raft
        entries = []
        for i in range(5):
            cmd = dict(op="sync", data=encode_data(f"entry-{i}".encode()))
            entries.append((raft.propose(cmd), cmd["data"]))
        for node in cl.nodes.values():
            eventually(lambda: node.state.index >= entries[-1][0], 5)
            self.assertEqual([(ix, cmd["data"]) for ix, (_, cmd) in enumerate(node.raft._log)
                              if cmd is not None], entries)
