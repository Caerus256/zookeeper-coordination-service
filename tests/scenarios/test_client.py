"""Client CRUD, event delivery, reconnect and resume protocol."""
from concurrent.futures import ThreadPoolExecutor
from random import Random
import socket
from time import sleep
from unittest.mock import patch

from zkcoord.client import Client, EPHEMERAL, SEQUENTIAL, server_info
from zkcoord.state import encode_data
from zkcoord.testing import eventually
from zkcoord.wire import receive, send
from .support import EnsembleCase


class ClientCases(EnsembleCase):
    def sizes(self):
        for n in (1, 3):
            with self.subTest(n=n):
                self.start(n)
                try:
                    yield self.client(timeout=2)
                finally:
                    self.doCleanups()

    def event(self, channel, kind, path):
        ev = channel.get(timeout=5)
        self.assertEqual((ev["type"], ev["path"]), (kind, path))
        self.assertTrue(channel.empty())

    def test_ClientCRUD(self):
        for c in self.sizes():
            self.assertGreater(c.session_id, 0)
            self.assertEqual(c.state, "connected")
            self.assertEqual(c.create("/a", b"x"), "/a")
            self.error("ErrNodeExists", c.create, "/a")
            data, st = c.get("/a")
            self.assertEqual((data, st["Version"]), (b"x", 0))
            self.error("ErrBadVersion", c.set_data, "/a", b"bad", 1)
            self.assertEqual(c.set_data("/a", b"y", 0)["Version"], 1)
            self.error("ErrBadVersion", c.set_data, "/a", b"stale", 0)
            name = c.create("/a/s-", mode=SEQUENTIAL)
            self.assertEqual(name, "/a/s-0000000000")
            self.assertEqual(c.children("/a")[0], ["s-0000000000"])
            self.error("ErrNotEmpty", c.delete, "/a")
            c.delete(name)
            c.delete("/a", 1)
            self.assertFalse(c.exists("/a")[0])
            self.error("ErrNoNode", c.get, "/a")
            self.error("ErrBadArguments", c.create, "nope")
            c.ensure_path("/x/y/z")
            c.ensure_path("/x/y/z")
            self.assertTrue(c.exists("/x/y/z")[0])
            c.sync()
            self.assertEqual(server_info(self.cl.clients[1])["id"], 1)

    def test_ClientWatchOneShot(self):
        for c in self.sizes():
            c.create("/a", b"0")
            _, _, ch = c.get_w("/a")
            c.set_data("/a", b"1")
            c.set_data("/a", b"2")
            self.event(ch, "changed", "/a")
            self.error("ErrNoNode", c.get_w, "/missing")
            self.assertFalse(c.watches)

    def test_ClientChildWatch(self):
        for c in self.sizes():
            c.create("/p")
            kids, _, ch = c.children_w("/p")
            self.assertEqual(kids, [])
            c.create("/p/c")
            self.event(ch, "children", "/p")

    def test_ClientExistsWatch(self):
        for c in self.sizes():
            ok, _, ch = c.exists_w("/x")
            self.assertFalse(ok)
            self.client().create("/x")
            self.event(ch, "created", "/x")

    def test_IdleClientStaysAlive(self):
        for c in self.sizes():
            other = self.client()
            c.create("/e", mode=EPHEMERAL)
            sleep(6)
            self.assertTrue(other.exists("/e")[0])
            self.assertEqual(c.state, "connected")

    def test_CloseRemovesEphemerals(self):
        for c in self.sizes():
            other = self.client()
            c.create("/e", mode=EPHEMERAL)
            other.sync()
            _, _, ch = other.exists_w("/e")
            states = c.watch_state()
            c.close()
            self.assertEqual((c.state, states.get_nowait()), ("closed", "closed"))
            self.error("ErrClosed", c.get, "/")
            eventually(lambda: not other.exists("/e")[0], .5)
            self.event(ch, "deleted", "/e")

    def test_AbandonExpires(self):
        for c in self.sizes():
            other = self.client()
            c.create("/e", mode=EPHEMERAL)
            c.abandon()
            self.assertEqual(c.state, "disconnected")
            sleep(1)
            self.assertTrue(other.exists("/e")[0])
            eventually(lambda: not other.exists("/e")[0], 2)

    def expiry(self, c, path):
        c.create(path)
        _, _, ch = c.get_w(path)
        c.freeze(3)
        self.assertTrue(c.expired.wait(5))
        self.assertEqual(c.state, "expired")
        self.assertEqual(ch.get(timeout=1)["type"], "expired")
        self.error("ErrSessionExpired", c.get, path)

    def test_ExpiredSessionSurfaced(self):
        for c in self.sizes():
            self.expiry(c, "/p")

    def test_ExpiredSurfaced(self):
        self.start()
        self.expiry(self.client(2, 1, 3, timeout=2), "/x")

    def test_ReconnectToAnotherServer(self):
        cl = self.start()
        c = self.client(2, 1, 3)
        self.assertEqual(c.connected_server, cl.clients[2])
        c.create("/e", mode=EPHEMERAL)
        sid = c.session_id
        cl.kill(2)
        c.create("/after")
        self.assertEqual(c.session_id, sid)
        self.assertNotEqual(c.connected_server, cl.clients[2])
        self.assertEqual(c.get("/e")[1]["EphemeralOwner"], sid)

    def test_WatchSurvivesReconnect(self):
        cl = self.start()
        other = self.client(1, 3)
        other.create("/a", b"v0")
        c = self.client(2, 1, 3)
        _, _, ch = c.get_w("/a")
        cl.kill(2)
        other.set_data("/a", b"v1")
        self.event(ch, "changed", "/a")

    def test_MissedChangeFiresOnSetWatches(self):
        cl = self.start()
        away = cl.leader() % 3 + 1
        rest = [i for i in cl.ids if i != away]
        other = self.client(*rest)
        other.create("/a")
        other.create("/kids")
        c = self.client(away, *rest)
        data = c.get_w("/a")[2]
        kids = c.children_w("/kids")[2]
        exists = c.exists_w("/later")[2]
        cl.partition(rest, [away])
        other.set_data("/a", b"changed")
        other.create("/kids/k")
        other.create("/later")
        self.event(data, "changed", "/a")
        self.event(kids, "children", "/kids")
        self.event(exists, "created", "/later")
        eventually(lambda: c.connected_server in [cl.clients[i] for i in rest])
        cl.heal()

    def test_InFlightWriteDuringLeaderKill(self):
        cl = self.start()
        leader = cl.leader()
        c = self.client(leader, *(i for i in cl.ids if i != leader))
        c.create("/seq")
        paths = []
        with ThreadPoolExecutor(1) as pool:
            for i in range(200):
                if i == 100:
                    crash = pool.submit(cl.kill, leader)
                paths.append(c.create("/seq/n-", mode=SEQUENTIAL, timeout=10))
            crash.result()
        self.assertEqual(len(set(paths)), 200)
        self.assertCountEqual(paths, ["/seq/" + k for k in c.children("/seq")[0]])

    def test_ReconnectRacingExpiry(self):
        cl = self.start()
        observer = self.client()
        observer.ensure_path("/r")

        def trial(i):
            path = f"/r/{i}"
            with Client(cl.addresses(), session_timeout=2) as c:
                c.create(path, mode=EPHEMERAL)
                c.freeze(Random(i).uniform(1.7, 2.3))
                sleep(3)
                if c.state == "connected":
                    self.assertTrue(observer.exists(path)[0], path)
                else:
                    self.assertEqual(c.state, "expired")
                    eventually(lambda: not observer.exists(path)[0], 3)

        with ThreadPoolExecutor(30) as pool:
            list(pool.map(trial, range(30)))

    def test_MonotonicReadsAcrossServers(self):
        cl = self.start()
        cl.partition([1, 2], [3])
        c = self.client(1, 3)
        c.create("/v")
        for _ in range(5):
            c.set_data("/v", b"x")
        cl.kill(1)
        cl.heal()
        self.assertGreaterEqual(c.get("/v", timeout=20)[1]["Version"], 5)
        self.assertEqual(c.connected_server, cl.clients[3])

    def test_SyncThenGetIsFresh(self):
        self.start()
        a, b = self.client(1), self.client(3)
        a.create("/a")
        for i in range(20):
            v = a.set_data("/a", str(i).encode())["Version"]
            b.sync("/a")
            self.assertGreaterEqual(b.get("/a")[1]["Version"], v)

    def test_RetryAfterDroppedReplyCreatesOnce(self):
        cl = self.start()
        c = self.client(1, 2, 3)
        c.ensure_path("/q")
        node = cl.nodes[1]
        operate, replies = node.operate, []

        def drop(sid, req, notify, reply):
            if req["op"] == "create" and not replies:
                operate(sid, req, notify, replies.append)
                raise EOFError
            operate(sid, req, notify, reply)

        with patch.object(node, "operate", drop):
            path = c.create("/q/n-", mode=SEQUENTIAL)
        self.assertEqual(replies[0]["response"]["path"], path)
        self.assertEqual(c.children("/q")[0], [path[3:]])


class ResumeProtocol(EnsembleCase):
    def listener(self):
        s = socket.create_server(("127.0.0.1", 0))
        s.settimeout(10)
        self.addCleanup(s.close)
        return s

    def accept(self, listener, final=True):
        sock, _ = listener.accept()
        sock.settimeout(5)
        if final:
            listener.close()
        self.addCleanup(sock.close)
        reader = sock.makefile("rb")
        self.addCleanup(reader.close)
        return sock, reader, receive(reader)

    def resume(self, write):
        cl = self.start(1)
        server = self.listener()
        c = Client([cl.clients[1], server.getsockname()], fixed_order=True)
        self.addCleanup(c.abandon)
        seen = c.session_id
        if write:
            c.create("/v")
            seen = c.set_data("/v", b"x")["Mzxid"]
        cl.kill(1)
        sock, _, request = self.accept(server)
        self.assertEqual(request["sid"], c.session_id)
        self.assertGreaterEqual(request["seen"], seen)
        send(sock, dict(error="ErrSessionExpired"))
        self.assertTrue(c.expired.wait(5))

    def test_ReconnectSendsLastZxid(self):
        self.resume(True)

    def test_ConnectRemembersSessionIndex(self):
        self.resume(False)

    def fake_session(self, pool):
        first, second = self.listener(), self.listener()
        job = pool.submit(Client, [first.getsockname(), second.getsockname()], fixed_order=True)
        sock, reader, _ = self.accept(first)
        send(sock, dict(sid=7, timeout=5))
        c = job.result(timeout=5)
        self.addCleanup(c.abandon)
        return c, sock, reader, second

    def test_EventCountsForReconnectButNotForSetWatches(self):
        with ThreadPoolExecutor(1) as pool:
            c, sock, reader, second = self.fake_session(pool)
            for path in ("/a", "/b"):
                job = pool.submit(c.children_w, path)
                self.assertEqual(receive(reader)["path"], path)
                send(sock, dict(response=dict(zxid=10, children=[])))
                ch = job.result()[2]
                if path == "/a":
                    first = ch
            send(sock, dict(event=dict(type="children", path="/a", zxid=50)))
            sock.shutdown(socket.SHUT_RDWR)
            self.assertEqual(first.get(timeout=5)["path"], "/a")
            sock, reader, hello = self.accept(second)
            self.assertGreaterEqual(hello["seen"], 50)
            send(sock, dict(sid=7, timeout=5))
            watches = receive(reader)["watches"]
            self.assertEqual(watches["child"], ["/b"])
            self.assertLess(watches["zxid"], 50)
            send(sock, dict(response=dict(zxid=50)))

    def test_ReconnectNeedsSetWatchesAck(self):
        with ThreadPoolExecutor(1) as pool:
            c, sock, reader, second = self.fake_session(pool)
            job = pool.submit(c.get_w, "/x")
            self.assertTrue(receive(reader)["watch"])
            send(sock, dict(response=dict(zxid=10, data=encode_data(b"old"))))
            _, _, ch = job.result()
            sock.shutdown(socket.SHUT_RDWR)
            read = pool.submit(c.get, "/x", timeout=10)
            for fail in (True, False):
                sock, reader, _ = self.accept(second, final=not fail)
                send(sock, dict(sid=7, timeout=5))
                req = receive(reader)
                self.assertEqual(req["op"], "restore")
                self.assertEqual(req["watches"]["zxid"], 10)
                if fail:
                    send(sock, dict(response=dict(zxid=20, error="ErrNotReady")))
                else:
                    send(sock, dict(event=dict(type="changed", path="/x", zxid=20)))
                    send(sock, dict(response=dict(zxid=20)))
                    self.assertEqual(receive(reader)["op"], "get")
                    send(sock, dict(response=dict(zxid=20, data=encode_data(b"new"))))
            self.assertEqual(read.result()[0], b"new")
            self.assertEqual(ch.get_nowait()["type"], "changed")
