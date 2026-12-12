"""Client, server and session failure cases."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Event
import socket
import time
import unittest
from unittest.mock import patch

from zkcoord.client import Client, CoordinationError, EPHEMERAL, SEQUENTIAL
from zkcoord.server import parse_peers
from zkcoord.testing import InProcess, eventually
from zkcoord.wire import exchange, receive, send


class ServiceTests(unittest.TestCase):
    def ensemble(self, n=3, **options):
        self.cl = InProcess(n, **options)
        self.addCleanup(self.cl.close)
        return self.cl

    def client(self, first=1, **options):
        client = Client(self.cl.addresses(first), fixed_order=True, **options)
        self.addCleanup(client.abandon)
        return client

    def test_peer_config_and_bad_ports(self):
        for spec in ["1=x:1,1=x:2", "0=x:1", "-1=x:1", "x", "1=x:99999"]:
            with self.assertRaises(ValueError):
                parse_peers(spec)

    def test_custom_ports_forward_and_idle_session(self):
        cl = self.ensemble()
        follower = cl.leader() % 3 + 1
        with Client([cl.clients[follower]], session_timeout=.1, timeout=3) as c:
            self.assertEqual(c.timeout, 2.)
            c.create("/live", mode=EPHEMERAL)
            self.assertEqual(c.get("/live")[1]["EphemeralOwner"], c.session_id)
            time.sleep(2.35)
            self.assertTrue(c.exists("/live")[0])
        cl.wait_converged()
        for node in cl.nodes.values():
            self.assertNotIn("/live", node.state.nodes)
            self.assertNotIn(c.session_id, node.state.sessions)
        self.assertEqual(self.client(session_timeout=1000).timeout, 60.)

    def test_lost_reply_after_commit_creates_exactly_once(self):
        cl = self.ensemble()
        node = cl.nodes[1]
        c = self.client()
        sid = c.session_id
        operate = node.operate
        dropped = []

        def drop_once(sid, req, notify, reply):
            if req["op"] == "create" and not dropped:
                operate(sid, req, notify, dropped.append)
                raise EOFError
            operate(sid, req, notify, reply)

        with patch.object(node, "operate", drop_once):
            path = c.create("/x-", mode=SEQUENTIAL)
        self.assertEqual(path, dropped[0]["response"]["path"])
        self.assertEqual(c.children("/")[0], ["x-0000000000"])
        self.assertEqual(c.session_id, sid)
        self.assertNotEqual(c.connected_server, cl.clients[1])

    def test_expiry_is_terminal_and_notifies_watches(self):
        cl = self.ensemble()
        c = self.client(session_timeout=2.)
        observer = self.client(2)
        c.create("/owned", mode=EPHEMERAL)
        _, _, watch = c.exists_w("/absent")
        observer.sync()
        _, _, deleted = observer.get_w("/owned")
        c.freeze(2.65)
        self.assertEqual(deleted.get(timeout=4)["type"], "deleted")
        self.assertTrue(c.expired.wait(3))
        self.assertEqual(watch.get(timeout=1)["type"], "expired")
        with self.assertRaisesRegex(CoordinationError, "session expired"):
            c.get("/")
        cl.wait_converged()
        for node in cl.nodes.values():
            self.assertNotIn(c.session_id, node.state.sessions)

    def test_raw_fifo_event_before_new_read_and_stale_resume(self):
        cl = self.ensemble(1)
        addr = cl.clients[1]
        with closing(socket.create_connection(addr, timeout=3)) as sock, sock.makefile("rb") as reader:
            send(sock, dict(connect=True))
            sid = receive(reader)["sid"]
            for req in [dict(op="create", path="/k", seq=1),
                        dict(op="get", path="/k", watch=True),
                        dict(op="set", path="/k", seq=2), dict(op="get", path="/k")]:
                send(sock, req)
            self.assertEqual(receive(reader)["response"]["path"], "/k")
            self.assertEqual(receive(reader)["response"]["stat"]["Version"], 0)
            self.assertEqual(receive(reader)["event"]["type"], "changed")
            self.assertEqual(receive(reader)["response"]["stat"]["Version"], 1)
            self.assertEqual(receive(reader)["response"]["stat"]["Version"], 1)
        self.assertEqual(exchange(addr, dict(connect=True, sid=sid, seen=1000), 2)["error"], "ErrNotReady")
        self.assertEqual(exchange(addr, dict(connect=True, sid=1))["error"], "ErrSessionExpired")

    def test_watch_restore_and_monotonic_reads_after_partition(self):
        cl = self.ensemble()
        old = cl.leader()
        c, writer = self.client(old), self.client(old % 3 + 1)
        c.create("/p")
        sid = c.session_id
        _, _, data = c.get_w("/p")
        _, _, child = c.children_w("/p")
        _, _, exists = c.exists_w("/p/k")
        c.freeze(1.2)
        cl.partition([old])
        eventually(lambda: not cl.nodes[old].info()["serving"])
        writer.set_data("/p", b"v1")
        writer.create("/p/k")
        for watch, kind in [(data, "changed"), (child, "children"), (exists, "created")]:
            self.assertEqual(watch.get(timeout=5)["type"], kind)
            self.assertTrue(watch.empty())
        self.assertEqual(c.get("/p")[0], b"v1")
        self.assertEqual(c.session_id, sid)
        cl.heal()
        cl.wait_converged()

    def test_stalled_consumer_does_not_block_apply(self):
        cl = self.ensemble(1)
        node = cl.nodes[1]
        writer = self.client()
        stalled, release = Event(), Event()

        def block_events(sock, frame):
            if "event" in frame:
                stalled.set()
                release.wait(10)
            send(sock, frame)

        with closing(socket.create_connection(cl.clients[1], timeout=4)) as raw, raw.makefile("rb") as reader:
            send(raw, dict(connect=True, timeout=30))
            sid = receive(reader)["sid"]
            for i in range(1050):
                send(raw, dict(op="exists", path=f"/w{i}", watch=True))
                self.assertFalse(receive(reader)["response"]["exists"])
            with patch("zkcoord.server.send", block_events):
                try:
                    writer.create("/w0")
                    self.assertTrue(stalled.wait(2))
                    for i in range(1, 1050):
                        writer.create(f"/w{i}", timeout=3)
                    eventually(lambda: sid not in node.links, 2)
                    self.assertTrue(writer.exists("/w1049")[0])
                    self.assertEqual(node.info()["watches"], 0)
                finally:
                    release.set()

    def test_event_progress_does_not_skip_other_restore_events(self):
        self.ensemble(1)
        c = self.client()
        _, _, watch = c.exists_w("/missing")
        before = c.last_zxid
        with c.lock:
            c._event(dict(type="created", path="/missing", zxid=before + 1))
            self.assertEqual(c.seen_zxid, before + 1)
            self.assertEqual(c.last_zxid, before)
        self.assertEqual(watch.get(timeout=1)["type"], "created")

    def test_slow_state_subscriber_and_call_deadlines(self):
        self.ensemble(1)
        c = self.client()
        states = c.watch_state()
        for _ in range(20):
            c._state("disconnected")
            c._state("connected")
        self.assertEqual(states.qsize(), 16)
        with ThreadPoolExecutor(1) as pool, c.lock:
            pending = pool.submit(c.get, "/", timeout=.1)
            eventually(pending.done, .5)
            with self.assertRaises(TimeoutError):
                pending.result()
        with self.assertRaisesRegex(CoordinationError, "bad arguments"):
            c.create("/big", b"a" * (7 << 20), timeout=.25)
        self.assertTrue(c.exists("/")[0])

    def test_replicas_converge_3_4_5(self):
        for n in (3, 4, 5):
            with self.subTest(n=n), InProcess(n) as cl:
                clients = []
                try:
                    for i in cl.ids:
                        clients.append(Client([cl.clients[i]]))
                    for i in range(100):
                        c = clients[i % n]
                        path = f"/key-{i}"
                        c.create(path)
                        c.set_data(path, b"v1", version=0)
                        self.assertEqual(c.get(path)[1]["Version"], 1)
                        c.delete(path, version=1)
                        self.assertFalse(c.exists(path)[0])
                    cl.wait_converged()
                finally:
                    for c in clients:
                        c.abandon()
