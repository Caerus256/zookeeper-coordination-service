"""Shared TCP fixtures for cluster and client tests."""
import socket
import unittest

from zkcoord.client import Client, CoordinationError
from zkcoord.testing import InProcess
from zkcoord.wire import receive, send


class EnsembleCase(unittest.TestCase):
    def start(self, n=3, **options):
        self.cl = InProcess(n, **options)
        self.addCleanup(self.cl.close)
        return self.cl

    def client(self, *ids, timeout=5):
        addresses = [self.cl.clients[i] for i in ids] or self.cl.addresses()
        c = Client(addresses, fixed_order=bool(ids), session_timeout=timeout)
        self.addCleanup(c.abandon)
        return c

    def error(self, code, fn, *args):
        with self.assertRaises(CoordinationError) as seen:
            fn(*args)
        self.assertEqual(seen.exception.code, code)

    def raw(self, node=1, **hello):
        r = Raw(self.cl.clients[node], **hello)
        self.addCleanup(r.close)
        return r


class Raw:
    def __init__(self, address, **hello):
        self.sock = socket.create_connection(address, timeout=5)
        self.reader = self.sock.makefile("rb")
        self.events = []
        try:
            send(self.sock, dict(connect=True, **hello))
            self.hello = receive(self.reader)
            self.sid = self.hello.get("sid")
        except BaseException:
            self.close()
            raise

    def send(self, op, path="/", **fields):
        send(self.sock, dict(op=op, path=path, **fields))

    def frame(self):
        return receive(self.reader)

    def call(self, op, path="/", **fields):
        self.send(op, path, **fields)
        while True:
            frame = self.frame()
            if "response" in frame:
                return frame["response"]
            self.events.append(frame["event"])

    def close(self):
        self.reader.close()
        self.sock.close()
