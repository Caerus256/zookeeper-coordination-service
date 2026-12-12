"""Protocol, CLI, benchmark and test-helper cases."""
from io import BytesIO
import socket
from time import monotonic
import unittest
from unittest.mock import patch

from zkcoord.bench import after_kill, summarize
from zkcoord.cli import main
from zkcoord.client import EPHEMERAL, EPHEMERAL_SEQUENTIAL, PERSISTENT, SEQUENTIAL, error_name
from zkcoord.raft import _json
from zkcoord.state import PATH_LIMIT, encode_data, split, valid_path
from zkcoord.testing import eq, eventually, no_err
from zkcoord.wire import receive, send


class Protocol(unittest.TestCase):
    def frames(self, *messages):
        a, b = socket.socketpair()
        with a, b, b.makefile("rb") as reader:
            for message in messages:
                send(a, message)
            return [receive(reader) for _ in messages]

    def test_CodecRoundTrip(self):
        hello = dict(connect=True, sid=7, timeout=5, seen=9)
        create = dict(xid=1, op="create", path="/a", data=encode_data(b"x"), mode=EPHEMERAL_SEQUENTIAL)
        self.assertEqual(self.frames(hello, create), [hello, create])

    def test_RecvAlwaysFreshValue(self):
        first, second = self.frames(dict(response=dict(xid=1, error="ErrNoNode", path="/x")),
                                    dict(response=dict(xid=2)))
        self.assertEqual(first["response"]["error"], "ErrNoNode")
        self.assertEqual(second["response"], {"xid": 2})

    def test_CommandEncodeDecode(self):
        cmd = dict(pid="2-1700000000-42", op="create", sid=5, seq=3, stamp=1234, path="/a",
                   data=encode_data(b"v"), version=7, mode=SEQUENTIAL, timeout=5)
        self.assertEqual(receive(BytesIO(_json(cmd)+b"\n")), cmd)

    def test_DecodeCommandRejectsGarbage(self):
        with self.assertRaises(ValueError):
            receive(BytesIO(b"\xff\x00\x13\n"))

    def test_ValidatePath(self):
        for path in ("/", "/a", "/a/b-0000000001", "/" + "x"*(PATH_LIMIT-1)):
            self.assertTrue(valid_path(path), path)
        for path in ("", "a", "/a/", "//a", "/a/./b", "/a/../b", "/a\x00", "/" + "x"*PATH_LIMIT):
            self.assertFalse(valid_path(path), path)

    def test_Split(self):
        self.assertEqual(split("/a/b"), ("/a", "b"))
        self.assertEqual(split("/a"), ("/", "a"))

    def test_ErrCodeString(self):
        self.assertEqual([error_name(i) for i in (0, 1, 8, 99)],
                         ["OK", "ErrNoNode", "ErrNotReady", "ErrCode(99)"])

    def test_CreateModeFlags(self):
        self.assertTrue(EPHEMERAL_SEQUENTIAL & EPHEMERAL)
        self.assertTrue(EPHEMERAL_SEQUENTIAL & SEQUENTIAL)
        self.assertFalse(PERSISTENT & EPHEMERAL)
        self.assertFalse(PERSISTENT & SEQUENTIAL)
        self.assertFalse(SEQUENTIAL & EPHEMERAL)


class BenchmarkCLI(unittest.TestCase):
    def test_Percentiles(self):
        self.assertEqual(summarize(range(100, 0, -1), 1), [50, 95, 99, 100, 50.5, 100.])

    def test_PercentilesSmall(self):
        self.assertEqual(summarize([7000], 1)[:3], [7000] * 3)

    def test_AfterKill(self):
        self.assertEqual(after_kill([(0, 5), (5, 10), (22, 27), (27, 450), (450, 455)], 25),
                         (425, 423))

    def test_FlagsAfterArguments(self):
        with patch("zkcoord.cli.data_cmd") as handler:
            for text in ("/config x -v 3", "-v 3 /config x", "/config -v 3 x"):
                self.assertEqual(main(["set", *text.split()]), 0)
                args = handler.call_args.args[0]
                self.assertEqual((args.path, args.data, args.v), ("/config", "x", 3))
            self.assertEqual(main(["set", "/n", "--", "-flag"]), 0)
            args = handler.call_args.args[0]
            self.assertEqual((args.path, args.data), ("/n", "-flag"))


class Helpers(unittest.TestCase):
    def test_EqPassesOnDeepEqualValues(self):
        eq(bytearray(b"ab"), bytearray(b"ab"))

    def test_EqFailsAndShowsGotAndWant(self):
        with self.assertRaisesRegex(AssertionError, "got 1.*want 2"):
            eq(1, 2)

    def test_NoErr(self):
        no_err(None)
        with self.assertRaisesRegex(AssertionError, "boom"):
            no_err(ValueError("boom"))

    def test_EventuallyReturnsOnceConditionHolds(self):
        calls = []

        def third():
            calls.append(1)
            return len(calls) == 3

        eventually(third, 1, "third call")
        self.assertEqual(len(calls), 3)

    def test_EventuallyFailsAfterTimeout(self):
        start = monotonic()
        with self.assertRaisesRegex(TimeoutError, "never true"):
            eventually(lambda: False, .05, "never true")
        self.assertGreaterEqual(monotonic()-start, .05)
