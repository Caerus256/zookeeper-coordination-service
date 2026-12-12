"""Data tree and replicated session checks."""
import random
import unittest

from zkcoord.state import BAD, EXPIRED, MISSING, State, encode_data, valid_path


class StateTests(unittest.TestCase):
    def setUp(self):
        self.state = State()
        self.sid = self.apply("open", timeout=5)["sid"]

    def apply(self, op, path="/", **kwargs):
        cmd = dict(op=op, path=path, stamp=1234, sid=getattr(self, "sid", 0),
                   data="", mode=0, version=-1)
        return self.state.apply(self.state.index + 1, {**cmd, **kwargs})

    def test_path_bytes_and_sequential_suffix(self):
        for path in ("", "a", "/a/", "/a//b", "/.", "/a/..", "/a\0b", "/" + "é"*512):
            self.assertFalse(valid_path(path), path)
        path = "/a" + "é"*511
        self.assertTrue(valid_path(path))
        self.assertEqual(self.apply("create", path, mode=2)["error"], BAD)
        self.assertEqual(self.apply("create", path)["path"], path)
        self.assertEqual(self.apply("create", "/")["error"], "ErrNodeExists")
        self.assertEqual(self.apply("delete", "/")["error"], BAD)
        self.assertEqual(self.apply("create", "/a/b")["error"], MISSING)

    def test_stat_versions_and_children(self):
        self.assertEqual(self.apply("create", "/q", data=encode_data(b"hi"))["stat"],
                         dict(Czxid=2, Mzxid=2, Pzxid=2, Ctime=1234, Mtime=1234, Version=0,
                              Cversion=0, DataLength=2, NumChildren=0, EphemeralOwner=0))
        first = self.apply("create", "/q/n-", mode=2)["path"]
        self.assertEqual(first, "/q/n-0000000000")
        self.apply("create", "/q/n-", mode=2)
        self.assertEqual(self.apply("delete", "/q")["error"], "ErrNotEmpty")
        self.assertEqual(self.apply("delete", first, version=1)["error"], "ErrBadVersion")
        self.apply("delete", first)
        self.assertEqual(self.apply("create", "/q/a-", mode=2)["path"], "/q/a-0000000003")
        self.assertEqual(self.state.read("children", "/q")["children"], ["a-0000000003", "n-0000000001"])
        st = self.apply("set", "/q", version=0, stamp=2345)["stat"]
        self.assertEqual([st[k] for k in ("Version", "Mzxid", "Mtime", "Pzxid", "Cversion", "NumChildren")],
                         [1, 9, 2345, 8, 4, 2])

    def test_replay_success_failure_zero_and_barriers(self):
        first = self.apply("create", "/q-", mode=2, seq=1)
        digest = self.state.digest()
        self.assertEqual(self.apply("create", "/q-", mode=2, seq=1), first)
        self.apply("sync")
        self.state.apply(5, None)
        self.assertEqual(self.state.digest(), digest)
        fail = self.apply("set", first["path"], version=1, seq=2)
        self.assertEqual(fail["error"], "ErrBadVersion")
        self.apply("set", first["path"])
        self.assertEqual(self.apply("set", first["path"], version=1, seq=2), fail)
        self.assertEqual(self.state.read("get", first["path"])["stat"]["Version"], 1)
        self.assertNotEqual(self.apply("create", "/z-", mode=2), self.apply("create", "/z-", mode=2))

    def test_expiry_deletes_only_owned_nodes_in_order(self):
        other = self.apply("open", timeout=2)["sid"]
        for path in ("/b", "/a", "/c"):
            self.apply("create", path, mode=1)
        self.assertEqual(self.apply("create", "/a/k")["error"], "ErrNoChildrenForEphemerals")
        self.apply("delete", "/c", sid=other)
        self.apply("create", "/c", sid=other)
        events = []
        for path in ("/a", "/b", "/c"):
            self.state.read("get", path, events.append)
            self.state.read("children", path, events.append)
        self.apply("close")
        ix = self.state.index
        self.assertEqual([(e["path"], e["zxid"]) for e in events], [("/a", ix), ("/b", ix)])
        self.assertEqual(self.state.read("children", "/")["children"], ["c"])
        self.assertEqual(self.state.nodes["/"].stat["Pzxid"], ix)
        self.assertEqual(self.apply("set", "/c")["error"], EXPIRED)
        self.assertEqual(self.apply("create", "/d", mode=1)["error"], EXPIRED)

    def test_restore_kinds_one_shot_and_unsubscribe(self):
        events = []
        self.apply("create", "/p")
        self.apply("create", "/p/k")
        self.apply("set", "/p")
        self.state.restore(dict(zxid=2, data=["/gone", "/p"], exist=["/p/k", "/later"],
                                child=["/p"]), events.append)
        self.assertEqual([e["type"] for e in events], ["deleted", "changed", "created", "children"])
        events.clear()
        self.state.restore(dict(zxid=4, child=["/p/k"]), events.append)
        self.state.read("exists", "/later", events.append)
        self.apply("create", "/later")
        self.apply("set", "/later")
        self.apply("set", "/p/k")
        self.apply("delete", "/p/k")
        self.assertEqual([e["type"] for e in events], ["created", "deleted"])
        self.state.read("get", "/p", events.append)
        self.state.forget(events.append)
        self.assertFalse(self.state.watches)

    def test_deterministic_replay(self):
        rng = random.Random(34)
        a, b = State(), State()
        for ix in range(1, 2001):
            cmd = dict(op=rng.choice(["create", "delete", "set"]), path="/x" + str(rng.randrange(20)),
                       stamp=ix, version=-1, mode=rng.randrange(4), sid=1, seq=ix, data=encode_data(str(ix).encode()))
            if ix == 1:
                cmd = dict(op="open", timeout=2)
            self.assertEqual(a.apply(ix, cmd), b.apply(ix, cmd))
        self.assertEqual(a.digest(), b.digest())
        a.apply(2001, dict(op="close", sid=1))
        self.assertNotEqual(a.digest(), b.digest())
