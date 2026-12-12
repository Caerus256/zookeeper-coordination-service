"""Direct tree, replicated session and one-shot watch contracts."""
from concurrent.futures import ThreadPoolExecutor
from random import Random
from threading import Barrier, Event
import unittest
from unittest.mock import patch

from zkcoord.state import BAD, DATA_LIMIT, EXPIRED, MISSING, State, encode_data


def command(op, path="/", **fields):
    return dict(dict(op=op, sid=1, path=path, seq=0, timeout=5, stamp=1000,
                     mode=0, data="", version=-1), **fields)


class Tree(unittest.TestCase):
    def setUp(self):
        self.s = State()
        self.s.apply(1, command("open"))

    def run_op(self, op, path="/", *, ix=None, **fields):
        return self.s.apply(ix or self.s.index+1, command(op, path, **fields))

    def create(self, path, **fields):
        return self.run_op("create", path, **fields)["path"]

    def stat(self, path):
        return self.s.read("exists", path)["stat"]

    def test_CreateSetsStat(self):
        self.assertEqual(self.create("/a", ix=7, data=encode_data(b"x")), "/a")
        self.assertEqual(self.stat("/a"), dict(Czxid=7, Mzxid=7, Pzxid=7, Ctime=1000, Mtime=1000,
                         Version=0, Cversion=0, EphemeralOwner=0, NumChildren=0, DataLength=1))
        root = self.stat("/")
        self.assertEqual((root["Cversion"], root["Pzxid"], root["NumChildren"]), (1, 7, 1))

    def test_CreateErrors(self):
        self.create("/a")
        for path, data, error in [("/x/y", b"", MISSING), ("/a", b"", "ErrNodeExists"),
                                  ("/big", b"x"*(DATA_LIMIT+1), BAD), ("bad", b"", BAD)]:
            self.assertEqual(self.run_op("create", path, data=encode_data(data))["error"], error)

    def test_SequentialNames(self):
        self.create("/q")
        for i in (0, 1):
            self.assertEqual(self.create("/q/n-", mode=2), f"/q/n-{i:010d}")
        self.assertEqual(self.run_op("delete", "/q/n-0000000000"), {})
        self.assertEqual(self.create("/q/n-", mode=2), "/q/n-0000000003")

    def test_EphemeralOwnerAndNoChildren(self):
        self.run_op("open", ix=42)
        self.create("/e", sid=42, mode=1)
        self.assertEqual(self.stat("/e")["EphemeralOwner"], 42)
        self.assertEqual(self.run_op("create", "/e/c")["error"], "ErrNoChildrenForEphemerals")

    def test_SetDataVersions(self):
        self.create("/a")
        zxid = self.stat("/")["Pzxid"]
        self.assertEqual(self.run_op("set", "/a", version=1)["error"], "ErrBadVersion")
        st = self.run_op("set", "/a", data=encode_data(b"hi"), version=0, stamp=3000)["stat"]
        self.assertEqual((st["Version"], st["Mzxid"], st["Mtime"], st["DataLength"]), (1, 4, 3000, 2))
        self.assertEqual(self.run_op("set", "/a")["stat"]["Version"], 2)
        self.assertEqual(self.stat("/")["Pzxid"], zxid)
        self.assertEqual(self.run_op("set", "/absent")["error"], MISSING)

    def test_Delete(self):
        self.create("/p")
        self.create("/p/c")
        before = self.stat("/p")
        for p, version, code in [("/p", -1, "ErrNotEmpty"), ("/", -1, BAD),
                                 ("/p/c", 5, "ErrBadVersion"), ("/nope", -1, MISSING)]:
            self.assertEqual(self.run_op("delete", p, version=version)["error"], code)
        self.assertEqual(self.run_op("delete", "/p/c", version=0), {})
        st = self.stat("/p")
        self.assertEqual((st["Cversion"], st["Pzxid"], st["NumChildren"]),
                         (before["Cversion"] + 1, 8, before["NumChildren"] - 1))
        self.assertEqual(self.s.read("get", "/p/c")["error"], MISSING)

    def test_ChildrenSorted(self):
        for k in "cab":
            self.create("/"+k)
        reply = self.s.read("children", "/")
        self.assertEqual(reply["children"], ["a", "b", "c"])
        self.assertEqual(reply["stat"]["NumChildren"], 3)
        self.assertEqual(self.s.read("children", "/missing")["error"], MISSING)

    def test_Digest(self):
        a, b = State(), State()
        for s in (a, b):
            s.apply(1, command("open"))
            s.apply(2, command("create", "/a"))
            s.apply(3, command("create", "/a/b", mode=2))
        self.assertEqual(a.digest(), b.digest())
        b.apply(4, command("set", "/a", data=encode_data(b"x")))
        self.assertNotEqual(a.digest(), b.digest())

    def test_CreateCopiesData(self):
        buf = bytearray(b"orig")
        self.create("/a")
        self.run_op("set", "/a", data=encode_data(buf))
        buf[0] = 0
        self.assertEqual(self.s.read("get", "/a")["data"], encode_data(b"orig"))

    def test_CreateSessionIDIsIndex(self):
        s = State()
        for ix, timeout in ((5, 5), (9, 2)):
            self.assertEqual(s.apply(ix, command("open", timeout=timeout)), {"sid": ix})
        self.assertEqual(sorted((i, v["timeout"]) for i, v in s.sessions.items()), [(5, 5), (9, 2)])

    def test_EphemeralNeedsLiveSession(self):
        self.assertEqual(self.run_op("create", "/e", sid=99, mode=1)["error"], EXPIRED)
        self.assertFalse(self.s.read("exists", "/e")["exists"])

    def test_CloseSessionDeletesEphemerals(self):
        self.create("/a")
        paths = ["/a/e2", "/a/e1"]
        for p in paths:
            self.create(p, mode=1)
        events = []
        before = self.s.read("children", "/a", events.append)["stat"]
        for p in paths:
            self.s.read("get", p, events.append)
        self.assertEqual(self.run_op("close", ix=9), dict(sid=1))
        self.assertNotIn(1, self.s.sessions)
        self.assertEqual(self.s.read("children", "/a")["children"], [])
        self.assertEqual(self.stat("/a")["Pzxid"], 9)
        self.assertEqual(self.stat("/a")["Cversion"], before["Cversion"]+2)
        self.assertEqual([(e["type"], e["path"], e["zxid"]) for e in events],
                         [("deleted", "/a/e1", 9), ("children", "/a", 9), ("deleted", "/a/e2", 9)])

    def test_DuplicateSeqReturnsCachedResult(self):
        self.create("/q", seq=1)
        first = self.run_op("create", "/q/n-", mode=2, seq=2)
        self.assertEqual(first["path"], "/q/n-0000000000")
        before = self.s.digest()
        self.assertEqual(self.run_op("create", "/q/n-", mode=2, seq=2), first)
        self.assertEqual(self.s.digest(), before)
        self.assertEqual(self.stat("/q")["NumChildren"], 1)

    def test_DuplicateOfFailedWrite(self):
        self.create("/a", seq=1)
        for v in (5, 0):
            self.assertEqual(self.run_op("set", "/a", seq=2, version=v)["error"], "ErrBadVersion")
        self.assertEqual(self.stat("/a")["Version"], 0)

    def test_SeqZeroIsNotDeduplicated(self):
        for p in ("/x", "/y"):
            self.assertEqual(self.create(p, seq=0), p)
        self.assertEqual(self.s.read("children", "/")["children"], ["x", "y"])

    def test_WriteAfterCloseFails(self):
        self.create("/a", seq=1)
        self.run_op("close")
        self.assertEqual(self.run_op("set", "/a", data="eA==", seq=2)["error"], EXPIRED)
        self.assertEqual(self.s.read("get", "/a")["data"], "")

    def test_CloseSessionSkipsNodesDeletedByOthers(self):
        self.run_op("open")
        self.create("/e", mode=1)
        self.assertEqual(self.run_op("delete", "/e", sid=2), {})
        self.create("/e", sid=2)
        self.run_op("close")
        self.assertEqual(self.stat("/e")["EphemeralOwner"], 0)

    def test_NoopAndSync(self):
        self.create("/a")
        digest = self.s.digest()
        self.s.apply(10, None)
        self.run_op("sync")
        self.assertEqual((self.s.index, self.s.digest()), (11, digest))

    def test_LeaderTimestampUsed(self):
        self.create("/a", stamp=1234)
        st = self.stat("/a")
        self.assertEqual((st["Ctime"], st["Mtime"], st["Czxid"]), (1234, 1234, 2))

    def test_SetWatchesRules(self):
        for p in ("/d", "/c", "/c/x"):
            self.create(p)
        self.run_op("set", "/d")
        for kind, path, before, expected in [
                ("data", "/gone", 5, "deleted"), ("data", "/d", 4, "changed"),
                ("exist", "/d", 5, "created"), ("child", "/gone", 5, "deleted"),
                ("child", "/c", 3, "children")]:
            events = []
            self.s.restore({"zxid": before, kind: [path]}, events.append)
            self.assertEqual(events, [dict(type=expected, path=path, zxid=5)])
        later = []
        self.s.restore(dict(zxid=5, data=["/d"], exist=["/new"], child=["/c"]), later.append)
        self.assertEqual(later, [])
        self.run_op("set", "/d")
        self.create("/new")
        self.create("/c/y")
        self.assertEqual([e["type"] for e in later], ["changed", "created", "children"])

    def test_Determinism(self):
        a, b, rng, seq = State(), State(), Random(12), {}
        for i in range(1, 2001):
            n = rng.randrange(100)
            if not seq or n < 5:
                cmd = command("open")
                seq[i] = 0
            elif n < 9:
                sid = rng.choice(list(seq))
                del seq[sid]
                cmd = command("close", sid=sid)
            else:
                sid = rng.choice(list(seq))
                seq[sid] += 1
                op = rng.choice(["create"]*5 + ["set"]*3 + ["delete"]*2)
                path = rng.choice(["/p", "/p/a", "/p/b", "/q", "/q/n-", "/r"])
                cmd = command(op, path, sid=sid, seq=seq[sid], mode=rng.randrange(4),
                              version=rng.randrange(-1, 2) if op == "set" else -1,
                              data=encode_data(str(i).encode()), stamp=rng.randrange(1000000))
            self.assertEqual(a.apply(i, cmd.copy()), b.apply(i, cmd.copy()), i)
        self.assertEqual(a.index, 2000)
        self.assertEqual(a.digest(), b.digest())

    def test_NoLostWatchUnderConcurrentWrites(self):
        self.create("/a")
        barrier = Barrier(2)

        def write(ix):
            barrier.wait(2)
            self.s.apply(ix, command("set", "/a", seq=ix-1))

        with ThreadPoolExecutor(1) as pool:
            for ix in range(3, 1003):
                events = []
                job = pool.submit(write, ix)
                barrier.wait(2)
                seen = self.s.read("get", "/a", events.append)["stat"]["Version"]
                job.result()
                self.assertTrue(seen == self.stat("/a")["Version"] or events, ix)

    def test_WriteCannotLandBetweenReadAndWatch(self):
        self.create("/a")
        started, finished = Event(), Event()
        register = self.s.watch
        events = []

        def write():
            started.set()
            self.run_op("set", "/a")
            finished.set()

        def intercept(*args):
            pool.submit(write)
            self.assertTrue(started.wait(1))
            self.assertFalse(finished.wait(.05))
            register(*args)

        with ThreadPoolExecutor(1) as pool, patch.object(self.s, "watch", intercept):
            self.assertEqual(self.s.read("get", "/a", events.append)["stat"]["Version"], 0)
        self.assertTrue(finished.is_set())
        self.assertEqual(events, [dict(type="changed", path="/a", zxid=3)])


class WatchManager(unittest.TestCase):
    def setUp(self):
        self.s = State()
        self.s.index = 5
        self.a, self.b = [], []

    def test_DataWatchFiresOnce(self):
        self.s.watch("data", "/a", self.a.append)
        self.s.trigger("/a", "changed")
        self.s.trigger("/a", "changed")
        self.assertEqual(self.a, [dict(type="changed", path="/a", zxid=5)])

    def test_CreatedFiresDataWatch(self):
        self.s.index = 1
        self.s.watch("data", "/a", self.a.append)
        self.s.trigger("/a", "created")
        self.assertEqual(self.a, [dict(type="created", path="/a", zxid=1)])

    def test_DeleteFiresDataAndChild(self):
        self.s.watch("data", "/a", self.a.append)
        self.s.watch("child", "/a", self.b.append)
        self.s.trigger("/a", "deleted")
        self.assertEqual(self.a, [dict(type="deleted", path="/a", zxid=5)])
        self.assertEqual(self.b, self.a)

    def test_ChildrenChangedOnlyChild(self):
        self.s.watch("data", "/a", self.a.append)
        self.s.watch("child", "/a", self.b.append)
        self.s.trigger("/a", "children")
        self.assertFalse(self.a)
        self.assertEqual(len(self.b), 1)
        self.assertEqual(len(self.s.watches), 1)

    def test_DuplicateRegistrationCoalesces(self):
        for _ in range(2):
            self.s.watch("data", "/a", self.a.append)
        self.s.trigger("/a", "changed")
        self.assertEqual(len(self.a), 1)

    def test_RemoveWatcher(self):
        self.s.watch("data", "/a", self.a.append)
        self.s.watch("child", "/b", self.a.append)
        self.assertEqual(len(self.s.watches), 2)
        self.s.forget(self.a.append)
        self.s.trigger("/a", "changed")
        self.assertFalse(self.s.watches)
        self.assertFalse(self.a)

    def test_WatchesArePerPath(self):
        self.s.watch("data", "/a", self.a.append)
        self.s.trigger("/b", "changed")
        self.assertFalse(self.a)
        self.assertEqual(len(self.s.watches), 1)

    def test_DeleteNotifiesWatcherOnce(self):
        for kind in ("data", "child"):
            self.s.watch(kind, "/a", self.a.append)
        self.s.trigger("/a", "deleted")
        self.assertEqual(len(self.a), 1)
        self.assertFalse(self.s.watches)
