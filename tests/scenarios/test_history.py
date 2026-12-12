"""Check register histories, monotonic reads and watches during failures."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from queue import Empty
from random import Random
from threading import Event
from time import monotonic, monotonic_ns, sleep
import unittest

from test_linear import version_order
from zkcoord.client import Client, CoordinationError
from zkcoord.testing import InProcess, eventually

FOREVER = float("inf")


def legal(history):
    """Resolve missing versions only with pending writes that could produce them."""
    pending = [r for r in history if r[1] == FOREVER]
    known = [r for r in history if r[1] != FOREVER]
    versions = {0}
    end = 0
    for _, _, op, _, value in known:
        if op == "read":
            end = max(end, value[1])
        elif type(value) is int:
            versions.add(value)
            end = max(end, value)
    gaps = [v for v in range(1, end + 1) if v not in versions]
    if len(gaps) > len(pending):
        return False

    def resolve(index, remaining):
        if index == len(gaps):
            if version_order(known, initial=b""):
                return True
            # A final failed CAS may require an unobserved last write.
            if not any(r[4] == "ErrBadVersion" and r[3][1] == end for r in known):
                return False
            return any(version_order(known + [(*r[:4], end + 1)], initial=b"") for r in remaining)
        for i, row in enumerate(remaining):
            known.append((*row[:4], gaps[index]))
            if resolve(index + 1, remaining[:i] + remaining[i+1:]):
                return True
            known.pop()
        return False

    return resolve(0, pending)


@contextmanager
def faults(cl, seconds, seed):
    """Keep a majority reachable while dropping links and restarting replicas."""
    done = Event()
    rng = Random(seed)

    def disrupt():
        ids = set(cl.ids)
        limit = (len(ids) - 1) // 2
        down = set()
        until = monotonic() + seconds
        try:
            while (left := until - monotonic()) > 0:
                if done.wait(min(left, rng.uniform(.8, 1.2))) or monotonic() >= until:
                    break
                action = rng.randrange(4)
                if action == 0 and len(down) < limit:
                    cl.partition(rng.sample(sorted(ids - down), rng.randint(1, limit-len(down))))
                elif action == 2 and len(down) < limit:
                    cl.heal()
                    victim = rng.choice(sorted(ids - down))
                    cl.kill(victim)
                    down.add(victim)
                elif action == 3 and down:
                    cl.restart(down.pop())
                else:
                    cl.heal()
        finally:
            cl.heal()
            for i in down:
                cl.restart(i)
            done.set()

    with ThreadPoolExecutor(1) as pool:
        job = pool.submit(disrupt)
        try:
            yield done
        finally:
            done.set()
            job.result()


class Histories(unittest.TestCase):
    def test_ModelAcceptsLegalHistory(self):
        rows = [(0, 10, "write", (b"a", -1), 1), (5, 8, "read", None, (b"", 0)),
                (20, 30, "write", (b"b", 1), 2),
                (31, FOREVER, "write", (b"lost?", -1), None)]
        self.assertTrue(legal(rows + [(40, 50, "read", None, (b"b", 2))]))
        self.assertTrue(legal(rows + [(40, 50, "read", None, (b"lost?", 3))]))

    def test_ModelRejectsStaleRead(self):
        self.assertFalse(legal([(0, 10, "write", (b"a", -1), 1), (20, 30, "read", None, (b"", 0))]))

    def test_ModelRejectsDoubleApply(self):
        self.assertFalse(legal([(0, 10, "write", (b"a", -1), 1), (20, 30, "read", None, (b"a", 2))]))

    def workload(self, n, plain):
        with InProcess(n) as cl:
            with Client(cl.addresses()) as init:
                init.create("/reg")

            def run(i):
                rng = Random(i + 7)
                c = Client(cl.addresses(i % n + 1), fixed_order=True)
                high = count = 0
                rows = []
                try:
                    while not done.is_set():
                        op = ("set", "read")[count % 2] if plain else rng.choice(("set", "cas", "read"))
                        data = f"c{i}-{count}".encode()
                        count += 1
                        expected = high + rng.randrange(2) if op == "cas" else -1
                        start = monotonic_ns()
                        try:
                            if op == "read":
                                if not plain:
                                    c.sync("/reg", timeout=5)
                                value, meta = c.get("/reg", timeout=5)
                                v = meta["Version"]
                                rows.append((start, monotonic_ns(), "read", None, (value, v)))
                            else:
                                v = c.set_data("/reg", data, expected, timeout=5)["Version"]
                                rows.append((start, monotonic_ns(), "write", (data, expected), v))
                            self.assertGreaterEqual(v, high)
                            high = v
                        except (TimeoutError, CoordinationError) as exc:
                            code = getattr(exc, "code", None)
                            if code == "ErrBadVersion" and op == "cas":
                                rows.append((start, monotonic_ns(), "write", (data, expected), code))
                            elif code in (None, "ErrClosed", "ErrSessionExpired"):
                                if op != "read":
                                    rows.append((start, FOREVER, "write", (data, expected), None))
                                if code:
                                    c.abandon()
                                    c = Client(cl.addresses())
                                    high = 0
                            else:
                                raise
                        if not plain:
                            sleep(rng.randrange(3) / 1000)
                    return rows
                finally:
                    c.abandon()

            with ThreadPoolExecutor(5) as pool, faults(cl, 30, 61 + n + plain) as done:
                histories = list(pool.map(run, range(5)))
            for history in histories:
                self.assertTrue(any(row[2] == "read" for row in history))
                self.assertTrue(any(type(row[4]) is int for row in history))
            if not plain:
                history = [r for h in histories for r in h]
                self.assertTrue(legal(history), f"illegal history, n={n}, operations={len(history)}")

    def test_LinearizableUnderFaults(self):
        for n in (5, 3):
            with self.subTest(n=n):
                self.workload(n, False)

    def test_PlainReadsMonotonicPerClient(self):
        self.workload(5, True)

    def test_NoLostWatchUnderFaults(self):
        with InProcess(5) as cl, Client(cl.addresses()) as writer:
            writer.create("/reg")
            seen = [-1] * 3
            quit_watch = Event()

            def watch(i):
                c = Client(cl.addresses(i+1), fixed_order=True)
                try:
                    while not quit_watch.is_set():
                        try:
                            _, st, channel = c.get_w("/reg", timeout=5)
                        except TimeoutError:
                            continue
                        except CoordinationError as exc:
                            self.assertEqual(exc.code, "ErrSessionExpired")
                            c.abandon()
                            c = Client(cl.addresses())
                            continue
                        seen[i] = max(seen[i], st["Version"])
                        while not quit_watch.is_set():
                            try:
                                channel.get(timeout=.1)
                                break
                            except Empty:
                                pass
                finally:
                    c.abandon()

            with ThreadPoolExecutor(3) as pool:
                jobs = [pool.submit(watch, i) for i in range(3)]
                try:
                    with faults(cl, 20, 34) as stop:
                        while not stop.wait(.02):
                            writer.set_data("/reg", b"x", timeout=5)
                    writer.sync("/reg")
                    final = writer.get("/reg")[1]["Version"]
                    self.assertGreater(final, 0)
                    eventually(lambda: min(seen) >= final, 15)
                finally:
                    quit_watch.set()
                for job in jobs:
                    job.result()
