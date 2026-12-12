"""Small exact check of concurrent writes and Sync/read observations."""
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import heapq
import os
import random
from threading import Event
from threading import Barrier
import time
import unittest

from zkcoord.client import Client, CoordinationError
from zkcoord.cluster import Cluster, local_ports
from zkcoord.testing import InProcess
from tempfile import TemporaryDirectory


def accepts(history):
    before = [sum(1 << j for j, b in enumerate(history) if b[1] < a[0]) for a in history]
    done = (1 << len(history)) - 1

    @lru_cache(None)
    def visit(mask, value, version):
        if mask == done:
            return True
        for i, (_, _, op, arg, observed) in enumerate(history):
            bit = 1 << i
            if mask & bit or before[i] & ~mask:
                continue
            if op == "read":
                if observed == (value, version) and visit(mask | bit, value, version):
                    return True
            else:
                data, expect = arg
                if expect in (-1, version):
                    if observed == version + 1 and visit(mask | bit, data, version + 1):
                        return True
                elif observed == "ErrBadVersion" and visit(mask | bit, value, version):
                    return True
        return False

    return visit(0, b"initial", 0)


def version_order(history, initial=b"initial"):
    """Exact check for complete histories on a single versioned register.

    Every successful write fixes its own position. Rank 2*v-1 writes version
    v and rank 2*v reads it. A failed CAS can occupy any read slot except its
    expected version. At each call choose the earliest possible slot after
    all operations that have already returned. This leaves maximal freedom
    for every later call. Unknown outcomes fail the test at the worker.
    """
    values = {0: initial}
    for _, _, op, arg, result in history:
        if op == "write" and result != "ErrBadVersion":
            data, expected = arg
            if type(result) is not int or result in values or expected not in (-1, result - 1):
                return False
            values[result] = data
    if set(values) != set(range(len(values))):
        return False
    pending = []
    floor = 0
    for start, finish, op, arg, result in sorted(history, key=lambda r: r[0]):
        while pending and pending[0][0] < start:
            floor = max(floor, heapq.heappop(pending)[1])
        if op == "read":
            data, version = result
            if version not in values or values[version] != data:
                return False
            rank = 2 * version
        elif result == "ErrBadVersion":
            expected = arg[1]
            version = (floor + 1) // 2
            if version == expected:
                version += 1
            if expected == -1 or version not in values:
                return False
            rank = 2 * version
        else:
            rank = 2 * result - 1
        if rank < floor:
            return False
        heapq.heappush(pending, (finish, rank))
    return True


class LinearTests(unittest.TestCase):
    def test_version_checker_matches_exhaustive_checker(self):
        rng = random.Random(17)
        for _ in range(500):
            history = []
            for i in range(5):
                start = rng.randrange(7)
                end = start + rng.randrange(1, 6)
                value = rng.choice([b"initial", b"a", b"b"])
                version = rng.randrange(3)
                if rng.randrange(2):
                    history.append((start, end, "read", None, (value, version)))
                else:
                    result = rng.choice([1, 2, "ErrBadVersion"])
                    history.append((start, end, "write", (value, version-1), result))
            self.assertEqual(accepts(history), version_order(history), history)

    def test_under_partitions_and_restarts(self):
        duration = float(os.environ.get("LIN_SECONDS", 3))
        for n in (3, 5):
            with self.subTest(n=n), InProcess(n) as cl:
                clients = []
                stop = Event()
                try:
                    for i in range(5):
                        clients.append(Client(cl.addresses(i % n + 1), fixed_order=True))
                    clients[0].create("/reg", b"initial")

                    def worker(i):
                        c = clients[i]
                        rng = random.Random(i)
                        high = 0
                        log = []
                        while not stop.is_set():
                            op = rng.choice(("set", "cas", "read"))
                            start = time.monotonic_ns()
                            if op == "read":
                                c.sync()
                                value, meta = c.get("/reg")
                                result = value, meta["Version"]
                                log.append((start, time.monotonic_ns(), "read", None, result))
                                self.assertGreaterEqual(result[1], high)
                                high = result[1]
                            else:
                                expected = -1 if op == "set" else high + rng.randrange(2)
                                value = f"{i}-{len(log)}".encode()
                                try:
                                    result = c.set_data("/reg", value, expected)["Version"]
                                    self.assertGreater(result, high)
                                    high = result
                                except CoordinationError as exc:
                                    self.assertEqual(exc.code, "ErrBadVersion")
                                    result = exc.code
                                log.append((start, time.monotonic_ns(), "write", (value, expected), result))
                            # Plain reads need only be monotone in this session.
                            plain = c.get("/reg")[1]["Version"]
                            self.assertGreaterEqual(plain, high)
                            high = plain
                            time.sleep(rng.random() * .005)
                        return log

                    with ThreadPoolExecutor(5) as pool:
                        futures = [pool.submit(worker, i) for i in range(5)]
                        try:
                            until = time.monotonic() + duration
                            while time.monotonic() < until:
                                old = cl.leader()
                                cl.partition([old])
                                time.sleep(.8)
                                cl.heal()
                                time.sleep(.4)
                                victim = cl.leader()
                                cl.kill(victim)
                                time.sleep(.65)
                                cl.restart(victim)
                                time.sleep(.45)
                        finally:
                            cl.heal()
                            stop.set()
                        logs = [job.result() for job in futures]
                    self.assertTrue(all(logs))
                    history = [row for log in logs for row in log]
                    self.assertTrue(version_order(history), f"{n} replicas, {len(history)} operations")
                    clients[0].sync()
                    version = clients[0].get("/reg")[1]["Version"]
                    self.assertEqual(version, sum(row[2] == "write" and type(row[4]) is int for row in history))
                    cl.wait_converged()
                finally:
                    for client in clients:
                        client.abandon()

    def test_checker_rejects_stale_read(self):
        self.assertFalse(accepts([(1, 2, "write", (b"next", -1), 1),
                                  (3, 4, "read", None, (b"initial", 0))]))

    def test_concurrent_cas_and_sync_reads(self):
        with TemporaryDirectory() as work:
            cluster = Cluster(work)
            clients = []
            try:
                cluster.start(**local_ports(3))
                addresses = cluster.addresses()
                for i in range(3):
                    clients.append(Client(addresses[i:] + addresses[:i], fixed_order=True))
                for trial in range(4):
                    path = f"/linear-{trial}"
                    clients[0].create(path, b"initial")
                    barrier = Barrier(3)

                    def worker(i):
                        client = clients[i]
                        history = []
                        barrier.wait(timeout=5)
                        for v in (0, -1):
                            value = f"{i}:{v}".encode()
                            start = time.monotonic_ns()
                            try:
                                answer = client.set_data(path, value, v)["Version"]
                            except CoordinationError as exc:
                                answer = exc.code
                            history.append((start, time.monotonic_ns(), "write", (value, v), answer))
                            start = time.monotonic_ns()
                            client.sync(path)
                            data, meta = client.get(path)
                            history.append((start, time.monotonic_ns(), "read", None, (data, meta["Version"])))
                        return history

                    with ThreadPoolExecutor(3) as pool:
                        history = [a for h in pool.map(worker, range(3)) for a in h]
                    self.assertTrue(accepts(history), history)
                    self.assertTrue(version_order(history), history)
            finally:
                for client in clients:
                    client.abandon()
                cluster.stop()

