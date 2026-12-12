"""Contention, fencing and predecessor races."""
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
import unittest
from unittest.mock import patch

from zkcoord.client import Client
from zkcoord.recipes import Candidate, Mutex
from zkcoord.testing import InProcess, eventually


class RecipeTests(unittest.TestCase):
    def setUp(self):
        self.cluster = InProcess()
        self.addCleanup(self.cluster.close)

    def clients(self, count):
        for i in range(count):
            c = Client(self.cluster.addresses(i % 3 + 1), fixed_order=True)
            self.addCleanup(c.abandon)
            yield c

    def test_mutual_exclusion_and_tokens(self):
        clients = list(self.clients(5))
        clients[0].create("/counter", b"0")
        guard = Lock()
        tokens = []

        def worker(c):
            mutex = Mutex(c, "/locks/counter")
            for _ in range(20):
                mutex.lock(timeout=8)
                try:
                    self.assertTrue(guard.acquire(blocking=False), "two simultaneous holders")
                    try:
                        tokens.append(mutex.token())
                        data, meta = c.get("/counter")
                        c.set_data("/counter", str(int(data) + 1).encode(), meta["Version"])
                    finally:
                        guard.release()
                finally:
                    mutex.unlock()

        with ThreadPoolExecutor(5) as pool:
            list(pool.map(worker, clients))
        clients[0].sync()
        self.assertEqual(clients[0].get("/counter")[0], b"100")
        self.assertEqual(tokens, sorted(set(tokens)))

    def test_predecessor_vanishes_during_registration(self):
        a, b = self.clients(2)
        leader, next_ = Mutex(a, "/q"), Mutex(b, "/q")
        leader.lock()
        watch = b.exists_w

        def vanish(path, **options):
            leader.unlock()
            b.sync()
            return watch(path, **options)

        with patch.object(b, "exists_w", vanish):
            next_.lock(timeout=3)
        self.assertGreater(next_.token(), leader.token())
        next_.unlock()

    def test_timeout_removes_waiter_and_release_is_retryable(self):
        a, b = self.clients(2)
        for first, waiting in ((Mutex(a, "/lock"), Mutex(b, "/lock")),
                               (Candidate(a, "/vote", "a"), Candidate(b, "/vote", "b"))):
            first.acquire()
            with self.assertRaises(TimeoutError):
                waiting.acquire(timeout=.25)
            a.sync()
            self.assertEqual(len(first.members()), 1)
            held = first.path
            with patch.object(a, "delete", side_effect=TimeoutError):
                with self.assertRaises(TimeoutError):
                    first.release()
            self.assertEqual(first.path, held)
            first.release()
            self.assertEqual(first.members(), [])

    def test_only_predecessor_is_watched(self):
        candidates = [Candidate(c, "/election", str(i)) for i, c in enumerate(self.clients(6))]
        candidates[0].campaign()
        with ThreadPoolExecutor(5) as pool:
            waiting = []
            for i, c in enumerate(candidates[1:], 1):
                waiting.append(pool.submit(c.campaign, 8))
                eventually(lambda: sum(n.info()["watches"] for n in self.cluster.nodes.values()) == i)
            for i, candidate in enumerate(candidates):
                if i:
                    waiting[i-1].result(timeout=2)
                self.assertEqual(candidate.leader(), str(i))
                self.assertTrue(all(not job.done() for job in waiting[i:]))
                candidate.resign()
