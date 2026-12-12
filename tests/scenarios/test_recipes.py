"""Competing clients, fencing, cancellation and exactly one predecessor wakeup."""
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from threading import Lock
from time import monotonic, sleep
from unittest.mock import patch

from zkcoord.recipes import Candidate, Mutex, sequence_of
from zkcoord.testing import eventually
from .support import EnsembleCase


class Recipes(EnsembleCase):
    def setUp(self):
        self.start()
        self.pool = ThreadPoolExecutor(12)
        self.addCleanup(self.pool.shutdown)

    def campaign(self, count, timeout=5):
        results = {}
        for i in range(count):
            candidate = Candidate(self.client(i+1, timeout=timeout), "/election", f"cand-{i}")
            results[candidate] = self.pool.submit(candidate.campaign, 12)
        return results

    def winner(self, candidates, timeout=5):
        first = eventually(lambda: next((c for c, job in candidates.items() if job.done()), None), timeout)
        candidates[first].result()
        sleep(.2)
        self.assertEqual(sum(job.done() for job in candidates.values()), 1)
        return first

    def test_ElectionSingleLeader(self):
        candidates = self.campaign(3)
        elected = self.winner(candidates)
        for c in candidates:
            c.client.sync("/election")
            self.assertEqual(c.leader(), elected.data.decode())

    def test_ElectionFailover(self):
        candidates = self.campaign(3, 2)
        first = self.winner(candidates)
        del candidates[first]
        first.client.abandon()
        second = self.winner(candidates, 3.5)
        observer = next(c for c in candidates if c != second)
        self.assertEqual(observer.leader(), second.data.decode())

    def test_ResignHandsOver(self):
        candidates = self.campaign(2)
        first = self.winner(candidates)
        del candidates[first]
        start = monotonic()
        first.resign()
        next(iter(candidates.values())).result(timeout=2)
        self.assertLess(monotonic() - start, .5)

    def test_ResignCanBeRetried(self):
        candidates = self.campaign(2)
        first = self.winner(candidates)
        del candidates[first]
        with self.assertRaises(TimeoutError):
            first.resign(timeout=0)
        first.resign()
        next(iter(candidates.values())).result(timeout=3)

    def test_LockMutualExclusion(self):
        observer = self.client()
        observer.create("/counter", b"0")
        guard = Lock()
        clients = [self.client(i % 3 + 1) for i in range(5)]

        def increment(c):
            lock = Mutex(c, "/locks/mutex")
            for _ in range(20):
                lock.lock(timeout=10)
                try:
                    self.assertTrue(guard.acquire(blocking=False))
                    try:
                        data, _ = c.get("/counter")
                        c.set_data("/counter", str(int(data)+1).encode())
                    finally:
                        guard.release()
                finally:
                    lock.unlock()

        list(self.pool.map(increment, clients))
        observer.sync()
        self.assertEqual(observer.get("/counter")[0], b"100")

    def test_LockHandoffOnHolderExpiry(self):
        first = Mutex(self.client(1, timeout=2), "/locks/expiry")
        second = Mutex(self.client(2), "/locks/expiry")
        first.lock()
        job = self.pool.submit(second.lock, 6)
        eventually(lambda: len(first.members()) == 2)
        self.assertFalse(job.done())
        start = monotonic()
        first.client.abandon()
        job.result(timeout=5)
        self.assertLess(monotonic()-start, 3)

    def test_NoHerdEffect(self):
        path = "/locks/herd"
        holder = Mutex(self.client(1), path)
        holder.lock()
        wakes, acquired = Queue(), Queue()

        def wait(client):
            lock = Mutex(client, path)
            lock.lock(timeout=12)
            acquired.put(lock)

        def record(fn):
            def observed(event):
                if event["type"] == "deleted":
                    wakes.put(event["path"])
                fn(event)
            return observed

        jobs = []
        for i in range(10):
            c = self.client(i % 3 + 1)
            c._event = record(c._event)
            jobs.append(self.pool.submit(wait, c))
        eventually(lambda: len(holder.members()) == 11, 5)
        eventually(lambda: sum(n.info()["watches"] for n in self.cl.nodes.values()) == 10, 5)
        for _ in range(3):
            old = holder.path
            holder.unlock()
            holder = acquired.get(timeout=3)
            sleep(.3)
            self.assertEqual(wakes.get_nowait(), old)
            self.assertTrue(wakes.empty())
            self.assertTrue(acquired.empty())
        # Drain the queue so that exceptions in every waiting task are observed.
        for _ in range(7):
            holder.unlock()
            holder = acquired.get(timeout=3)
        holder.unlock()
        for job in jobs:
            job.result()

    def test_TokenIncreases(self):
        last = -1
        for i in range(5):
            lock = Mutex(self.client(i % 3 + 1), "/locks/token")
            lock.lock()
            self.assertGreater(lock.token(), last)
            last = lock.token()
            lock.unlock()

    def test_LostClosesOnExpiry(self):
        lock = Mutex(self.client(1, timeout=2), "/locks/lost")
        lock.lock()
        self.assertFalse(lock.lost.wait(.1))
        lock.client.freeze(3)
        self.assertTrue(lock.lost.wait(6))
        self.assertTrue(lock.client.expired.is_set())

    def test_UnlockCanBeRetried(self):
        lock = Mutex(self.client(1), "/locks/retry")
        lock.lock()
        with self.assertRaises(TimeoutError):
            lock.unlock(timeout=0)
        lock.unlock()
        Mutex(self.client(2), "/locks/retry").lock(timeout=3)

    def test_SeqOf(self):
        self.assertEqual(sequence_of("lock-0000000042"), 42)
        for name in ("lock-", "short", "lock-00000000x2"):
            with self.assertRaises(ValueError):
                sequence_of(name)

    def test_PredecessorVanishesBeforeWatch(self):
        first, second = [Candidate(self.client(1), "/q", name) for name in ("a", "b")]
        first.campaign()
        watch = second.client.exists_w

        def vanish(path, **options):
            first.resign()
            result = watch(path, **options)
            self.assertFalse(result[0])
            return result

        with patch.object(second.client, "exists_w", side_effect=vanish) as hook:
            second.campaign(timeout=2)
            hook.assert_called_once()
        self.assertEqual(second.leader(), "b")

    def test_WaitTurnOwnNodeGone(self):
        c = self.client(1)
        create = c.create

        def remove(*args, **kwargs):
            path = create(*args, **kwargs)
            if path.startswith("/q/n-"):
                c.delete(path)
            return path

        with patch.object(c, "create", remove):
            self.error("ErrSessionExpired", Candidate(c, "/q", "a").campaign, 2)
