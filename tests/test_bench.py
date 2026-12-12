from unittest import TestCase

from zkcoord.bench import after_kill, summarize


class BenchmarkTests(TestCase):
    def test_nearest_rank_and_throughput(self):
        self.assertEqual(summarize(range(100, 0, -1), 1), [50, 95, 99, 100, 50.5, 100.])
        self.assertEqual(summarize([7000], 1), [7000, 7000, 7000, 7000, 7000., 1.])

    def test_excludes_pending_writes_and_counts_largest_gap(self):
        timestamps = [(0, 5), (5, 10), (22, 27), (27, 450), (450, 455)]
        self.assertEqual(after_kill(timestamps, 25), (425, 423))
