# Testing the coordination service

Run `make check` from the root of the repo. The 213 tests use temporary data directories and loopback connections. Some start a cluster inside the test process. Others run separate server processes so we can kill the leader, restart a follower or pause a replica in the middle of a write.

The [test list](tests/manifest.txt) lets the runner catch missing tests before it starts a cluster. A skipped test, an unexpected result or a duplicated test name fails the run. See the [test output](results/test-run.txt) for individual results.

## Bugs we caught

| Symptom or risk | Correction | Regression check |
| --- | --- | --- |
| A client pinned to a follower timed out on independently chosen ports. | Route writes and session touches over the configured peer listener. Wake the caller on local application. | Follower writes, custom ports and idle sessions |
| A leader losing its role during expiry processing could forward an old decision. | Check the leader term under the Raft lock before appending an expiry. | Stale term rejection, expiry and reconnect tests |
| An oversized request could repeatedly reconnect. A caller could exceed its timeout waiting for the client lock. | Validate paths and payloads before transmission and include lock waits in deadlines. | Large payload and contended deadline tests |
| Restarting a live server left its process unchanged. A failed bind could still print success. | Replace the process, keep its WAL and verify server identity on startup. Select temporary listeners outside Linux’s outgoing port range. | 20 consecutive restart and catch-up runs, plus deliberate bind failure |
| A slow state subscriber could accumulate unlimited notifications. A long recipe wait registered duplicate watches. | Bound state queues, drop excess state notifications and wait on a single predecessor watch. | Stalled consumers, contention and handoff tests |
| Some CLI commands reported inconsistent errors or ignored termination signals. | Report version conflicts, allow unnamed locks and handle termination signals in short commands. | CLI tests and majority-loss demo |
| A direct read could race with watch registration. Malformed data could raise an exception in the state machine. | Protect reads and updates with the same lock and return a validation error for invalid data. | Concurrent write and watch registration, payload limits |
| A raw client could lose the close response or keep a terminal session open. An administrative connection accepted unsupported commands. | Flush the final response, close the connection and reject unsupported operations. | Raw close, expiry, EOF and admin tests |

## Coverage by requirement

| Requirement | Implementation | Evidence |
| --- | --- | --- |
| 3 to 5 servers and majority writes | `raft.py`, `server.py` | 500 mixed calls per ensemble size, equal digests, even split, loss and recovery of quorum |
| Durable replication | `raft.py` | Torn tail, CRC failure, vote persistence, old-term commit rule, large suffix repair, disk failure, crashes and full restart |
| Paths, versions and metadata | `state.py` | Byte limits, binary data, ordered children, version conflicts, timestamps and counters, deterministic replay of 2,000 entries |
| Session ordering and retries | `client.py`, `state.py` | Dropped committed create reply yields exactly one sequential child, failed result replay and raw connection FIFO |
| Sessions and watches | `client.py`, `server.py`, `state.py` | Expiry, reconnect, stale resume, event-before-read order, three watch kinds restored across a partition, stalled consumer |
| Read freshness | `sync` and separate seen and response zxids | Concurrent sets, compare-and-set and sync reads during partitions and crashes, monotone local reads |
| Locks and elections | `recipes.py` | 5 clients × 20 increments, increasing tokens, one successor, predecessor race, cancellation, retryable release and process failure |
| Demonstrations and measurement | `cli.py`, `cluster.py`, `bench.py`, `scripts/` | Seven scripts, real process tests, 90 latency rows and 60 failover trials |

## How we check concurrent operations

Five clients share a versioned register. Each client writes values, tries conditional updates and reads the register after a sync. We run the workload for 30 seconds on three servers and again on five, while another thread cuts links and restarts replicas.

Every successful write fixes one position in the history because it returns a new version number. We check that the reads and rejected updates fit around those writes in real time. If the server lost a reply, the checker also considers whether the interrupted write could explain a missing version.

Plain reads have a different rule. A follower can lag behind the leader, but a client should never see a version go backwards in the same session. A separate 30-second test checks that property. For watches, we change the register for 20 seconds under faults, stop the writer and check that all three watchers reach the final version.

## Repeating a failure

Run `RUNS=1 make stress-faults` for one round of both Raft failure tests. The Figure 8 test runs 1,000 rounds with dropped and delayed messages. The churn test keeps three clients writing for five seconds as servers crash, restart or lose contact. Each replica records the commands it applies so the tests can detect disagreements at the same log index.

The tests cover these failure schedules on a single machine. The [service guarantees](docs/guarantees.md) describe the assumptions about disks, membership and network recovery.
