# Requirements

Deadline: 25 Nov 2026.

## The project spec

Project 34, as written in the course topic list (`docs/course/DS Projects.pdf`):

> Implement a 3–5-node ensemble with a small hierarchical namespace, versioned updates, and a consensus-ordered write log. Support persistent, ephemeral, and sequential nodes plus one-shot change watches. Tie ephemeral nodes to sessions and remove them after a replicated expiry decision. Build lock and leader-election recipes using sequential ephemeral nodes, with each contender watching its predecessor. Demonstrate server failure, session expiry, and reconnection; state read freshness and per-client ordering precisely. Measure operation latency and failover time.
>
> Concepts: coordination services, replicated state machines, sessions, watches, ordering, consistency guarantees.

## What we promised in the write-up

From `docs/course/PROJECT_WRITEUP.tex`:

- Go, mostly the standard library, with TCP between clients and servers.
- Our own Raft-style consensus for leader election and log replication.
- A log on disk, so a restarted server can recover.
- Retried requests handled safely.
- Tests for server crashes and restarts, losing a majority, session expiry, reconnection and retried requests.
- Live demos of killing the leader, session expiry, reconnecting to a different server and a restarted server catching up.
- Latency and failover time measured on 3-server and 5-server ensembles.
- Documents for the requirements, architecture, design decisions and test plan.

## Where each requirement is handled

Task numbers are from `docs/plan.md`, and the G numbers are from `docs/guarantees.md`.

| Requirement | Tasks | How we show it |
|---|---|---|
| 3 to 5 servers | T5 to T8, T11, T15 | `TestManyElections5`, `TestEvenSplit4`, `TestReplicasConverge` (n=3,4,5), `zkcli cluster start -n 3\|4\|5`, benchmarks with N=3 and N=5 |
| Hierarchical namespace, versioned updates | T2, T4 | `TestSetDataVersions`, `TestDelete` |
| Consensus-ordered write log | T5 to T7, T11 | Raft safety checker, `TestReplicasConverge` |
| Persistent, ephemeral and sequential nodes | T2, T4 | `TestSequentialNames`, `TestEphemeralOwnerAndNoChildren` |
| One-shot change watches | T3, T4, T9, T12, T13 | `TestClientWatchOneShot`, `TestNoLostWatchUnderConcurrentWrites`, `TestWatchSurvivesReconnect` |
| Ephemerals tied to sessions and removed after a replicated expiry decision | T4, T10, T11, T16 | `TestExpiryDecidedOnceAcrossServers`, `TestE2ESessionExpiry`, `scripts/demo-session-expiry.sh` |
| Lock and election with sequential ephemerals, each contender watching its predecessor | T14, T16 | `TestNoHerdEffect`, `TestPredecessorVanishesBeforeWatch`, `scripts/demo-lock.sh`, `scripts/demo-election.sh` |
| Demos of server failure, session expiry and reconnection | T16 | `scripts/demo-leader-crash.sh`, `demo-follower-restart.sh`, `demo-session-expiry.sh`, `demo-reconnect.sh`, `demo-majority-loss.sh`, each with an e2e test; see `docs/demo-runbook.md` |
| Read freshness and per-client ordering stated precisely | T1, T13, T17 | G3 to G6 in `docs/guarantees.md`, `TestMonotonicReadsAcrossServers`, `TestSyncThenGetIsFresh`, `TestLinearizableUnderFaults`, `TestPlainReadsMonotonicPerClient` |
| Operation latency and failover time | T18 | `results/latency.csv`, `results/failover.csv`, `docs/results.md` (N=3 and N=5) |
| Restart recovery, retried requests, losing a majority | T7, T10, T11, T13, T16 | `TestWALTornTail`, `TestDroppedResponseRetrySafe`, `TestInFlightWriteDuringLeaderKill`, demo D7 |
| Requirements, architecture, design decision and test plan docs | T1, T19 | `docs/requirements.md`, `architecture.md`, `design-decisions.md`, `test-plan.md` |
