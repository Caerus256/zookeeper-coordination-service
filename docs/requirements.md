# Requirements

Deadline: **2026-11-25**.

## Course spec

Project #34, quoted verbatim from `docs/course/DS Projects.pdf`:

> Implement a 3–5-node ensemble with a small hierarchical namespace, versioned updates, and a consensus-ordered write log. Support persistent, ephemeral, and sequential nodes plus one-shot change watches. Tie ephemeral nodes to sessions and remove them after a replicated expiry decision. Build lock and leader-election recipes using sequential ephemeral nodes, with each contender watching its predecessor. Demonstrate server failure, session expiry, and reconnection; state read freshness and per-client ordering precisely. Measure operation latency and failover time.
>
> Concepts: coordination services, replicated state machines, sessions, watches, ordering, consistency guarantees.

## Write-up commitments

From `docs/course/PROJECT_WRITEUP.tex`:

- Go, mostly the standard library; TCP for client and server traffic.
- Our own Raft-style consensus for leader election and log replication.
- A log on disk, so a restarted server recovers.
- Retried requests handled safely.
- Tests for server crashes and restarts, loss of a majority, session expiry, reconnection and retried requests.
- Live demos: leader killed, session expiry, reconnection to a different server, restarted server catching up.
- Latency and failover time measured on 3-server and 5-server ensembles.
- Documents for requirements, architecture, design decisions and the test plan.

## Traceability

Task numbers refer to `docs/plan.md`. Guarantees are in `docs/guarantees.md`.

| Requirement | Tasks | Evidence |
|---|---|---|
| 3–5-node ensemble | T5–T8, T11, T15 | `TestManyElections5`, `TestEvenSplit4`, `TestReplicasConverge` (n=3,4,5), `zkcli cluster start -n 3\|4\|5`, bench N=3/5 |
| Hierarchical namespace, versioned updates | T2, T4 | `TestSetDataVersions`, `TestDelete` |
| Consensus-ordered write log | T5–T7, T11 | Raft safety checker, `TestReplicasConverge` |
| Persistent / ephemeral / sequential nodes | T2, T4 | `TestSequentialNames`, `TestEphemeralOwnerAndNoChildren` |
| One-shot change watches | T3, T4, T9, T12, T13 | `TestClientWatchOneShot`, `TestNoLostWatchUnderConcurrentWrites`, `TestWatchSurvivesReconnect` |
| Ephemerals tied to sessions, removed after a replicated expiry decision | T4, T10, T11 | `TestExpiryDecidedOnceAcrossServers`, demo D3 |
| Lock + election via sequential ephemerals, each contender watches its predecessor | T14 | `TestNoHerdEffect`, `TestPredecessorVanishesBeforeWatch`, demos D5, D6 |
| Demo: server failure, session expiry, reconnection | T16 | demos D1–D4, D7 (scripts + e2e tests) |
| Read freshness and per-client ordering stated precisely | T1, T13 | `docs/guarantees.md` G3–G6, `TestMonotonicReadsAcrossServers`, `TestSyncThenGetIsFresh` |
| Operation latency and failover time | T18 | `results/*.csv`, `docs/results.md` |
| Restart recovery, retried requests, loss of majority | T7, T10, T11, T13, T16 | `TestWALTornTail`, `TestDroppedResponseRetrySafe`, `TestInFlightWriteDuringLeaderKill`, demo D7 |
| Requirements / architecture / decisions / test-plan docs | T1, T19 | `docs/*.md` |
