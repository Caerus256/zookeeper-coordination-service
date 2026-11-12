# Test plan

## How to run everything

| Command | What runs | Time |
|---|---|---|
| `make check` | gofmt, go vet, staticcheck, then every unit and cluster test with the race detector (153 tests) | about 2 min |
| `make stress` | The two Raft stress tests (Figure 8 and churn), 50 times each with the race detector | about 15 min |
| `make e2e` | Builds the binaries and runs the 9 end-to-end tests on real `zkserver` processes | about 25 s |
| `make lin` | The 6 consistency tests, with Porcupine checking the histories | a few minutes |
| `DEMO_AUTO=1 scripts/demo-*.sh` | The seven demos straight through; each fails if a step doesn't happen | about 30 s each |

Run `make check` before every push. Run the others before a milestone and before the demo.

## Test levels

1. **Unit tests** call one package directly: the protocol types and codec, the data tree, the watch manager, the state machine, the Raft RPC handlers, the WAL, and the benchmark statistics.
2. **The Raft simulator** (`internal/raft/sim_test.go`) runs 3 to 5 Raft nodes on an in-memory network that can disconnect nodes, split them into groups, drop 10% of messages, delay them and reorder them. Nodes can crash and restart, from memory or from real files. Two checkers run the whole time: one fails the test if a term ever has two leaders, the other if two nodes ever apply different data at the same index.
3. **The in-process cluster** (`internal/cluster`) runs whole servers in one test process over real TCP, with Kill, Restart and Partition. The server, client and recipe tests use it.
4. **End-to-end tests** (`tests/e2e_*`, build tag `e2e`) build the real binaries, start real processes, SIGKILL them, and run `zkcli`.
5. **Consistency tests** (`tests/lin_*`, build tag `linearizability`) run 5 clients against a cluster while a "nemesis" cuts off minorities, kills servers and restarts them. Porcupine then checks that the history of writes and synced reads is linearizable.

## Which tests check which guarantee

| Guarantee | Main tests |
|---|---|
| G1 writes are linearizable | Raft simulator checkers, `TestReplicasConverge` (n=3, 4, 5), `TestFigure8Unreliable`, `TestLinearizableUnderFaults` |
| G2 exactly once per session | `TestDuplicateSeqReturnsCachedResult`, `TestDroppedResponseRetrySafe`, `TestRetryAfterDroppedReplyCreatesOnce`, `TestInFlightWriteDuringLeaderKill`, `TestLostWriteFailsFastWhenTermChanges` |
| G3 a session's ops happen in order | `TestFIFOPerConnection`, `TestRetryAfterDroppedReplyCreatesOnce`, `TestPlainReadsMonotonicPerClient` |
| G4 never going back in time | `TestReconnectBehindClientZxid`, `TestReconnectSendsLastZxid`, `TestConnectRemembersSessionIndex`, `TestResumeWaitsUntilSessionCreated`, `TestMonotonicReadsAcrossServers`, `TestRestartedServerDoesNotServeUntilCaughtUp` |
| G5 plain reads may be stale, but not for long | `TestPartitionedServerStopsServing`, `TestLeaderStepsDownWithoutQuorum`, `TestE2EMajorityLoss` |
| G6 Sync then read is linearizable | `TestSyncThenGetIsFresh`, `TestLinearizableUnderFaults` |
| G7 watches | `TestWriteCannotLandBetweenReadAndWatch`, `TestEventCountsForReconnectButNotForSetWatches`, `TestReconnectNeedsSetWatchesAck`, `TestWatchEventPrecedesNewData`, `TestMissedChangeFiresOnSetWatches`, `TestWatchSurvivesReconnect`, `TestNoLostWatchUnderFaults` |
| G8 sessions and ephemeral nodes | `TestExpiryDecidedOnceAcrossServers`, `TestSessionSurvivesLeaderFailover`, `TestCloseSessionSkipsNodesDeletedByOthers`, `TestReconnectRacingExpiry`, `TestResumeRacingExpiryAnswersExpired`, `TestE2ESessionExpiry` |
| G9 works while a majority is up | `TestEvenSplit4`, `TestNoMajorityNoWrites`, `TestE2EMajorityLoss` |
| Recipes | `TestLockMutualExclusion`, `TestUnlockCanBeRetried`, `TestResignCanBeRetried`, `TestNoHerdEffect`, `TestPredecessorVanishesBeforeWatch`, `TestElectionFailover`, `TestE2ELockHandoff`, `TestE2EElection` |
| Restart from disk | `TestWALTornTail`, `TestWALCorruptCRC`, `TestWALLoadIsNotQuadratic`, `TestPersistRestartAll`, `TestRestartKeepsDataOnDisk`, `TestE2EStartKillRestart` |

The plan's list of things that are easy to get wrong (RF-1 to RF-5) maps to: RF-1 `TestWriteCannotLandBetweenReadAndWatch`, RF-2 `TestSlowConsumerDoesNotStallApply`, RF-3 `TestRetryAfterDroppedReplyCreatesOnce`, RF-4 `TestReconnectRacingExpiry` and `TestResumeRacingExpiryAnswersExpired`, RF-5 `TestPartitionedServerStopsServing` and `TestRestartedServerDoesNotServeUntilCaughtUp`.

## Checking that the tests can fail

A test that passes doesn't prove much unless it would fail on broken code. For every task we planted the bugs the task's tests are meant to catch, ran the tests, and put the code back. Some examples:
- votes not saved to disk
- an off-by-one majority
- committing old-term entries by counting
- a watch registered after the read lock is dropped
- a retried write getting a new sequence number
- a client that never reconnects
- a server that never expires sessions

Most were caught straight away. The ones that weren't led to new or stronger tests:
- **`TestWriteCannotLandBetweenReadAndWatch`:** the random version of the RF-1 test almost never hit the gap.
- **`TestRetryAfterDroppedReplyCreatesOnce`:** killing the leader rarely lands between a write committing and its reply arriving.
- **`TestReconnectSendsLastZxid`:** in the reconnect tests the restarted server had always caught up before the check mattered.
- **`TestPredecessorVanishesBeforeWatch`:** across two servers, local reads hid the path being tested, so it now uses one server.

The Porcupine test caught a client whose `Sync` did nothing: within 30 seconds a partitioned server served a stale read, and the history of 63,039 operations was reported as not linearizable. It did not catch a server that forgets the duplicate check. Retries only happen when a reply is lost right after a write commits, which the random faults rarely cause, so `TestRetryAfterDroppedReplyCreatesOnce` and the state-machine tests are what guard that.

Two Raft bugs, "commit an old-term entry by counting" and "truncate on every AppendEntries", are not reliably caught by the stress tests. They are caught by `TestNoCommitByCountForOldTerm` and `TestAppendTruncatesOnlyOnConflict`, so those tests must stay.

## Bugs found by an outside review

A separate review of the finished project found three bugs our tests had missed. Each now has a test that failed before the fix:

- **A lagging server could call a new session expired.** Right after connecting, the client's `lastZxid` was 0, so a server that hadn't applied the session's CreateSession yet answered "expired". Now `lastZxid` starts at the session id, and the server waits until it has applied that far (`TestConnectRemembersSessionIndex`, `TestResumeWaitsUntilSessionCreated`).
- **A reconnect could lose a watch.** The client counted a log entry as seen after the first of its watch events, so if the connection dropped before the rest arrived, `SetWatches` skipped them. The first fix (only responses count) went too far. A second review found the client could then hear about a change at zxid 5, reconnect to a server still at 4, and read the old value. The client now keeps two numbers: the reconnect uses everything seen, events included, and `SetWatches` replays from the last response (`TestEventCountsForReconnectButNotForSetWatches` checks both at once).
- **A failed Unlock or Resign couldn't be retried.** They forgot their node even when the delete failed, which could leave the queue stuck behind a node nobody would delete (`TestUnlockCanBeRetried`, `TestResignCanBeRetried`).

Trying the review's suggested version-conflict demo also turned up a CLI bug: `zkcli set PATH DATA -v N`, the form the help text shows, was rejected because flags only worked before the arguments. `TestFlagsAfterArguments` and `TestE2ECLI` cover it now.

A third review found that the client never looked at the answer to `SetWatches`. On five servers, a follower took a reconnecting session, lost contact with the cluster for a moment and answered "not ready". The client marked itself connected anyway, and later read the new value on that connection without its watch ever firing. A lock waiter could sleep forever that way. Now the reconnect waits for an OK and otherwise tries another server (`TestReconnectNeedsSetWatchesAck`).

While rerunning everything after these fixes, `TestE2ELeaderCrash` sometimes saw writes stop for 3 s instead of about 0.3 s. When the leader died after taking a write but before committing it, the server waited out the whole `ProposeTimeout`. It now gives up as soon as the Raft term changes, and `TestLostWriteFailsFastWhenTermChanges` checks that.

The review also pointed out that G3 promised more than the code does for concurrent calls during a reconnect. `guarantees.md` now states exactly what holds.

Two more came up in a last pass over the code:

- **A resume could race an expiry.** The handshake checked that the session existed and then attached the connection. If the CloseSession was applied in between, the apply loop found no connection to tell, and the client stayed connected to a session that was gone, with its ephemeral nodes deleted. `TestReconnectRacingExpiry` never hit this because the gap is tiny. The handshake now checks again after attaching, and `TestResumeRacingExpiryAnswersExpired` uses a hook to land the expiry right in the gap.
- **Opening a long log was quadratic.** Replaying each entry scanned the whole log, so 100,000 entries took about 23 s to open. Now it only truncates when an entry really replaces something, and the same log opens in about 11 ms (`TestWALLoadIsNotQuadratic`).

## Known gaps

- There are no snapshots, so a server restarting after a very long run has to replay its whole log.
- `pause` and `resume` (SIGSTOP and SIGCONT) were cut, so there is no test of a leader that freezes and then comes back. `Freeze` in the client library covers the client side of that.
- Everything runs on one machine, so the network is loopback.
