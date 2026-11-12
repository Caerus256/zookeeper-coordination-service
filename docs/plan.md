# Implementation plan: ZooKeeper-Inspired Coordination Service

Project 34, Distributed Systems. Team 17: Maram Charan Teja, Madaka Narasinga Rao, Bhanu Sai Akhil. Deadline: Wednesday 25 Nov 2026.

## 1. What we're building

A coordination service like ZooKeeper, written in Go, running on 3 to 5 servers. Clients see a small tree of nodes with version numbers. Every write goes through a Raft log that we implement ourselves, so all servers apply the same writes in the same order. On top of that we need sessions (with expiry decided through the log), ephemeral and sequential nodes, one-shot watches, a lock recipe and a leader election recipe, failure demos, and latency and failover numbers.

Each server has three parts: a Raft node, a deterministic state machine (data tree, session table and duplicate-detection table) and a front end that talks to clients. A client can connect to any server. Writes get forwarded to the leader, go into the log and are applied in log order on every server. Reads are answered from the server's local copy. Watches live on the server the client is connected to. Sessions are only created and ended by log entries, and the leader decides when a session has expired, based on heartbeats that every server forwards to it.

Stack: Go (`go 1.25` in go.mod; we develop on 1.27). The server code only uses the standard library (`net`, `net/rpc`, `encoding/gob`, `encoding/binary`, `hash/crc32`, `log/slog`). The only extra dependency is the Porcupine linearizability checker, and only in tests.

The project text from the course topic list:

> Implement a 3–5-node ensemble with a small hierarchical namespace, versioned updates, and a consensus-ordered write log. Support persistent, ephemeral, and sequential nodes plus one-shot change watches. Tie ephemeral nodes to sessions and remove them after a replicated expiry decision. Build lock and leader-election recipes using sequential ephemeral nodes, with each contender watching its predecessor. Demonstrate server failure, session expiry, and reconnection; state read freshness and per-client ordering precisely. Measure operation latency and failover time.

We also promised these in the write-up (`docs/course/PROJECT_WRITEUP.tex`): Go with mostly the standard library, TCP, our own Raft-style consensus, a log on disk so restarted servers recover, safe handling of retried requests, tests for crashes, restarts, loss of a majority, expiry, reconnection and retries, measurements on 3-server and 5-server ensembles, and documents for the requirements, architecture, design decisions and test plan.

## 2. Numbers and rules we've fixed

These apply to every task.

- Module path is `github.com/Caerus256/zookeeper-coordination-service`. The repo root is the `DS Project` folder, and the course PDF and our write-up are in `docs/course/`.
- Server code uses only the standard library. Porcupine (`github.com/anishathalye/porcupine`) is allowed in tests (Task 17). `go.etcd.io/raft/v3` is only a fallback if the Raft check on Nov 14 fails (section 7).
- 3 to 5 servers (N = 3, 4 or 5), fixed membership, ids `1..N`. A majority is `N/2 + 1` with integer division, so 4 servers need 3. Benchmarks use N=3 and N=5.
- Default ports: peers on `127.0.0.1:700<id>`, clients on `127.0.0.1:800<id>`.
- Raft: heartbeat every 50 ms. The election timeout is random between 250 and 500 ms and gets picked again on every reset. CheckQuorum window is 500 ms. At most 256 entries go in one AppendEntries (`MaxAppendEntries`).
- Sessions: the server clamps the requested timeout to between 2 s and 60 s, and the client asks for 5 s by default. The client pings every timeout/3, and if it hears nothing for 2·timeout/3 it reconnects. Servers forward session touches to the leader every 250 ms, and the leader checks for expired sessions every 100 ms.
- Server `ProposeTimeout` (how long it waits for a write to be applied) is 3 s. `CatchUpWait` (how long the handshake waits for the server to reach the client's zxid) is 1 s. Client ops default to a 10 s deadline. Reconnect backoff starts at 50 ms and doubles up to 1 s.
- If you change any of these, keep `SessionTimeoutMin (2 s) ≥ 4 × ElectionTimeoutMax (500 ms)` true.
- Node data is at most 1 MiB (`1<<20`) and paths at most 1024 bytes.
- Sequential names end in `fmt.Sprintf("%010d", parent.Cversion)`, using the parent's cversion from before the increment.
- `zxid` is the Raft log index (int64). A `SessionID` is the log index of that session's CreateSession entry.
- `Ctime`/`Mtime` (unix ms) are filled in by the leader and stored in the log entry. Applying an entry never reads the clock, a random number generator or map iteration order, otherwise replicas drift apart.
- fsync is on by default. Raft never replies to an RPC, or counts its own vote or entry, before the state is on disk.
- Server data and benchmark directories go on a normal Linux filesystem (default `~/.zkdata/`), not on an NTFS/Windows drive and not in `/tmp`.
- Every package has to pass `gofmt -l` (no output), `go vet ./...`, `staticcheck ./...` and `go test -race ./...`.

## 3. Things that are easy to get wrong

These follow from the spec, but none of the obvious tests would catch them, so each one gets its own test (marked RF-1 to RF-5 in the task test lists).

1. RF-1, lost watch. A read that sets a watch can run at the same time as a write to the same node. The client has to either see the new data or get the event; missing both is the bug. Test in Task 4.
2. RF-2, stuck client. A client that stops reading from its socket must not block the apply loop. We disconnect it and everyone else carries on. Test in Task 9.
3. RF-3, write in flight when the leader dies. The client can't tell whether the write happened. When the library retries, the write must not happen twice (two sequential nodes, for example) and must not get lost. Test in Task 13.
4. RF-4, expiry racing a reconnect. If a client reconnects right at its timeout, the session should end up either fully alive with its ephemerals, or reported as expired. It should never be "connected" with the ephemerals gone. Test in Task 13.
5. RF-5, partitioned or lagging server. An old leader that has been cut off, or a restarted server that is still empty, must not keep answering reads past the limit in G5, and must not show a client older state than it has already seen (G4). Tests in Task 11.

## 4. How the pieces fit together

```
            client lib (Go)                    one TCP conn per session
   ┌──────────────────────────────┐   Connect / Request / Ping  ──►
   │ ops · pings · reconnect ·    │   ◄── Response(zxid) / WatchEvent (same FIFO stream)
   │ watch registry · seq · zxid  │
   └──────────────────────────────┘
                 │ any server
   ┌─────────────▼───────────────────────────────────────────────────────┐
   │ server i                                                            │
   │  conn: reader ─► per-conn FIFO worker ─► outbound queue ─► writer   │
   │        reads: fsm (RLock) + watch register (atomic)                 │
   │        writes: propose() ─ leader? raft.Propose : Peer.Forward ─┐   │
   │  apply loop: raft.ApplyCh ─► FSM.Apply (Lock) ─► watch triggers │   │
   │              └─► complete waiter[ProposalID] ─► response        │   │
   │  session tracker: local touches ─► leader (Peer.Touch);         │   │
   │              leader expiry tick ─► propose CloseSession         │   │
   │  raft node ◄──── net/rpc (Raft.*, Peer.*) ────► other servers ◄─┘   │
   │  WAL (hard state + entries, CRC, fsync)                             │
   └─────────────────────────────────────────────────────────────────────┘
```

How a write works: the server the client is connected to (call it S) gives the command a `ProposalID{ServerID, BootNonce, Counter}` and registers a waiter for it. If S is the leader it calls `raft.Propose`. Otherwise it calls `Peer.Forward` on the leader, and the leader fills in `TimeMs`. When S's apply loop applies the entry with that ProposalID, it hands the `state.Result` to the waiter. S works the result out itself, which is fine because applying is deterministic. If the wait times out, S returns `ErrNotReady` and the client retries with the same seq, and the duplicate table makes that safe.

## 5. Guarantees

The full list is in `docs/guarantees.md` (G1 to G9, plus the failure model and what's out of scope), and every test says which guarantee it checks. In short: writes are linearizable and happen exactly once per session, a session's operations take effect in order, and a client never sees older state than it has seen before, even after switching servers. Plain reads can be a little stale, but `Sync` followed by a read is linearizable. Watches fire once and survive reconnects, sessions only end through the log, and the service keeps working while a majority of servers is up.

## 6. Folder layout

```
DS Project/                 (repo root, module github.com/Caerus256/zookeeper-coordination-service)
├── go.mod  Makefile  README.md  .gitignore  .github/workflows/ci.yml
├── cmd/
│   ├── zkserver/           server binary (flags → server.Config)
│   └── zkcli/              one CLI: data commands, `cluster` control, `lock`/`elect` demos, `bench`
├── internal/
│   ├── proto/              wire + log types, codec, error codes, path rules
│   ├── state/              data tree, watch manager, replicated state machine (sessions, dedup)
│   ├── raft/               Raft node, log, WAL; in-memory simulator lives in sim_test.go
│   ├── server/             connections, forwarding, apply loop, sessions, serving rule,
│   │                       peer RPC transport, DevLog (single-node stand-in for Raft)
│   ├── cluster/            run a cluster in-process (tests) or as real processes (CLI, bench, e2e)
│   └── testutil/           Eq / NoErr / Eventually helpers
├── client/                 public client library
├── recipes/                distributed lock + leader election (shared predecessor-wait logic)
├── tests/                  e2e (-tags e2e) and linearizability (-tags linearizability) tests
├── scripts/                demo-*.sh wrappers over zkcli (created in Task 16)
├── results/                benchmark CSVs (created in Task 18)
└── docs/
    ├── plan.md  requirements.md  guarantees.md    (Task 19 adds the rest)
    └── course/             DS Projects.pdf, write-up (.tex / .docx / .pdf)
```

`internal/testutil` doesn't import anything from this repo, and `internal/cluster` imports `server` and `client`. So any test that uses `internal/cluster` has to live in an external test package (`package server_test`, `package client_test`). The `recipes` tests can stay inside the package.

## 7. Schedule and who does what

We have until Wednesday Nov 25, which is 20 days from Nov 5. That's tight, so the first four items on the cut list (section 10) are already dropped. Feature freeze is Sunday Nov 22, and after that it's only docs, final benchmark runs and demo practice.

| Who | Tasks in order (target date) |
|---|---|
| Everyone | Task 1 together (done Nov 5): Go installed, repo set up, `proto`, `docs/guarantees.md`. Email the instructor about using `etcd/raft` as a fallback. |
| A (Raft, tools, benchmarks) | T5 (Nov 9), T6 (Nov 12), T7 (Nov 14, the Raft check), T8 (Nov 15), help B finish T11 (Nov 16 to 18), T15 (Nov 19), T18 (Nov 21) |
| B (state, sessions, cluster) | T2 (Nov 8), T4 (Nov 11), T10 (Nov 15), T11 (Nov 18), T16 e2e tests, demo scripts and runbook (Nov 21) |
| C (server front end, client, recipes) | T3 (Nov 7), T9 (Nov 12; code against the agreed `state.FSM` interface, tests pass once T4 lands on Nov 11), T12 (Nov 15), T14 single-server tests (Nov 17), T13 (Nov 20), T14 failover tests (Nov 21) |
| Everyone | Nov 22: freeze, T19 docs, final benchmark runs, `make check && make e2e` on a fresh clone. Nov 23: first rehearsal (`DEMO_AUTO=1`), fixes only. Nov 24: second rehearsal, live, and record backup terminal casts. Nov 25: deadline. |

Milestones. We check these at a short daily sync and merge to `main` every day.
- M1, Thu Nov 12: one server running on `DevLog` works end to end (T2, T3, T4 and T9 passing).
- M2, Sat Nov 14: the Raft check (below).
- M3, Wed Nov 18: three servers with forwarding, sessions and expiry through the log (T10 and T11 passing). This is the first time everything runs together.
- M4, Sat Nov 21: reconnect, recipes, binaries, demos D1 to D7 passing, and benchmark CSVs for N=3 and N=5.
- M5, Sun Nov 22: feature freeze.

If a milestone slips by more than a day, drop item 5 from the cut list as well. If M3 isn't done by Nov 19, everyone works on T11 until it passes, since every demo needs it.

Owners: A has T5 to T8, T15 and T18 (and T17 if there's time). B has T2, T4, T10, T11 and T16. C has T3, T9 and T12 to T14. Someone who didn't write a task reviews it.

Order: T1 comes before T2, T3 and T5. T2 and T3 come before T4, then T9, then T10. T5, T6, T7 and T8 go in sequence. T8 and T10 come before T11, and T9 before T12. T11 and T12 come before T13, then T14. T11 comes before T15, which comes before T16 and T18. T13 comes before T17, and everything comes before T19. `server.DevLog` (Task 9) is there so B and C never have to wait for Raft.

The Raft check (Sat Nov 14): `make stress` from Task 7 has to pass 50 out of 50 runs.
- If it passes, we carry on as planned.
- If it fails and the instructor has said `etcd/raft` is fine, A puts `go.etcd.io/raft/v3` behind `server.Consensus` (Nov 15 to 16, about a day and a half), and Task 8 only needs the transport.
- If it fails and we don't have permission, A keeps fixing Raft until Nov 16 with B reviewing. T15 goes to whoever is ahead, and T18 drops to 3 runs per configuration. If stress still fails on Nov 17, we demo only the scenarios that pass reliably and write the known Raft bugs into `docs/test-plan.md` instead of hiding them.

## 8. Tasks

For every task:
- Tests import `tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"` and use `tu.Eq(t, got, want)`, `tu.NoErr(t, err)` and `tu.Eventually(t, timeout, func() bool, msg)`.
- Write the tests first and make sure they fail, then write the code until they pass.
- Commit once the task's tests pass, with a normal commit message ("Add data tree", not "feat(tree): ...").

### Task 1: Repo setup, `internal/proto`, `internal/testutil` (done)

Done on Nov 5. The repo has `go.mod`, the `Makefile` (`build`, `lint`, `test`, `stress`, `e2e`, `lin` and `check`), `.gitignore`, the CI workflow, `README.md`, `docs/guarantees.md` and `docs/requirements.md`, plus `internal/testutil/testutil.go` and `internal/proto/{types.go,command.go,codec.go,path.go}` with their tests.

What `proto` provides. Other tasks rely on these exact names:
- `type OpCode uint8`: `OpCreate, OpDelete, OpSetData, OpGetData, OpExists, OpGetChildren, OpSync, OpPing, OpCloseSession, OpSetWatches, OpServerInfo`
- `type CreateMode uint8`: `ModePersistent=0, ModeEphemeral=1, ModeSequential=2` (bit flags), methods `Ephemeral() bool`, `Sequential() bool`
- `type ErrCode int32`: `OK, ErrNoNode, ErrNodeExists, ErrBadVersion, ErrNotEmpty, ErrNoChildrenForEphemerals, ErrBadArguments, ErrSessionExpired, ErrNotReady`, plus `String()`
- `type EventType uint8`: `EventNodeCreated, EventNodeDeleted, EventNodeDataChanged, EventNodeChildrenChanged, EventSessionExpired`
- `type Stat struct{ Czxid, Mzxid, Pzxid, Ctime, Mtime int64; Version, Cversion int32; EphemeralOwner int64; DataLength, NumChildren int32 }`
- `ConnectRequest{SessionID int64; TimeoutMs int32; LastZxid int64; Admin bool}`, `ConnectResponse{Err ErrCode; SessionID int64; TimeoutMs int32; ServerID int}`
- `Request{Xid int32; Op OpCode; Seq int64; Path string; Data []byte; Version int32; Mode CreateMode; Watch bool; SetWatches *SetWatches}`
- `SetWatches{RelZxid int64; Data, Exist, Child []string}`
- `Response{Xid int32; Zxid int64; Err ErrCode; Path string; Data []byte; Stat Stat; Exists bool; Children []string; Info *ServerInfo}`
- `WatchEvent{Type EventType; Path string; Zxid int64}`, `ServerFrame{Resp *Response; Event *WatchEvent}`
- `ServerInfo{ID int; Role string; Term uint64; LeaderID int; CommitIndex, LastApplied uint64; Serving bool; Sessions, Watches int; Digest uint64}`
- `type CmdType uint8`: `CmdCreateSession, CmdCloseSession, CmdCreate, CmdDelete, CmdSetData, CmdSync`
- `ProposalID{Server int32; Boot int64; N uint64}`, `Command{PID ProposalID; Type CmdType; SessionID, Seq, TimeMs int64; Path string; Data []byte; Version int32; Mode CreateMode; TimeoutMs int32}`
- `EncodeCommand(*Command) ([]byte, error)`, `DecodeCommand([]byte) (*Command, error)` (gob)
- `NewCodec(rw io.ReadWriter) *Codec`, `(*Codec).Send(v any) error` (safe from several goroutines), `Recv[T any](c *Codec) (*T, error)`. `Recv` always decodes into `new(T)`, because gob skips zero-valued fields and a reused value would keep stale fields.
- `ValidatePath(p string) ErrCode`, `Split(p string) (parent, name string)`, `const MaxDataSize = 1 << 20`, `const MaxPathLen = 1024`
- On a connection, the client sends one `ConnectRequest` and then `Request`s. The server sends one `ConnectResponse` and then `ServerFrame`s.

### Task 2: Data tree (`internal/state/tree.go`)

Files: `internal/state/tree.go` and `internal/state/digest.go`, tests in `internal/state/tree_test.go`.

Uses `proto.Stat`, `CreateMode`, `ErrCode`, `ValidatePath`, `Split` and `MaxDataSize`. It provides the following, and none of it is goroutine-safe because the FSM does the locking:
- `NewTree() *Tree` (root "/" exists, zero Stat)
- `(t *Tree) Create(path string, data []byte, mode proto.CreateMode, owner int64, zxid, timeMs int64) (string, proto.ErrCode)`
- `(t *Tree) Delete(path string, version int32, zxid int64) proto.ErrCode`
- `(t *Tree) SetData(path string, data []byte, version int32, zxid, timeMs int64) (proto.Stat, proto.ErrCode)`
- `(t *Tree) Get(path string) ([]byte, proto.Stat, proto.ErrCode)`
- `(t *Tree) Children(path string) ([]string, proto.Stat, proto.ErrCode)` (names sorted)
- `(t *Tree) Stat(path string) (proto.Stat, bool)`
- `(t *Tree) Digest() uint64` (FNV-64a over a sorted pre-order walk of path, data and Stat)

Tests:

```go
func TestCreateSetsStat(t *testing.T)        // Create("/a",[]byte("x"),Persistent,0,7,1000) → ("/a",OK); Stat(/a): Czxid=Mzxid=Pzxid=7, Version 0, Ctime=Mtime=1000, DataLength 1; Stat(/): Cversion 1, Pzxid 7, NumChildren 1
func TestCreateErrors(t *testing.T)          // "/x/y" no parent → ErrNoNode; dup "/a" → ErrNodeExists; data len MaxDataSize+1 → ErrBadArguments; "bad" → ErrBadArguments
func TestSequentialNames(t *testing.T)       // mkdir /q; Create("/q/n-",Seq) → "/q/n-0000000000", then "/q/n-0000000001"; Delete n-0000000000; next → "/q/n-0000000003"
func TestEphemeralOwnerAndNoChildren(t *testing.T) // Create("/e",Ephemeral,owner 42) → Stat.EphemeralOwner 42; Create("/e/c") → ErrNoChildrenForEphemerals
func TestSetDataVersions(t *testing.T)       // SetData(v=1) on version 0 → ErrBadVersion; v=0 → Version 1, Mzxid=zxid, Mtime=time; v=-1 → Version 2; parent Pzxid unchanged
func TestDelete(t *testing.T)                // non-empty → ErrNotEmpty; "/" → ErrBadArguments; bad version → ErrBadVersion; ok → parent Cversion+1, Pzxid=zxid, NumChildren-1
func TestChildrenSorted(t *testing.T)        // create c,a,b → ["a","b","c"]
func TestDigest(t *testing.T)                // same ops on two trees → equal; one extra SetData → different
func TestCreateCopiesData(t *testing.T)      // caller changes its buffer after SetData → Get still returns the original bytes
```

Each node is `{data []byte; stat proto.Stat; children map[string]*node}`, and a map from full path to node gives quick lookups. Sort names before returning them.

- [ ] Done: `go test ./internal/state/` passes

### Task 3: Watch manager (`internal/state/watch.go`)

Files: `internal/state/watch.go`, tests in `internal/state/watch_test.go`.

Provides (safe to call from many goroutines):
- `type WatchKind uint8`: `KindData` (set by Get and Exists), `KindChild` (set by Children)
- `type Watcher interface{ Notify(ev proto.WatchEvent) }` (implementations must not block)
- `NewWatchManager() *WatchManager`; `(m) Add(path string, k WatchKind, w Watcher)`; `(m) Trigger(path string, ev proto.EventType, zxid int64)`; `(m) RemoveWatcher(w Watcher)`; `(m) Count() int`

Which watches fire: `NodeCreated` and `NodeDataChanged` fire Data watches, `NodeDeleted` fires both Data and Child watches, and `NodeChildrenChanged` fires Child watches. A watch is removed once it fires. A watcher that had both kinds of watch on a deleted node gets one `NodeDeleted`, not two (same as ZooKeeper).

Tests:

```go
func TestDataWatchFiresOnce(t *testing.T)        // Add(/a,Data,w); Trigger(/a,DataChanged,5) twice → w got exactly [{DataChanged,/a,5}]
func TestCreatedFiresDataWatch(t *testing.T)     // Add(/a,Data,w); Trigger(/a,Created) → 1 event
func TestDeleteFiresDataAndChild(t *testing.T)   // Add(/a,Data,w1); Add(/a,Child,w2); Trigger(/a,Deleted) → w1,w2 each 1 NodeDeleted
func TestChildrenChangedOnlyChild(t *testing.T)  // Add(/a,Data,w1); Add(/a,Child,w2); Trigger(/a,ChildrenChanged) → w1 0, w2 1
func TestDuplicateRegistrationCoalesces(t *testing.T) // Add same (path,kind,w) twice → 1 event
func TestRemoveWatcher(t *testing.T)             // Add; RemoveWatcher(w); Trigger → 0 events; Count()==0
func TestWatchesArePerPath(t *testing.T)         // Add(/a,Data,w); Trigger(/b,DataChanged) → 0 events; Count()==1
func TestDeleteNotifiesWatcherOnce(t *testing.T) // Add(/a,Data,w); Add(/a,Child,w); Trigger(/a,Deleted) → exactly 1 event
```

Use `map[WatchKind]map[string]map[Watcher]struct{}` behind one mutex, and call `Notify` only after removing the entries.

- [ ] Done: `go test ./internal/state/` passes

### Task 4: State machine (`internal/state/fsm.go`)

Files: `internal/state/fsm.go` and `internal/state/sessions.go`, tests in `internal/state/fsm_test.go`.

Uses `Tree` (Task 2), `WatchManager` and `Watcher` (Task 3), and `proto.Command` / `proto.SetWatches`. Provides:
- `NewFSM(wm *WatchManager) *FSM`
- `(f) Apply(index uint64, cmd *proto.Command) Result`. A nil `cmd` is a Raft no-op and only moves `LastApplied` forward. Apply takes the write lock and runs the watch triggers while still holding it.
- `type Result struct{ Err proto.ErrCode; Path string; Stat proto.Stat; SessionID int64 }`
- Reads take the read lock, and when `w != nil` they register the watch inside that lock:
  - `(f) Get(path string, w Watcher) ([]byte, proto.Stat, proto.ErrCode)`
  - `(f) Exists(path string, w Watcher) (proto.Stat, bool)`
  - `(f) Children(path string, w Watcher) ([]string, proto.Stat, proto.ErrCode)`
- `(f) SetWatches(sw *proto.SetWatches, w Watcher)`. For each path:
  - Data: if the node is gone, fire `NodeDeleted`; if `mzxid > RelZxid`, fire `NodeDataChanged`; otherwise register.
  - Exist: if the node exists, fire `NodeCreated`; otherwise register a Data watch.
  - Child: if the node is gone, fire `NodeDeleted`; if `pzxid > RelZxid`, fire `NodeChildrenChanged`; otherwise register.
- `(f) LastApplied() uint64`, `(f) HasSession(id int64) bool`, `(f) Sessions() []SessionInfo` (`SessionInfo{ID int64; TimeoutMs int32}`, sorted by ID), `(f) Digest() uint64` (tree digest mixed with the sorted sessions and dedup state)

How Apply handles each command:
- `CmdCreateSession` creates a session with `ID = int64(index)` and the timeout from `cmd.TimeoutMs`.
- Any session-scoped command from an unknown session returns `ErrSessionExpired`.
- If `cmd.Seq ≤ session.LastSeq`, return the cached `LastResult` and change nothing. A `Seq` of 0 means the request has no sequence number, so it's never treated as a retry.
- Otherwise apply it and store `(Seq, Result)`, even when the result is an error.
- `CmdCloseSession` deletes the session's ephemerals in sorted path order at zxid=index, then removes the session. For an unknown session it does nothing.
- `CmdSync` only moves `LastApplied` forward.

Tests:

```go
func TestCreateSessionIDIsIndex(t *testing.T)         // Apply(5,CreateSession{TimeoutMs:5000}) → Result.SessionID==5; HasSession(5)
func TestEphemeralNeedsLiveSession(t *testing.T)      // Create ephemeral with SessionID 99 (unknown) → ErrSessionExpired; node absent
func TestCloseSessionDeletesEphemerals(t *testing.T)  // session 1 creates /a/e2,/a/e1 (ephemeral); Apply(9,CloseSession{1}) → both gone, Stat(/a).Pzxid==9, Cversion+2;
                                                      // a Child watch on /a and Data watches on both get exactly the expected events; HasSession(1)==false
func TestDuplicateSeqReturnsCachedResult(t *testing.T) // Apply(3, Create /q/n- Seq, seq 1) → "/q/n-0000000000"; Apply(4, same cmd) → same Path; Children(/q) len 1; Digest unchanged
func TestDuplicateOfFailedWrite(t *testing.T)         // seq 2 SetData bad version → ErrBadVersion; retry seq 2 → ErrBadVersion again (cached), Version unchanged
func TestWriteAfterCloseFails(t *testing.T)           // close session then SetData from it → ErrSessionExpired
func TestNoopAndSync(t *testing.T)                    // Apply(10,nil); Apply(11,Sync) → LastApplied 11, Digest unchanged
func TestLeaderTimestampUsed(t *testing.T)            // Create with TimeMs 1234 → Stat.Ctime 1234 (no clock read)
func TestSetWatchesRules(t *testing.T)                // one case per rule above, RelZxid chosen around mzxid/pzxid; registration vs immediate fire
func TestDeterminism(t *testing.T)                    // 2000 random commands (seeded) applied to two FSMs → equal Digest
func TestNoLostWatchUnderConcurrentWrites(t *testing.T) // RF-1: 1000 rounds; goroutine A: Get(/a, w); goroutine B: Apply SetData /a.
                                                      // invariant per round: A's returned Version == final Version OR w received NodeDataChanged
func TestWriteCannotLandBetweenReadAndWatch(t *testing.T) // RF-1 without luck: testHookAfterRead fires a SetData between Get's read and its watch registration → the event still arrives
func TestSeqZeroIsNotDeduplicated(t *testing.T)       // two creates with Seq 0 → both applied
func TestCloseSessionSkipsNodesDeletedByOthers(t *testing.T) // owner's ephemeral deleted by another session and recreated as persistent → closing the owner leaves it alone
```

One `sync.RWMutex` covers the tree, the sessions and lastApplied. Each session keeps an `ephemerals map[string]struct{}`, updated on create, delete and close.

- [ ] Done: `go test -race -count=5 ./internal/state/` passes

### Task 5: Raft leader election (`internal/raft`)

Files: `internal/raft/raft.go`, `election.go`, `log.go`, `storage.go` (the `Storage` interface and `MemStorage`) and `transport.go`. Test helpers go in `internal/raft/sim_test.go` (in-memory network, cluster harness and safety checker), and tests in `internal/raft/election_test.go`.

Provides:
- `type Config struct{ ID int; Peers []int /*includes self*/; Transport Transport; Storage Storage; HeartbeatInterval, ElectionTimeoutMin, ElectionTimeoutMax time.Duration; Logger *slog.Logger }`
- `New(cfg Config) (*Node, error)` (loads storage); `(n) Start()`; `(n) Stop()`; `(n) Status() Status`; `(n) Propose(data []byte) (index, term uint64, err error)` (`ErrNotLeader`); `(n) ApplyCh() <-chan ApplyMsg`
- `(n) HandleRequestVote(a *RequestVoteArgs, r *RequestVoteReply)`, `(n) HandleAppendEntries(a *AppendEntriesArgs, r *AppendEntriesReply)`
- `type Role uint8` (`Follower, Candidate, Leader`, with `String()` returning lowercase names, since `ServerInfo.Role` is compared to "leader")
- `Status{ID int; Role Role; Term uint64; LeaderID int; CommitIndex, LastIndex, LeaderCommit uint64; LastLeaderContact time.Time; QuorumActive bool}`
- `RequestVoteArgs{Term uint64; CandidateID int; LastLogIndex, LastLogTerm uint64}`, `RequestVoteReply{Term uint64; VoteGranted bool}`
- `AppendEntriesArgs{Term uint64; LeaderID int; PrevLogIndex, PrevLogTerm uint64; Entries []Entry; LeaderCommit uint64}`, `AppendEntriesReply{Term uint64; Success bool; ConflictIndex, ConflictTerm uint64}`
- `Entry{Index, Term uint64; Data []byte}` (`Data == nil` means a leader no-op); `ApplyMsg{Index, Term uint64; Data []byte}`; `HardState{Term uint64; VotedFor int}`
- `type Transport interface{ RequestVote(ctx context.Context, to int, a *RequestVoteArgs) (*RequestVoteReply, error); AppendEntries(ctx context.Context, to int, a *AppendEntriesArgs) (*AppendEntriesReply, error) }`
- `type Storage interface{ LoadState() (HardState, []Entry, error); SaveHardState(HardState) error; Append([]Entry) error; TruncateFrom(index uint64) error; Close() error }`; `NewMemStorage() *MemStorage`
- `newSimNetwork() *simNetwork` (test only, in `sim_test.go`): `Transport(id) Transport`, `Register(id int, n *Node)`, `Disconnect(id)`, `Connect(id)`, `Partition(groups ...[]int)`, `Heal()`, `SetReliable(bool)` (unreliable mode drops 10% of messages and delays the rest by 0 to 27 ms), `SetLongReordering(bool)`
- `newSimCluster(t, n int, reliable bool) *simCluster` (test only, in `sim_test.go`): `CheckOneLeader() int`, `CheckNoLeader()`, `CheckTerms() uint64`, `Disconnect/Connect(id)`, `Partition/Heal`, `Crash(id)`, `Restart(id)` (keeps that id's Storage). A background monitor fails the test if any term ever has two leaders. Task 6 adds `One(data []byte, expected int) uint64`, `NCommitted(index uint64) (int, []byte)` and a checker that fails the test if two nodes ever apply different data at the same index, since those need committed entries.

Rules to follow. Put the Raft paper section in a comment next to each one:
- Step down whenever you see a higher term.
- Only reset the election timer when you grant a vote, get AppendEntries from the current leader, or start an election.
- Only vote for a candidate whose log is at least as up to date as yours (paper 5.4.1).
- Save the HardState before replying to a vote request.
- Never hold the mutex during an RPC or while sending on `ApplyCh`.
- CheckQuorum: a leader steps down if a majority hasn't answered within `ElectionTimeoutMax`, and `QuorumActive` reports this.

Tests:

```go
func TestInitialElection3(t *testing.T)   // within 2s exactly one leader; term unchanged after 2×ElectionTimeoutMax of quiet
func TestReElection(t *testing.T)         // disconnect leader → new leader ≤2s; reconnect → still one leader; disconnect 2 of 3 → CheckNoLeader after 2s; reconnect 1 → leader
func TestManyElections5(t *testing.T)     // 10 rounds: disconnect 2 random of 5, CheckOneLeader, reconnect; never two leaders in the same term (checker)
func TestLeaderStepsDownWithoutQuorum(t *testing.T) // isolate leader alone → within 1s its Status().Role != Leader and QuorumActive false
func TestEvenSplit4(t *testing.T)         // 4 nodes: partition 2|2 → CheckNoLeader after 2s (majority is 3, not 2); heal → exactly one leader
func TestStopLeavesNoGoroutines(t *testing.T) // 3-node cluster elects, then every node stops → goroutine count back to where it started (±2)
```

Unit tests in `internal/raft/raft_test.go` call the handlers directly:

```go
func TestVotePersistsAcrossRestart(t *testing.T) // vote for 2 in term 5, rebuild the node from the same storage → refuses 3 in term 5, still says yes to 2
func TestVoteRefusedForStaleLog(t *testing.T)    // our log ends at (index 2, term 3): no vote for last term 2, or for term 3 at index 1; yes for (2, 3)
func TestStaleRequestsRejected(t *testing.T)     // term 5 node: RequestVote and AppendEntries from older terms → refused, reply carries term 5
func TestHigherTermMakesUsFollow(t *testing.T)   // AppendEntries in term 7 → follower in term 7, LeaderID and LeaderCommit recorded
func TestProposeOnlyOnLeader(t *testing.T)       // one-node cluster elects itself, Propose → index 1; a follower → ErrNotLeader
func TestNewRejectsBadConfig(t *testing.T)       // missing transport/storage, self not in Peers, duplicate or zero ids, bad timings → error
func TestRoleString(t *testing.T)                // "follower", "candidate", "leader"
func TestMemStorage(t *testing.T)                // append, truncate, append again; LoadState returns copies
```

This task covers the election, heartbeat-only AppendEntries, `MemStorage` and `sim_test.go`.

- [x] Done (Nov 5): `go test -race -count=20 ./internal/raft/` passes (the whole package, since `-run Election` would skip two of the tests)

### Task 6: Raft log replication, commit and apply

Files: change `internal/raft/raft.go` and `log.go`, add `internal/raft/replicate.go`, tests in `internal/raft/replicate_test.go`. Also add `One`, `NCommitted` and the apply checker to `sim_test.go` (see Task 5).

No new API. `Propose`, `ApplyCh` and `Status.CommitIndex` / `LeaderCommit` start working for real.

Rules:
- A new leader appends a no-op entry straight away.
- The leader only commits index N when a majority has `matchIndex ≥ N` and `log[N].Term == currentTerm` (paper 5.4.2).
- A follower only truncates from the first index that actually conflicts. A duplicate or reordered RPC with matching entries must not truncate anything.
- Fast backup uses `ConflictTerm/ConflictIndex`.
- At most `MaxAppendEntries = 256` entries per RPC.
- One applier goroutine sends committed entries to `ApplyCh` in order, and the leader saves its own entry to disk before counting it.

Tests:

```go
func TestBasicAgree(t *testing.T)        // 3 proposals via One(data,3) → increasing indices; every node applied identical sequence (no-ops included)
func TestFollowerFailure(t *testing.T)   // disconnect 1 follower → One(x,2) commits; disconnect 2nd → proposal not committed after 2s (NCommitted==0)
func TestLeaderFailure(t *testing.T)     // disconnect leader → new leader commits One(x,2); old leader's uncommitted Propose never appears
func TestRejoin(t *testing.T)            // partitioned old leader appends 3 entries; new leader commits 1; old rejoins → its entries replaced, all agree
func TestBackup(t *testing.T)            // 5 nodes, 50 entries into minority leader, 50 into majority, swap partitions repeatedly → all agree in < 10s
func TestConcurrentProposals(t *testing.T) // 5 goroutines × 10 Propose → all 50 committed exactly once
func TestRPCCount(t *testing.T)          // 10 sequential commits use < 3×(10+1)×(n-1) AppendEntries calls (no per-heartbeat flooding)
```

Use one replication goroutine per peer.

- [x] Done (Nov 12): `go test -race -count=20 ./internal/raft/` passes. Two extra tests: `TestUnreliableAgree` (20 concurrent commits on a lossy 5-node network) and direct tests of the follower rules (`TestNoCommitByCountForOldTerm`, `TestAppendTruncatesOnlyOnConflict`, `TestAppendConflictHints`, `TestFollowerCommitCappedByNewEntries`). A peer only gets a separate heartbeat if nothing was sent to it for 50 ms, and a commit is pushed to followers at once instead of waiting for the next heartbeat.

### Task 7: Raft on disk (WAL), crash and restart, stress tests

Files: `internal/raft/wal.go`, tests in `internal/raft/wal_test.go` and `internal/raft/persist_test.go`.

Provides `OpenFileStorage(dir string, fsync bool) (*FileStorage, error)`, which implements `Storage`.

Each record is `[u32 len][u32 crc32c(payload)][payload]`, where the payload is `[u8 type]` followed by a big-endian body:
- `HardState{term u64, vote i64}`
- `Entry{index u64, term u64, data}`
- `Truncate{from u64}`

Every `Append`, `SaveHardState` and `TruncateFrom` call ends with one fsync (when fsync is on), and the directory gets fsynced once after the file is created. When loading, a short record or a bad CRC marks the end of the log: truncate the file there and log a warning.

Tests:

```go
func TestWALRoundTrip(t *testing.T)        // SaveHardState{3,2}; Append e1..e5; TruncateFrom(4); Append e4'(term 4) → reopen: HardState{3,2}, entries e1,e2,e3,e4'
func TestWALTornTail(t *testing.T)         // append 3 entries, write 7 garbage bytes at EOF → reopen yields 3 entries; next Append then reopen yields 4
func TestWALCorruptCRC(t *testing.T)       // flip a byte in record 3 of 5 → reopen yields records 1–2 only
func TestPersistRestartAll(t *testing.T)   // FileStorage in t.TempDir(); commit 10; Crash all; Restart all → One(x,3) works and old entries re-applied identically
func TestPersistLeaderCrash(t *testing.T)  // crash leader after Propose before commit, restart → safety checker clean
func TestFigure8Unreliable(t *testing.T)   // unreliable+long reordering, 1000 rounds of random Propose/Crash/Restart/Disconnect → checker clean; final One(x,5) within 10s
func TestChurn(t *testing.T)               // 5 nodes, clients proposing while nodes crash/restart for 5s → all committed values agree
```

`simCluster` needs an option to use `FileStorage`.

- [x] Done (Nov 12): `make stress` passes 50 out of 50 (the Raft check from section 7).

Notes from doing it:
- Entry records carry one more byte than listed above, saying whether there is data at all, so a leader's no-op (nil data) doesn't come back as an empty command.
- `newSimClusterOnDisk` runs the simulator on `FileStorage`: a crash closes the file and a restart reads it back.
- `TestChurn` keeps at most two nodes broken at a time. With no limit, most nodes end up down and nothing can commit, which made the test fail 3 times in 10 for no real reason.
- Extra tests: `TestWALEmptyDir`, `TestPersistFollowerRestarts`, and in the server `TestRestartKeepsDataOnDisk` (a one-node server restarts from its data dir and still has its data) and `TestNewNeedsDataDirForRaft`.
- Planting bugs showed that the stress tests do not reliably catch "commit an old-term entry by counting" or "truncate on every AppendEntries"; those two are caught by `TestNoCommitByCountForOldTerm` and `TestAppendTruncatesOnlyOnConflict` from Task 6, so keep those tests.

### Task 8: Peer transport over TCP (`internal/server/peer.go`)

Files: `internal/server/peer.go`, tests in `internal/server/peer_test.go`.

These are unexported because only `server` uses them. `raft` itself doesn't do any networking.
- `newPeerServer() *peerServer`; `(s) register(name string, rcvr any) error`; `(s) serve(l net.Listener)`; `(s) close()`. It wraps `rpc.NewServer()`, and one listener carries both the `Raft.*` and `Peer.*` services.
- `newPeerClient(self int, addrs map[int]string, filter func(to int) bool) *peerClient`; `(c) call(ctx context.Context, to int, method string, args, reply any) error`; `(c) close()`
  - It uses `rpc.Client.Go` and selects on `ctx.Done()`.
  - On `rpc.ErrShutdown` or any I/O error it drops the cached client and dials again. If the failed client was a cached one (not freshly dialled), the call is retried once on the new connection, so a peer restart costs one failed dial, not a failed RPC.
  - If `filter(to)` returns false, it returns `errUnreachable` straight away (used for fault injection in tests).
- `newRaftTransport(c *peerClient) raft.Transport`, and `type RaftService struct{ Node *raft.Node }` with `RequestVote(a *raft.RequestVoteArgs, r *raft.RequestVoteReply) error` and `AppendEntries(...) error`. `RaftService` is exported because `net/rpc` needs exported methods.

Tests:

```go
func TestCallRoundTrip(t *testing.T)            // Echo service over loopback → reply equals args
func TestFilterBlocksCall(t *testing.T)         // filter returns false for peer 2 → errUnreachable, no dial attempted
func TestCallHonorsContext(t *testing.T)        // service sleeps 1s, ctx 100ms → error within 200ms
func TestRedialAfterPeerRestart(t *testing.T)   // close server, start a new one on same addr → next call succeeds
func TestRaftOverTCP(t *testing.T)              // 3 raft nodes over peer transport on loopback → one leader ≤2s; One-style commit of 5 entries
```

- [ ] Done: `go test -race ./internal/server/` passes

### Task 9: Server core and `DevLog` (one server)

Files: `internal/server/config.go`, `server.go`, `conn.go`, `propose.go`, `apply.go` and `devlog.go`, and `internal/cluster/inprocess.go` (only n=1 on `DevLog` for now; Task 11 adds more servers). Tests in `internal/server/server_test.go` and `internal/server/rawclient_test.go`.

Uses `state.FSM`, `state.WatchManager`, `proto`, and `raft.ApplyMsg` / `Status` / `Role`. Provides:
- `type Consensus interface{ Propose(data []byte) (index, term uint64, err error); ApplyCh() <-chan raft.ApplyMsg; Status() raft.Status; Stop() }` (`*raft.Node` already matches it)
- `NewDevLog() *DevLog`, exported so `internal/cluster` can use it. It commits as soon as you propose, and `Status()` always reports `Role: Leader, QuorumActive: true` with `CommitIndex` at the last index.
- `type Config struct{ ID int; PeerAddrs map[int]string; ClientAddr, DataDir string; Fsync bool; Heartbeat, ElectionMin, ElectionMax time.Duration; SessionTimeoutMin, SessionTimeoutMax, TouchInterval, ExpiryTick, ProposeTimeout, CatchUpWait time.Duration; PeerListener, ClientListener net.Listener; PeerFilter func(to int) bool; Consensus Consensus; Hooks *TestHooks; Logger *slog.Logger }`
- `DefaultConfig() Config` (the values from section 2) and `type TestHooks struct{ DropResponseAfterApply func(op proto.OpCode) bool; StallWriter func(sessionID int64) bool }`. `StallWriter` makes a connection's writer goroutine stop writing, like a stuck socket. Without it the kernel's socket buffers would soak up the frames and the slow-consumer test wouldn't actually test anything.
- `New(cfg Config) (*Server, error)`; `(s) Start() error`; `(s) Close() error`; `(s) Info() proto.ServerInfo`; `(s) ClientAddr() string`

Each connection runs three goroutines:
- The reader answers `OpPing` itself (it touches the session and queues the reply) and puts everything else on the worker's queue.
- The worker handles one request at a time. Reads go to the FSM, with the connection as the `Watcher` when `Watch` is set. Writes go through `s.propose(ctx, cmd)`.
- The writer drains the outbound queue (`chan *proto.ServerFrame`, capacity 1024).

`conn.Notify` never blocks. If the queue is full, it marks the connection as broken, closes it and sends nothing more on it. A response's `Zxid` is `s.fsm.LastApplied()` at the moment it's sent.

`(s) propose(ctx, cmd *proto.Command) (state.Result, error)` gives the command a PID (the boot nonce is `time.Now().UnixNano()` at Start) and registers a waiter. On the leader it fills in `TimeMs` and calls `Propose`; the follower path comes in Task 11. It then waits up to `ProposeTimeout` and returns `ErrNotReady` if nothing arrives.

Admin connections (`ConnectRequest.Admin`) can only send `OpServerInfo`.

Tests (they use a small raw-protocol client over TCP):

```go
func TestCRUDOverWire(t *testing.T)        // connect (new session) → create /a "x", get → "x" Version 0, set v0 → Version 1, ls / → ["a"], delete v1, exists → false
func TestFIFOPerConnection(t *testing.T)   // pipeline without waiting: Create /a (seq 1), Get /a → Get returns OK with data (processed after create)
func TestWatchEventPrecedesNewData(t *testing.T) // conn A GetW /a; conn B Set /a; A sends Get /a → on A the WatchEvent frame arrives before the Get response with Version 1
func TestDuplicateSeqOverWire(t *testing.T) // send Create /q/n- Seq mode with Seq 1 twice → both responses Path "/q/n-0000000000"; ls /q has 1 child
func TestSlowConsumerDoesNotStallApply(t *testing.T) // RF-2: Hooks.StallWriter(S)=true; S sets 2000 GetW on /w/i; conn F does 2000 Set /w/i → all complete < 5s; S's conn closed by server (queue of 1024 overflowed)
func TestServerInfoAdmin(t *testing.T)     // admin connect → Info.Role "leader", Serving true, LastApplied ≥ 1
```

- [x] Done (Nov 11): `go test -race ./internal/server/` passes. Task 8's `peer.go` went in at the same time because `propose` and the tracker need it to compile.

### Task 10: Sessions (one server)

Handshake, pings, the session tracker, expiry through the log and the reconnect rules.

Files: `internal/server/session.go`, `tracker.go` and `handshake.go`, tests in `internal/server/session_test.go`.

Handshake:
- With `SessionID == 0`, clamp the timeout to [Min, Max] and propose `CmdCreateSession`.
- Otherwise, if `s.fsm.LastApplied() < LastZxid`, wait up to `CatchUpWait` and then return `ErrNotReady`. An unknown session gets `ErrSessionExpired`. A known one is attached to this connection and touched.

Tracker:
- `localTouch map[int64]time.Time`, updated on every ping and every request.
- Every `TouchInterval`, the leader merges it into `lastSeen`, and a follower sends it to the leader with `Peer.Touch` (Task 11).
- When a server becomes leader, or applies a CreateSession, it sets `lastSeen = now` for every session. That's the grace period a new leader gives everyone.
- Every `ExpiryTick`, while it's leader and `QuorumActive`, it proposes `CmdCloseSession` for each session where `now − lastSeen > timeout` that isn't already in `expiring`.

When the apply loop applies a `CmdCloseSession` for a session attached to this server, it sends `WatchEvent{Type: EventSessionExpired}` and closes the connection. A client's `OpCloseSession` proposes `CmdCloseSession`; then the server responds and closes.

Tests (with a 2 s timeout):

```go
func TestTimeoutClamped(t *testing.T)                // request 100ms → ConnectResponse.TimeoutMs 2000; request 10m → 60000
func TestSessionExpiresWithoutPings(t *testing.T)    // create ephemeral, stop pinging at t0 → still present at t0+1s; gone by t0+3s; watcher on another conn gets NodeDeleted
func TestPingsKeepSessionAlive(t *testing.T)         // ping every 600ms for 6s → ephemeral still present
func TestCloseSessionDeletesEphemeralsNow(t *testing.T) // OpCloseSession → ephemeral gone ≤ 200ms
func TestExpiredSessionNotified(t *testing.T)        // stop pings → client conn receives EventSessionExpired then EOF
func TestReconnectUnknownSession(t *testing.T)       // ConnectRequest{SessionID: 999} → ErrSessionExpired
func TestReconnectBehindClientZxid(t *testing.T)     // ConnectRequest{LastZxid: LastApplied+1000} → ErrNotReady after ~CatchUpWait
func TestReconnectKeepsEphemerals(t *testing.T)      // drop TCP, reconnect same SessionID within timeout → ephemeral present, session id same
func TestDroppedResponseRetrySafe(t *testing.T)      // Hooks.DropResponseAfterApply(OpCreate) once → conn closed; reconnect same session, resend same Seq → same Path, 1 child
```

- [x] Done (Nov 11): `go test -race -count=3 ./internal/server/` passes

### Task 11: Several servers

Raft integration, forwarding to the leader, the serving rule, and the in-process cluster for tests.

Files: add `internal/server/peer_service.go` and `serving.go`, change `server.go`, `propose.go` and `tracker.go`, and extend `internal/cluster/inprocess.go` to n>1 with real Raft, Kill, Restart and Partition. Tests in `internal/server/cluster_test.go`, in the external package `server_test` so they can import `client` and `internal/cluster` without an import cycle.

What changes:
- `server.New` builds a `raft.Node` with `OpenFileStorage(DataDir, Fsync)` and a peer transport, unless `cfg.Consensus` is set. `Config.Storage` (added in Task 11) overrides the storage: the in-process cluster passes one `MemStorage` per id so a restarted server keeps its log. `openStorage` opens a `FileStorage` in `DataDir`, and refuses an empty `DataDir`.
- `PeerService` gets two methods: `Forward(a *ForwardArgs, r *ForwardReply) error` (`ForwardArgs{Cmd proto.Command}`, `ForwardReply{Index, Term uint64; NotLeader bool}`; the leader fills in `TimeMs`) and `Touch(a *TouchArgs, r *TouchReply) error` (`TouchArgs{IDs []int64}`).
- On a follower, `propose` calls `Peer.Forward` on `Status().LeaderID`. If there's no leader, or the reply says `NotLeader`, it returns `ErrNotReady` right away.
- The serving rule:
  `serving = caughtUp && ((Role==Leader && QuorumActive) || (Role==Follower && now−LastLeaderContact ≤ ElectionMax))`.
  `caughtUp` is a latch: it's set once `s.fsm.LastApplied() ≥` the first `CommitIndex > 0` seen after boot, and never resets.
  While a server isn't serving, the handshake and all ops return `ErrNotReady`, and once it has not been serving for more than `ElectionMax` it closes all its client connections.
- `cluster.NewInProcess(t testing.TB, n int, opts ...Option) *InProcess`. It uses pre-created loopback listeners and `t.TempDir()` for data, with `Fsync` off unless you pass `WithFsync()`. Methods:
  - `Addrs() []string`, `Addr(id int) string`, `Leader(t) int` (waits for one)
  - `Kill(id)`, `Restart(id)` (same addresses and directory), `Partition(groups ...[]int)`, `Heal()`
  - `Info(id) proto.ServerInfo`, `WaitConverged(t)` (same LastApplied and Digest on every live server), `Server(id) *server.Server`

Tests:

```go
func TestWriteViaFollower(t *testing.T)               // client on follower creates /a → Get on every server (after WaitConverged) returns data
func TestReadYourWritesOnFollower(t *testing.T)       // on follower: Set /a v→v+1 then immediately Get on same conn → Version v+1 (G4)
func TestReplicasConverge(t *testing.T)               // subtests n=3,4,5: 500 mixed ops via one conn per server → WaitConverged; Digests equal
func TestSessionSurvivesLeaderFailover(t *testing.T)  // session on follower F with ephemeral; Kill(leader) → after 2×timeout ephemeral still exists (G8 grace)
func TestExpiryDecidedOnceAcrossServers(t *testing.T) // session on server 2 stops pinging → ephemeral disappears on all 3; LastApplied of the CloseSession entry equal on all
func TestPartitionedServerStopsServing(t *testing.T)  // RF-5: Partition({old leader},{others}) → within 1s old leader Info.Serving false and its client conns closed; majority elects and serves
func TestRestartedServerDoesNotServeUntilCaughtUp(t *testing.T) // RF-5: Kill(3); create 2000 nodes; Restart(3); fresh client pinned to server 3 only (retry connect) → first successful Children("/big") has len 2000
func TestNoMajorityNoWrites(t *testing.T)             // Kill 2 of 3 → write returns ErrNotReady/deadline; survivor Info.Serving false within 1s; Restart one → writes succeed
```

- [x] Done (Nov 12): `go test -race -count=3 ./internal/server/` passes on real Raft. The code went in on Nov 11; the tests waited for Task 6 behind a `multiserver` build tag, which is gone now, so they run in `make check`.

### Task 12: Client library basics (`client`)

Files: `client/client.go`, `conn.go`, `ops.go`, `watch.go`, `errors.go` and `options.go`. Tests in `client/client_test.go`, in the external package `client_test` because `internal/cluster` imports `client`.

Provides:
- `Connect(ctx context.Context, servers []string, opts ...Option) (*Client, error)`, with options `WithSessionTimeout(time.Duration)`, `WithFixedOrder()` (don't shuffle the server list) and `WithLogger(*slog.Logger)`.
- Operations, which all take a `ctx`:
  - `Create(ctx, path string, data []byte, mode proto.CreateMode) (string, error)`
  - `Delete(ctx, path string, version int32) error`
  - `SetData(ctx, path string, data []byte, version int32) (Stat, error)`
  - `Get(ctx, path string) ([]byte, Stat, error)`
  - `GetW(ctx, path string) ([]byte, Stat, <-chan Event, error)`
  - `Exists(ctx, path string) (bool, Stat, error)`
  - `ExistsW(ctx, path string) (bool, Stat, <-chan Event, error)`
  - `Children(ctx, path string) ([]string, Stat, error)`
  - `ChildrenW(ctx, path string) ([]string, Stat, <-chan Event, error)`
  - `Sync(ctx, path string) error`
  - `EnsurePath(ctx, path string) error` (creates any missing persistent parents and ignores `ErrNodeExists`)
- `SessionID() int64`, `ConnectedServer() string`, `State() State`, `WatchState() <-chan State` (a new buffered channel each call), `Expired() <-chan struct{}`, `Close() error` (sends `OpCloseSession`)
- Two helpers for tests and demos. `Abandon()` drops the TCP connection and stops every goroutine without closing the session, for good. `Freeze(d time.Duration)` stops pings, read timeouts and reconnects for `d` and then carries on, which acts like a GC pause or SIGSTOP inside one process and works on any OS.
- `ServerInfo(ctx, addr string) (proto.ServerInfo, error)` (uses an admin connection)
- `type Stat = proto.Stat`; `type Event = proto.WatchEvent`; `State` is one of `StateConnecting, StateConnected, StateDisconnected, StateExpired, StateClosed`
- Mode constants `Persistent, Ephemeral, Sequential, EphemeralSequential`
- Errors `ErrNoNode, ErrNodeExists, ErrBadVersion, ErrNotEmpty, ErrNoChildrenForEphemerals, ErrBadArguments, ErrSessionExpired, ErrConnectionLoss` (the deadline passed and we don't know if the write happened) and `ErrClosed`

Rules inside the client:
- A `writeMu` is held from sending a write until its final response, so a session only ever has one write outstanding.
- `seq` starts at 1 and goes up by one per write.
- `lastZxid` is the largest zxid seen in any response or event.
- Ping every timeout/3. If no frame arrives for 2·timeout/3, treat the connection as lost.
- A watch channel has capacity 1, gets exactly one Event and is then closed. When the session expires, every outstanding watch channel gets `EventSessionExpired`.
- The server sends one `NodeDeleted` per connection even if the client had both a data watch and a child watch on that node, so the client passes that one event to every watch channel it has for the path.

Tests (on `cluster.NewInProcess` with n=1, then n=3):

```go
func TestClientCRUD(t *testing.T)            // Create/Get/SetData(v)/Children/Delete; errors map: Get missing → errors.Is(err, ErrNoNode); SetData bad version → ErrBadVersion
func TestClientWatchOneShot(t *testing.T)    // GetW /a; SetData twice → channel yields exactly one Event{NodeDataChanged,/a} then closed
func TestClientChildWatch(t *testing.T)      // ChildrenW /p; Create /p/c → NodeChildrenChanged
func TestClientExistsWatch(t *testing.T)     // ExistsW /x (false); Create /x → NodeCreated
func TestIdleClientStaysAlive(t *testing.T)  // timeout 2s, idle 6s → ephemeral exists, State Connected
func TestCloseRemovesEphemerals(t *testing.T) // Close() → other client sees ephemeral gone ≤ 500ms
func TestAbandonExpires(t *testing.T)        // Abandon() → other client sees ephemeral gone within timeout+1s
```

- [x] Done (Nov 11): `go test -race ./client/` passes with n=1 and n=3. Ops already retry on `ErrNotReady` with the same seq (50 ms to 1 s backoff); reconnecting is still Task 13.

### Task 13: Client reconnects, retries and watch re-registration

Files: change `client/conn.go` and `client/watch.go`, tests in `client/reconnect_test.go` (package `client_test`).

Same API, new behaviour:
- When the connection drops, the state becomes `StateDisconnected` and the client tries the servers in turn, starting with the next one, backing off from 50 ms to 1 s.
- Each attempt sends `ConnectRequest{SessionID, TimeoutMs, LastZxid}`. If a server replies `ErrNotReady`, move on to the next one.
- Once connected, send `OpSetWatches{RelZxid: lastZxid, Data, Exist, Child}`, resend pending requests in xid order (the write keeps its seq) and switch to `StateConnected`.
- If a server replies `ErrSessionExpired`, switch to `StateExpired`, close `Expired()` and fail every op with `ErrSessionExpired`.
- An op whose `ctx` runs out while disconnected returns `ErrConnectionLoss`.

Tests (in-process cluster with n=3):

```go
func TestReconnectToAnotherServer(t *testing.T)   // client pinned first to server 2 with ephemeral; Kill(2) → next op succeeds; SessionID unchanged; ConnectedServer != addr2; ephemeral exists
func TestWatchSurvivesReconnect(t *testing.T)     // GetW /a on server 2; Kill(2); other client Set /a → watch channel receives NodeDataChanged (via SetWatches or live)
func TestMissedChangeFiresOnSetWatches(t *testing.T) // GetW /a; Partition client's server away; other client Set /a on majority; client reconnects → event delivered immediately
func TestInFlightWriteDuringLeaderKill(t *testing.T) // RF-3: client pinned to leader does 200 sequential Create /seq/n- (10s ctx each); Kill(leader) at op 100
                                                  // → all 200 return nil; returned paths are distinct and equal the set Children("/seq") (len 200: no duplicate, none lost)
func TestReconnectRacingExpiry(t *testing.T)      // RF-4: 30 trials, timeout 2s: Freeze(2s + random[-300ms,+300ms]) → after settle: either State Connected AND ephemeral exists,
                                                  // or State Expired AND ephemeral gone on all servers; never Connected with ephemeral gone
func TestMonotonicReadsAcrossServers(t *testing.T) // client writes v=5 via server 1, server 3 partitioned (stale); reconnect forced to 3 → connect refused until 3 catches up; first Get Version ≥ 5
func TestSyncThenGetIsFresh(t *testing.T)          // A on server 1 Sets /a; B on server 3 (immediately) Sync then Get → sees A's version (G6)
func TestExpiredSurfaced(t *testing.T)            // Freeze(timeout+1s) → Expired() closed, outstanding watch gets EventSessionExpired, Get → ErrSessionExpired
```

- [x] Done (Nov 12): `go test -race -count=3 ./client/` passes.

Notes from doing it:
- Instead of resending pending requests from the reconnect code, every op that was waiting retries itself once the client is connected again. Writes still go one at a time with the same seq, so the result is the same; only the order between ops from different goroutines isn't fixed, and nothing promised it was.
- The client remembers which `ExistsW` watches were set on a missing node, so `SetWatches` can send them as Exist watches.
- Planting bugs showed `TestInFlightWriteDuringLeaderKill` rarely catches "new seq on retry" (the kill seldom lands between commit and reply), and `TestMonotonicReadsAcrossServers` doesn't catch a missing `LastZxid` (the restarted server is caught up before it serves). Two deterministic tests cover those: `TestRetryAfterDroppedReplyCreatesOnce` (a server drops the reply after applying a create) and `TestReconnectSendsLastZxid` (a fake server records the reconnect request).

### Task 14: Lock and leader election recipes (`recipes`)

Files: `recipes/seqwait.go`, `lock.go` and `election.go`, tests in `recipes/seqwait_test.go`, `lock_test.go` and `election_test.go`.

Only `Mutex` and `Candidate` are public. The shared helpers are unexported:
- `enqueue(ctx, c *client.Client, dir, prefix string, data []byte) (name string, err error)` runs `EnsurePath(dir)` and creates an EphemeralSequential node.
- `waitTurn(ctx, c *client.Client, dir, prefix, name string) error` loops:
  1. `Children(dir)`, keep the names with the prefix and sort them by sequence number.
  2. If `name` is first, return.
  3. Otherwise call `ExistsW` on the node just before it. If that node is already gone, go back to step 1. If not, wait for the event, `ctx.Done()` or `c.Expired()`.

  If its own node has disappeared, it returns `client.ErrSessionExpired`. An unexported `var testHookBeforeExists func()` runs between `Children` and `ExistsW`, for the vanishing-predecessor test.
- `seqOf(name string) (int64, error)` reads the last 10 digits.

Public API:
- `NewMutex(c *client.Client, dir string) *Mutex`; `(m) Lock(ctx) error`; `(m) Unlock(ctx) error`; `(m) Token() int64`; `(m) Lost() <-chan struct{}` (closed if the session expires while the lock is held)
- `NewCandidate(c *client.Client, dir, id string) *Candidate`; `(e) Campaign(ctx) error` (node data is `id`); `(e) Resign(ctx) error`; `(e) Leader(ctx) (string, error)` (data of the lowest node); `(e) Lost() <-chan struct{}`

Tests (in-process cluster with n=3, clients spread over the servers):

```go
func TestLockMutualExclusion(t *testing.T)     // 5 clients × 20 Lock/Unlock; in CS: atomic holders++ (assert ==1), Get/Set counter; final counter == 100
func TestLockHandoffOnHolderExpiry(t *testing.T) // holder Abandon() → next waiter acquires within timeout+1s; old holder never Unlocks
func TestNoHerdEffect(t *testing.T)            // 10 waiters; count watch events delivered per Unlock across all waiter clients == 1
func TestPredecessorVanishesBeforeWatch(t *testing.T) // waitTurn: predecessor deleted between Children and ExistsW (hook) → returns without waiting for an event
func TestTokenIncreases(t *testing.T)          // successive holders' Token() strictly increasing
func TestElectionSingleLeader(t *testing.T)    // 3 candidates → exactly one Campaign returns; Leader() == its id from every client
func TestElectionFailover(t *testing.T)        // leader Abandon() → exactly one of the remaining becomes leader within timeout+1s; Leader() updates
func TestResignHandsOver(t *testing.T)         // Resign → next candidate leads ≤ 500ms
```

- [x] Done (Nov 12): `go test -race -count=3 ./recipes/` passes.

Notes from doing it:
- `waitTurn` also has `testHookWoken`, which `TestNoHerdEffect` uses to count how many waiters one Unlock wakes.
- `TestPredecessorVanishesBeforeWatch` keeps both clients on one server. Across servers, `ExistsW` may still see the deleted node (reads are local, G5) and then get woken by the delete event, so the "already gone" path never runs; planting a bug there showed the test passing anyway.
- Extra tests: `TestSeqOf`, `TestWaitTurnOwnNodeGone` and `TestLostClosesOnExpiry`.

### Task 15: Binaries, real-process cluster and an e2e smoke test

Files: `cmd/zkserver/main.go`, `cmd/zkcli/main.go`, `ops.go`, `cluster.go` and `recipes.go`, and `internal/cluster/procs.go`. Test in `tests/e2e_smoke_test.go` (`//go:build e2e`).

What gets built:
- `zkserver -id N -peers 1=127.0.0.1:7001,2=... -client 127.0.0.1:800N -data DIR [-fsync=true] [-session-min 2s ...]`, logging slog JSON to stderr.
- `zkcli -servers a,b,c [-timeout 5s] [-fixed] <cmd>`. `-fixed` means `WithFixedOrder()`, which pins a demo client to one server. Commands:
  - `create [-e] [-s] P DATA`, `get [-w] P`, `set P DATA [-v N]`, `delete P [-v N]`
  - `ls [-w] P`, `stat P`, `sync P`, `info`
  - `watch P` (re-arms itself and prints every event)
  - `hold P [DATA]` (creates an ephemeral, prints the session id and server, logs state changes and then waits)
- `zkcli cluster -dir ~/.zkdata <start -n 3|4|5 | stop | kill ID | pause ID | resume ID | restart ID | status | leader | wipe>`. It keeps its state in `DIR/cluster.json` (pids and addresses) and the logs in `DIR/<id>/server.log`.
- `zkcli -servers ... lock -dir /locks/demo -id A -hold 5s` and `zkcli ... elect -dir /election/demo -id A`, which print each change with a timestamp.
- `cluster.Start(o Options) (*Procs, error)` (`Options{N int; BaseDir, ServerBin string; ExtraArgs []string}`), `cluster.Open(baseDir string) (*Procs, error)`, `(c) Kill(id) error` (SIGKILL), `(c) Pause(id)` / `Resume(id)` (SIGSTOP/SIGCONT, Unix only), `(c) Restart(id) error`, `(c) Stop() error`, `(c) ClientAddrs() []string`, `(c) Info(ctx, id) (proto.ServerInfo, error)`, `(c) WaitLeader(ctx) (int, error)`, `(c) WaitConverged(ctx) error`

Test:

```go
func TestE2EStartKillRestart(t *testing.T) // TestMain builds binaries into t.TempDir; Start N=3 in t.TempDir; client creates /a; Kill(leader); Create /b succeeds ≤ 3s;
                                           // Restart(killed) → WaitConverged ≤ 10s; Info on all 3: equal LastApplied and Digest
```

- [x] Done (Nov 12): `make build && make e2e` passes.

Notes from doing it:
- `pause` and `resume` aren't built, as item 3 of the cut list says.
- Signals and keeping servers running after the terminal closes are in `procs_unix.go`; `procs_other.go` is a best-effort fallback so the code still builds on Windows (use WSL for the demos).
- `cluster wipe` only deletes `cluster.json` and the numbered server folders, and refuses a folder without a cluster, so a wrong `-dir` can't delete anything else.
- Extra test: `TestE2ECLI` runs the real `zkcli` against a real cluster (create, set, get, ls, info).

### Task 16: E2E failure tests, demo scripts and the runbook

Files: `tests/e2e_failures_test.go`, `scripts/demo-{leader-crash,follower-restart,session-expiry,reconnect,lock,election,majority-loss}.sh` and `docs/demo-runbook.md`.

Each script is 10 to 30 lines calling `bin/zkcli` (its `cluster`, data, `lock` and `elect` commands). It prints each step before running it and waits with `read -p` between steps during the live demo. `DEMO_AUTO=1` skips the waits for rehearsals. The runbook has, for each demo, the commands, what the audience should see, rough timings and what to do if something goes wrong.

Tests, one per demo (D1 to D7):

```go
func TestE2ELeaderCrash(t *testing.T)      // D1: writer loop on follower; Kill(leader) → max gap between successful writes < 3s; new leader term > old
func TestE2EFollowerRestart(t *testing.T)  // D2: Kill(follower); 200 creates; Restart → WaitConverged; Digest equal
func TestE2ESessionExpiry(t *testing.T)    // D3: spawn `zkcli hold /app/w1` process; watcher (other server) ChildrenW /app; SIGKILL holder → event within 5s+1s; ls /app empty on all servers
func TestE2EReconnect(t *testing.T)        // D4: `hold` pinned to server 2; Kill(2) → hold process log shows reconnect, same session id; /app/w1 still exists after 2×timeout
func TestE2ELockHandoff(t *testing.T)      // D5: 3 `zkcli lock` processes; SIGKILL holder → exactly one other prints ACQUIRED within timeout+1s
func TestE2EElection(t *testing.T)         // D6: 3 `zkcli elect`; SIGKILL leader → one new LEADER line; Leader() consistent
func TestE2EMajorityLoss(t *testing.T)     // D7: Kill 2 of 3 → write fails within its deadline; survivor Serving false; Restart 1 → write succeeds
func TestE2EPausedLeader(t *testing.T)     // Pause(leader) 3s (SIGSTOP), Resume → it rejoins as follower; no committed write lost; WaitConverged
```

Fix whatever bugs these turn up.

- [x] Done (Nov 12): `make e2e` passes 3 times in a row, and every script exits 0 with `DEMO_AUTO=1`.

Notes from doing it:
- `TestE2EPausedLeader` isn't written, since `pause`/`resume` are on the cut list.
- The scripts share `scripts/lib.sh`. They run with `set -e` and every wait has a time limit, so a demo that doesn't do what it should fails the rehearsal instead of hanging.
- Measured in the e2e tests: writes through a follower paused for about 0.3 s when the leader was killed, and with a 2 s session timeout the lock and election handoffs took about 2.2 s.
- Planting bugs (client never reconnects, server never expires sessions) made D4 and D3 fail, so these tests do check the real behaviour.

### Task 17: Consistency checks (stretch goal)

Linearizability and per-client ordering under faults.

Files: `tests/lin_model_test.go`, `lin_workload_test.go` and `lin_test.go` (`//go:build linearizability`). Add Porcupine with `go get github.com/anishathalye/porcupine@latest` (tests only).

How it works:
- The model's state is `(value string, version int32)` of `/reg`. The operations are `Set` (unconditional), `CAS` (SetData with a version, giving ok or ErrBadVersion) and `SyncGet` (Sync, then Get).
- Each operation is recorded with call and return times from `time.Now().UnixNano()`.
- An op that fails with `ErrConnectionLoss` is recorded with a return time of infinity, which is how Porcupine handles results we can't be sure about.

Tests:

```go
func TestLinearizableUnderFaults(t *testing.T)  // in-process cluster n=5; 5 clients × 30s random Set/CAS/SyncGet; nemesis every 1s: random Partition/Heal/Kill/Restart (≤2 down)
                                                // → porcupine.CheckOperations(model, history) == true; also run with n=3
func TestPlainReadsMonotonicPerClient(t *testing.T) // same nemesis; each client alternates Set (own) and plain Get → per client: observed Version never decreases; Get after own Set ≥ that Set's Version (G3/G4)
func TestNoLostWatchUnderFaults(t *testing.T)   // 3 watchers re-arm GetW /reg in a loop; for every committed version > watcher's last seen version, watcher eventually sees ≥1 event (G7)
```

If these find real violations, fix them before calling the task done.

- [x] Done (Nov 12): `make lin` passes 5 times.

Notes from doing it:
- `lin_model_test.go` also checks the model itself on hand-written histories: a legal one passes, and a stale read and a double-applied write are rejected.
- In one run on 5 servers, Porcupine checked about 85,000 operations; the nemesis made 7 partitions, 5 or 6 kills and a few restarts in 30 s.
- Planting a bug where the client's `Sync` does nothing made the history non-linearizable (caught). Planting "no duplicate check" was not caught, because the random faults rarely lose a reply right after a commit; `TestRetryAfterDroppedReplyCreatesOnce` covers that.

### Task 18: Latency and failover benchmarks

Files: `cmd/zkcli/bench.go`, `results/` and `docs/results.md`. (`scripts/plot.py` is cut for now.)

Uses `client` and `cluster.Procs`. Provides two commands.

`zkcli bench latency -dir ~/.zkdata -n 3|5 -op create|set|get|exists|syncget -target leader|follower -ops 10000 -warmup 1000 -clients 1|8 -runs 5 -out results/latency.csv` starts its own cluster through `cluster.Start` with fsync on (`-fsync=false` would be the comparison run). CSV columns: `n,op,target,clients,fsync,run,p50_us,p95_us,p99_us,max_us,mean_us,ops_per_s`.

`zkcli bench failover -dir ~/.zkdata -n 3|5 -trials 20 -out results/failover.csv` runs these steps for each trial:
1. Wait until the servers have converged.
2. Start a writer: one client pinned to a follower that will survive, doing back-to-back `SetData` calls and recording when each one completes.
3. Note `t0`, then SIGKILL the leader.
4. `t_elect` is the first time a surviving server's `Info` shows `Role=leader`, a higher term and `Serving=true` (polled every 10 ms).
5. `t_write` is the first completed write after `t0`, and `unavail` is the longest gap between completed writes around `t0`.
6. Restart the killed server.

CSV columns: `n,trial,elect_ms,first_write_ms,unavail_ms`. With `-writer-on-leader` it also measures how long the client takes to reconnect.

`docs/results.md` gets a table of medians, p95 and max for N=3 and N=5 (leader vs follower), the machine details (CPU, `go version`, the filesystem of `-dir`, CPU governor), and a short explanation of where failover time goes: detection (the 250 to 500 ms election timeout), the election round trips and the client's retry backoff.

First test: `TestPercentiles` in `cmd/zkcli/bench_test.go`, with samples of 1 to 100 µs giving p50 = 50, p95 = 95, p99 = 99 and max = 100 (nearest-rank).

- [x] Done (Nov 12): the tests pass, both benchmarks were run for N=3 and N=5 (plus 8 clients and `-writer-on-leader`), the CSVs are in `results/` and the tables in `docs/results.md`.

Notes from doing it:
- The benchmarks run their cluster in `DIR/bench`, so they never touch a demo cluster in `DIR`.
- "First write after the kill" counts only writes that started after it. A trial run showed a write that was already in flight finishing 0 ms after the kill, which says nothing about recovery. `TestAfterKill` pins this.
- `failover.csv` has an extra `writer_on_leader` column.

### Task 19: Docs and final checks

Files: write or finish `docs/architecture.md`, `docs/design-decisions.md` and `docs/test-plan.md`, and update `docs/requirements.md`, `docs/guarantees.md`, `docs/results.md` and `README.md`.

- `architecture.md`: the diagram from section 4, how writes, reads, sessions and watches flow, the package map, and which goroutine holds which lock.
- `design-decisions.md`: D1 to D10 from section 11, each with the alternative we didn't pick and why.
- `test-plan.md`: the test levels (unit, Raft simulator, in-process cluster, e2e, linearizability), which guarantee each test checks, and how to run them.
- `requirements.md`: the final requirement-to-test table, with links to tests and demo scripts.
- `README.md`: quick start (`make build`, `bin/zkcli cluster start -n 3`, `bin/zkcli ...`), the list of demos and a summary of the guarantees.

- [x] Done (Nov 12): docs written, the checks from section 9 pass, and `v1.0-demo` is tagged.

## 9. Checks

Before every push, `make check` has to pass (gofmt, vet, staticcheck and `go test -race ./...`). Tests wait for things with `tu.Eventually`. Only use `time.Sleep` to check that something does not happen within some time, like a session not expiring.

When reviewing someone's task, check that:
- its tests fail without the change
- no mutex is held across network I/O or while sending on a channel to another goroutine
- every goroutine can be stopped and `Close()` waits for it. To catch leaks, the in-process cluster's teardown compares `runtime.NumGoroutine()` before and after, allowing 5 extra.
- nothing in `FSM.Apply` reads the clock, `rand` or unordered map iteration

At each milestone:
- `make stress` passes 50 out of 50 (Raft)
- `go test -race -count=10 ./internal/server/ ./client/ ./recipes/...`
- `make e2e` passes 3 runs in a row and `make lin` passes 5 runs
- replica digests match after every e2e scenario
- the logs have no `panic`, `DATA RACE` or `unexpected` lines

For benchmarks, put the data directory under `~/` on a normal Linux filesystem, never on an NTFS drive or in `/tmp` (fsync does nothing on tmpfs). Close heavy apps and set the CPU governor to `performance` if you can. Keep the process count fixed, warm up first, do 5 runs and report the spread. Write the CPU model, `go version` and the filesystem into `docs/results.md`. Since all servers share one disk and CPU on localhost, network cost is lower and fsync contention higher than it would be on separate machines, and the results should say so.

Two days before the demo:
- Clone the repo fresh into a new folder and run `make build && make check && make e2e`.
- Run every `scripts/demo-*.sh` twice in a row on the demo laptop, timing them and keeping each one under 2 minutes.
- Run `zkcli cluster wipe` between demos.
- Practise the recovery steps from the runbook.
- Record every demo with `asciinema` as a backup.

For the viva, everyone should be able to explain:
- why expiry has to go through the log, and what happens if the leader that decided it crashes before the entry commits
- why a new leader appends a no-op
- why Raft paper section 5.4.2 (not committing old-term entries by counting replicas) matters
- why plain reads aren't linearizable but sync followed by a read is (G6)
- how G4 still holds when a client switches servers
- the herd effect, and why each contender only watches its predecessor
- lock safety when the holder pauses, and fencing tokens
- what failover time is made of
- why the duplicate table only needs the last result (D6)
- what happens when a majority is lost

## 10. What we cut if we're running late

With the Nov 25 deadline, items 1 to 4 are already cut. Item 5 only goes if a milestone slips (section 7). Task 17 is a stretch goal: A does it on Nov 22 only if everything in M4 is done. Without it, G4 is still tested by `TestMonotonicReadsAcrossServers` in Task 13 and G6 by `TestSyncThenGetIsFresh`.

1. `scripts/plot.py` and the fsync on/off comparison. Results go in a table in `docs/results.md`.
2. Re-arming in `zkcli watch` and other CLI niceties.
3. `TestE2EPausedLeader` and the `pause`/`resume` commands.
4. The Porcupine test from Task 17. Keep `TestPlainReadsMonotonicPerClient`, which doesn't need Porcupine.
5. Fast backup in Raft (go back to decrementing `nextIndex` by 1, which makes catch-up slower).

We don't cut expiry through the log, the predecessor-watching recipes, demos D1 to D7, the latency and failover numbers for N=3 and N=5, or `docs/guarantees.md`.

## 11. Design notes and risks

`docs/requirements.md` maps each part of the spec to the tasks and tests that cover it.

### Problems we've already designed around

1. Waiting on a log index can return the wrong result. If a leader change overwrites index i, a waiter on i would get someone else's result. So waiters are keyed by `ProposalID`, which includes a boot nonce so a restarted server never mixes up its old entries with new ones.
2. Pipelined writes would break a duplicate table that only keeps the last result: if w1 and w2 both commit and the client retries w1, w1's result is already gone. That's why a session has only one outstanding write (G2, D6). It doesn't change latency, only single-client throughput.
3. A restarted server would serve an empty tree, because Raft doesn't store `commitIndex` and the server only re-applies the log once the leader tells it where the commit point is. The `caughtUp` latch in the serving rule and the handshake check from G4 handle this (RF-5).
4. If watches were lost on reconnect, lock waiters would sleep forever. `SetWatches` with `RelZxid`, using the rules in Task 4, fixes that.
5. Replicas drift apart if applying isn't deterministic (wall-clock mtime, deleting ephemerals in map order, random IDs). Hence leader-stamped `TimeMs`, sorted deletion, `SessionID` = index, and tests that compare digests.
6. After a failover, every session could expire at once, because `lastSeen` only exists in the old leader's memory. The new leader resets every session instead (G8), and `TestSessionSurvivesLeaderFailover` checks it.
7. The apply loop could block on a slow socket. `Notify` never blocks, the queue is bounded, and slow consumers get disconnected (RF-2). Reconnecting with SetWatches means they still don't miss events.
8. Watch registration could race with apply. Reads register inside the FSM's read lock, and apply fires watches inside the write lock (RF-1).
9. gob keeps stale fields if you decode into a reused struct, so `Recv[T]` always allocates a new value (`TestRecvAlwaysFreshValue`).
10. fsync numbers on NTFS or tmpfs are meaningless, so data goes under `~/.zkdata` and the filesystem is written down with the results.
11. B and C would otherwise sit waiting for Raft. The `server.Consensus` interface and `DevLog` give them a working single-node server by M1 (Nov 12).
12. An old leader that's cut off could keep serving stale reads. CheckQuorum, the serving rule and closing client connections turn G5's best-effort bound into something we can test.
13. Two tests would pass without testing anything unless the code gives them a way in. Socket buffers hide a stuck client, so the server has a `StallWriter` hook. RF-4 needs a client pause it can come back from, so the client has `Freeze(d)`.

14. After everything was built, an outside review found three bugs, fixed with tests that failed first. A lagging server could call a new session expired (the client's `lastZxid` now starts at the session id, and a server waits until it has applied that far). A reconnect could lose a watch when one log entry fired several; the client now keeps two zxids, one for picking a server to reconnect to (events count) and one for replaying watches (only responses count). A failed Unlock or Resign couldn't be retried. It also made us state G3 more precisely, and trying its version-conflict demo found that `zkcli set PATH DATA -v N` didn't accept flags after the arguments. Details are in `docs/test-plan.md`.

### Risks

| # | Risk | Likelihood / impact | What we're doing about it | When to act |
|---|---|---|---|---|
| 1 | Our Raft has subtle bugs that show up as flaky integration tests | High / High | Raft-only simulator, safety checker, 50× stress runs, done by Nov 14 | `make stress` below 50/50 on Nov 14: see the Raft check in section 7 |
| 2 | Timing-based tests are flaky under `-race` or on slow laptops | High / Medium | All timings come from Config; tests use `Eventually` with at least 2× margin; CI runs `-count=1`, stress runs are local | A test fails more than 1 in 50: widen the margin or fix the race, but never `t.Skip` it |
| 3 | B's and C's code doesn't fit together at M3 (Nov 18) | Medium / High | Interfaces are fixed in this plan; the raw-wire tests in Task 9 pin the protocol; we merge to `main` daily | Any interface change updates this plan in the same PR |
| 4 | Teammates on Windows can't use SIGSTOP or the bash scripts | Medium / Medium | Cluster control is written in Go (`internal/cluster`); `Abandon()` fakes a hung client on any OS; the demo laptop runs Linux | Check on day 1 |
| 5 | 20 days is tight, and writing our own Raft in about 8 days is aggressive | Certain / High | Cut list items 1 to 4 are already dropped; Task 9 moved to C to shorten the longest chain of dependent tasks; daily merges; freeze on Nov 22 | A milestone slips by more than a day: follow the slip rules in section 7 |
| 6 | The log grows forever since there are no snapshots | Low / Low | Benchmarks write around 10⁵ entries and replay takes seconds; `zkcli cluster wipe` between runs; snapshots are listed as out of scope | Restart catch-up takes more than 10 s |

### Design decisions

These go into `docs/design-decisions.md` in Task 19.

| # | Decision | What we picked | Main alternative | Why |
|---|---|---|---|---|
| D1 | Consensus | Raft, our own code | Zab, Multi-Paxos, `etcd/raft` | We promised it in the write-up, and Raft has the best paper and testing know-how; `etcd/raft` stays as a fallback behind the same interface |
| D2 | Peer RPC | `net/rpc` + gob | gRPC/protobuf | Standard library only (as in the write-up) and no code generation; peers only need request/response |
| D3 | Client protocol | Our own gob frames over TCP | `net/rpc`, HTTP/JSON | The server has to push watch events on the same ordered stream as responses (G7) |
| D4 | Reads | Local copy, plus `Sync` | ReadIndex or leader leases | Same as ZooKeeper; the spec asks us to state freshness precisely, and local reads plus sync give a fast path and a linearizable path to explain |
| D5 | Expiry | Leader detects it, the log decides it | Every server votes; client-side timers | One decision point, which is what "replicated expiry decision" in the spec asks for; same as ZooKeeper |
| D6 | Write concurrency | One outstanding write per session | Pipelining with a dedup window | Keeps G2 and G3 simple to get right, and latency (what we measure) doesn't change |
| D7 | zxid | Raft log index | `epoch<<32 \| counter` | It's already unique, totally ordered and the same on every replica |
| D8 | Durability | One WAL file (state + entries) with CRC and fsync | Two files, or BoltDB | One fsync per batch, torn-tail recovery is easy to test, and it's standard library only |
| D9 | Snapshots | Not built | Snapshot + InstallSnapshot | A big piece of work the spec doesn't ask for; the log stays small for the demos |
| D10 | Test levels | Raft simulator + in-process cluster + process e2e + Porcupine | Process-level tests only | The simulator and in-process cluster give fast, controllable partitions, e2e gives real SIGKILLs, and Porcupine backs up our consistency claims |

Two things matter most for staying on track. Keep to the milestones, because 20 days leaves no slack. And make the Raft call on Nov 14 from the `make stress` results, not from how confident we feel. We should also ask the instructor now whether `etcd/raft` is acceptable as a fallback, while the answer is still easy to act on.
