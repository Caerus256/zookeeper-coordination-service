# ZooKeeper-Inspired Coordination Service (Project 34): Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a ZooKeeper-inspired coordination service in Go with 3 to 5 servers. It has a Raft-ordered write log, sessions whose expiry is decided through the log, one-shot watches, lock and leader-election recipes, scripted failure demos, and latency and failover measurements.

**Architecture:** Each server combines three parts: a Raft node (our own code), a deterministic state machine (data tree, session table and duplicate-detection table), and a client front end. A write goes from the client to any server, then to the leader, into the Raft log, and is applied in log order on every server. Reads come from the local copy. Watches are kept on each server and fire once. Sessions are created and ended only by log entries. The leader decides expiry using heartbeats that every server forwards to it.

**Tech Stack:** Go (go.mod floor `go 1.25`, develop on 1.27.x). Production code uses only the standard library (`net`, `net/rpc`, `encoding/gob`, `encoding/binary`, `hash/crc32`, `log/slog`). Tests use `go test -race`. The one test-only dependency is the Porcupine linearizability checker.

**Spec:** Course project #34 (quoted in §A) and Team 17's write-up `PROJECT_WRITEUP.tex` / `Team 17.pdf` (goals, tools, expected outcomes). The guarantees in §C are the test oracle. Every test asserts one of them.

---

## A. Spec (verbatim) and write-up commitments

> Implement a 3–5-node ensemble with a small hierarchical namespace, versioned updates, and a consensus-ordered write log. Support persistent, ephemeral, and sequential nodes plus one-shot change watches. Tie ephemeral nodes to sessions and remove them after a replicated expiry decision. Build lock and leader-election recipes using sequential ephemeral nodes, with each contender watching its predecessor. Demonstrate server failure, session expiry, and reconnection; state read freshness and per-client ordering precisely. Measure operation latency and failover time.

The write-up adds these commitments: Go and mostly the stdlib; TCP; Raft-style consensus written by us; a log on disk with restart recovery; safe handling of retried requests; tests for crashes, restarts, loss of a majority, expiry, reconnection and retries; measurements on 3- and 5-server ensembles; documents covering requirements, architecture, design decisions and the test plan.

## Global Constraints

- Module path: `github.com/Caerus256/zookeeper-coordination-service` (GitHub account Caerus256).
- Repo root: this `DS Project` folder. Course files (topic list and write-up) live in `docs/course/`; this plan is `docs/plan.md`.
- Production code uses **only the stdlib**. Test-only deps: `github.com/anishathalye/porcupine` (Task 17). Fallback dep `go.etcd.io/raft/v3` is used only if the Raft decision point (§E) triggers.
- Ensemble: **3 to 5** servers (any N in {3, 4, 5}), static membership, ids `1..N`. Majority = `N/2 + 1` (integer division), so 4 servers need 3. Benchmarks report N=3 and N=5.
- Default ports: peer `127.0.0.1:700<id>`, client `127.0.0.1:800<id>`.
- Raft timing: heartbeat **50 ms**; election timeout uniformly random in **[250 ms, 500 ms]**, re-drawn on every reset; CheckQuorum window **500 ms**; `MaxAppendEntries` **256** entries per RPC.
- Sessions: the client requests a timeout and the server clamps it to **[2 s, 60 s]**; client default **5 s**. Client ping interval = timeout/3. Client read timeout (no frame received → reconnect) = 2·timeout/3. Server touch-forward interval **250 ms**. Leader expiry tick **100 ms**.
- Server `ProposeTimeout` (wait for a write to apply) is **3 s**. Server `CatchUpWait` (handshake waiting for the client's zxid) is **1 s**. Client default op deadline is **10 s**. Client reconnect backoff runs **50 ms → 1 s** (doubling, capped).
- Invariant to keep: `SessionTimeoutMin (2 s) ≥ 4 × ElectionTimeoutMax (500 ms)`.
- Limits: data ≤ **1 MiB** (`1<<20`), path ≤ **1024** bytes.
- Sequential suffix: `fmt.Sprintf("%010d", parent.Cversion)`, using the parent's cversion **before** the increment.
- `zxid` = Raft log index (int64). `SessionID` = log index of the session's CreateSession entry.
- Timestamps (`Ctime`/`Mtime`, unix ms) are **stamped by the leader into the log entry**. Apply never reads the clock, a random source, or map iteration order.
- Durability: fsync is **on by default**. Raft never replies to an RPC or counts its own vote or entry before the state is fsynced.
- Server data and benchmark dirs must be on a native Linux filesystem (default `~/.zkdata/`). They must **not** be on the NTFS mount (`/mnt/Windows-SSD/...`) or tmpfs (`/tmp`).
- Every package passes `gofmt -l` (empty output), `go vet ./...`, `staticcheck ./...` and `go test -race ./...`.

## Review Focus

These five inputs or conditions are implied by the spec but easy to miss; each one is most likely to bite a real user, and the most likely comes first. Each has a pinning test in the task that owns the code (marked RF-n).

1. **RF-1 Lost watch race.** A read that registers a watch can run at the same moment as a write to that node. The client must either see the new data or receive the event, never neither. Test in Task 4.
2. **RF-2 Slow or stuck client stalls the server.** A client that stops reading its socket must not block the apply loop. It gets disconnected, and everyone else keeps going. Test in Task 9.
3. **RF-3 Write in flight when the leader dies.** If the leader dies while a write is in flight, the outcome is ambiguous. The client library's retry must neither duplicate the write (for example, two sequential nodes) nor lose it. Test in Task 13.
4. **RF-4 Expiry racing with reconnection.** If a client reconnects right at its timeout, the session must end up either fully alive (ephemerals intact) or reported as expired. It must never be "connected" with its ephemerals gone. Test in Task 13.
5. **RF-5 Partitioned or lagging server.** A cut-off old leader, or a restarted server that is still empty, must not keep answering reads beyond the limit in G5 or serve state older than the client has already seen (G4). Tests in Task 11.

---

## B. Architecture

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

**Write path:** server S gives the command a `ProposalID{ServerID, BootNonce, Counter}` and registers a waiter for it. If S is the leader it calls `raft.Propose`. Otherwise it calls `Peer.Forward` on the leader, and the leader stamps `TimeMs`. When S's apply loop applies an entry whose ProposalID it is waiting on, it completes that waiter with the `state.Result` (S computes the result itself, which works because apply is deterministic). If the wait times out, S returns `ErrNotReady` and the client retries with the **same seq**, which the duplicate table makes safe.

## C. Pinned semantics (copy into `docs/guarantees.md` in Task 1; tests cite these ids)

- **G1 Linearizable writes.** Create, delete, setData, session create/close/expire and sync are all Raft log entries, applied in index order on every server. A write is acknowledged only after it has been committed (fsynced on a majority) **and** applied on the server that answers.
- **G2 Exactly-once writes per session.** Each write carries `(SessionID, Seq)`. The state machine applies a seq at most once and returns the cached result to any retry. The client library allows **one outstanding write per session** (decision D6).
- **G3 FIFO client order.** A session's operations take effect in the order the library sends them. The server handles each connection's requests one at a time, in arrival order. After a reconnect, the client resends unanswered requests in their original order.
- **G4 Read-your-writes and monotonic reads, also across servers.** Every response carries the server's `lastApplied` zxid, and the client keeps the largest one it has seen as `lastZxid`. A server refuses a connect or reconnect while `lastApplied < lastZxid` (it waits up to `CatchUpWait`, then returns `ErrNotReady`).
- **G5 Plain reads are sequentially consistent, not linearizable.** They are served from the local copy and can miss other clients' writes that this server has not applied yet. No hard time bound is guaranteed. Best-effort bound: a server that has lost contact with the leader (as follower) or with a quorum (as leader) for more than 500 ms stops serving and closes its client connections.
- **G6 Sync followed by a read is linearizable.** `Sync` commits a no-op entry and returns after the local server has applied it. A read after it reflects every write committed before `Sync` was called.
- **G7 Watches.** A watch fires once, with at most one event per registration. Events travel on the session's FIFO stream, so the event arrives before any response that shows the change. Several changes can merge into one event. After a reconnect the client re-registers its watches along with `lastZxid`, and the server fires immediately for changes the client missed. Exception (same as ZooKeeper): a node created and deleted entirely while the client was disconnected goes unreported.
- **G8 Sessions and ephemerals.** A session ends only through a `CloseSession` log entry, from an explicit close or a leader-decided expiry. All of its ephemerals are deleted at that log position on every server. A new leader gives every session a fresh full timeout, so a failover alone never expires sessions. Writes from an ended session fail with `SessionExpired`, and that check happens at apply time.
- **G9 Availability.** The service keeps working while a majority (2 of 3, 3 of 4, 3 of 5) is up and connected. Without a majority, writes and session operations fail after their deadline and the remaining servers stop serving.
- **Failure model.** Servers crash and recover with stable storage. The network is asynchronous and can drop, delay, duplicate or reorder messages, and partition. There are no Byzantine faults. Liveness assumes delays eventually stay well below the election timeout. Clients crash and stop.
- **Lock caveat.** Mutual exclusion holds among clients whose sessions are live. A holder paused past its timeout can still believe it holds the lock, so `Token()` returns the lock node's sequence number, which only increases within a lock dir, as a fencing token.
- **Non-goals:** ACLs/auth, session passwords, dynamic membership, snapshots/log compaction, read-only mode, multi-op transactions, ZooKeeper wire compatibility, pipelined writes.

## D. Folder structure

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

Import rule: `internal/testutil` imports nothing from this repo, and `internal/cluster` imports `server` and `client`. Tests that use `internal/cluster` therefore live in external test packages (`package server_test`, `package client_test`); `recipes` tests can stay internal.

## E. Milestones, team split, decision point

**Deadline: Wednesday 2026-11-25.** That is 20 days from 2026-11-05, under the 3-week threshold, so **cut lines 1–4 in §H are applied now**. Feature freeze is **Sunday 2026-11-22**. The last three days are only for docs, final benchmark runs and rehearsals.

| Member | Tasks in order (target finish date) |
|---|---|
| All | **T1** together (Nov 6): install Go on every machine, repo, `proto`, `docs/guarantees.md`. **Email the instructor on Nov 5–6** about the `etcd/raft` fallback. |
| A (consensus, tools, measurement) | T5 (Nov 9) → T6 (Nov 12) → T7 (Nov 14, **decision point**) → T8 (Nov 15) → help B land T11 (Nov 16–18) → T15 (Nov 19) → T18 (Nov 21) |
| B (state, sessions, cluster) | T2 (Nov 8) → T4 (Nov 11) → T10 (Nov 15) → T11 (Nov 18) → T16 e2e tests + demo scripts + runbook (Nov 21) |
| C (server front end, client, recipes) | T3 (Nov 7) → T9 (Nov 12; build against the frozen `fsm` interface, tests go green once T4 lands Nov 11) → T12 (Nov 15) → T14 single-server tests (Nov 17) → T13 (Nov 20) → T14 failover tests (Nov 21) |
| All | Nov 22 freeze + T19 docs + final bench runs + `make check && make e2e` on a fresh clone. Nov 23 rehearsal 1 (`DEMO_AUTO=1`), fixes only. Nov 24 rehearsal 2 live + record backup terminal casts. **Nov 25 deadline.** |

**Milestones (check at a 15-minute daily sync; merge to `main` daily):**
- **M1 Thu Nov 12:** a single-node server on `DevLog` works end to end (T2, T3, T4, T9 green).
- **M2 Sat Nov 14:** Raft decision point (below).
- **M3 Wed Nov 18:** 3-server cluster with forwarding, sessions and replicated expiry (T10, T11 green). This is the first full integration.
- **M4 Sat Nov 21:** reconnect, recipes, binaries, demos D1–D7 green, and benchmark CSVs for N=3 and N=5.
- **M5 Sun Nov 22:** feature freeze.

**Slip rules:**
- If any milestone slips by more than a day, apply cut line 5.
- If M3 slips past Nov 19, everyone works on T11 until it is green, because every demo depends on it.

Owners: A = T5–T8, T15, T18 (T17 only as a stretch goal). B = T2, T4, T10, T11, T16. C = T3, T9, T12–T14. Each task gets reviewed by someone who didn't write it.

Dependencies: T1 → {T2, T3, T5}. {T2, T3} → T4 → T9 → T10. T5 → T6 → T7 → T8. {T8, T10} → T11. T9 → T12. {T11, T12} → T13 → T14. T11 → T15 → {T16, T18}. T13 → T17. All tasks → T19.
`server.DevLog` (Task 9) is there so B and C are never blocked waiting on Raft.

**Raft decision point (Sat 2026-11-14):** `make stress` (Task 7) must pass 50/50.
- **Passes:** continue as scheduled.
- **Fails, and the instructor has approved `etcd/raft`:** A puts `go.etcd.io/raft/v3` behind `server.Consensus` (Nov 15–16, about 1.5 days). Task 8 shrinks to the transport only.
- **Fails, no approval:** A keeps fixing Raft until Nov 16 with B reviewing. T15 goes to whoever is ahead, and T18 drops to 3 runs per configuration. If stress still fails on Nov 17, demo only the scenarios that pass reliably and list the known Raft bugs in `docs/test-plan.md`. Do not hide them.

---

## F. Tasks

Conventions for all tasks:
- Tests import `tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"`.
- Test helpers are `tu.Eq(t, got, want)`, `tu.NoErr(t, err)` and `tu.Eventually(t, timeout, func() bool, msg)`.
- Commit after every green step with the shown message.

### Task 1: Repo bootstrap, `internal/proto`, `internal/testutil`, guarantees doc

**Files:**
- Create: `go.mod`, `Makefile`, `.gitignore`, `.github/workflows/ci.yml`, `README.md`, `docs/guarantees.md` (copy §C), `docs/requirements.md` (spec + write-up goals → task ids, from §A/§I)
- Move: `PROJECT_WRITEUP.*`, `Team 17*.pdf`, `DS Projects.pdf` → `docs/course/`
- Create: `internal/proto/{types.go,command.go,codec.go,path.go}`, `internal/testutil/testutil.go`
- Test: `internal/proto/proto_test.go`

**Interfaces — Produces:**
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
- `NewCodec(rw io.ReadWriter) *Codec`, `(*Codec).Send(v any) error` (mutex-protected), `Recv[T any](c *Codec) (*T, error)`. `Recv` **always decodes into `new(T)`**. Gob skips zero-valued fields, so decoding into a reused value would leave stale fields behind.
- `ValidatePath(p string) ErrCode`, `Split(p string) (parent, name string)`, `const MaxDataSize = 1 << 20`, `const MaxPathLen = 1024`
- Protocol order: the client sends one `ConnectRequest` and then `Request`s. The server sends one `ConnectResponse` and then `ServerFrame`s.

- [ ] **Step 1: Toolchain + repo**
Run: `sudo pacman -S go && go version` (expect `go1.27.x`). Run: `go install honnef.co/go/tools/cmd/staticcheck@latest`. Then `git init`, `go mod init github.com/Caerus256/zookeeper-coordination-service`, and set `go 1.25` in go.mod.
Makefile targets:
- `build` → `bin/` (2 binaries: `zkserver`, `zkcli`)
- `lint` (gofmt -l must print nothing, vet, staticcheck)
- `test` (`go test -race ./...`)
- `stress` (`go test -race -count=50 -run 'Figure8|Churn' ./internal/raft/...`)
- `e2e` (`go test -tags e2e ./tests/...`)
- `lin` (`go test -tags linearizability ./tests/...`)
- `check` = lint + test

CI runs `make check` on `actions/setup-go` with `go-version: '1.27.x'`.
`.gitignore`: `bin/`, `*.test`, `/results/tmp/`, `.zkdata/`.

- [ ] **Step 2: Write failing tests**

```go
func TestCodecRoundTrip(t *testing.T)   // net.Pipe; Send(ConnectRequest{SessionID:7,TimeoutMs:5000,LastZxid:9}); Send(Request{Xid:1,Op:OpCreate,Path:"/a",Data:[]byte("x"),Mode:ModeEphemeral|ModeSequential})
                                        // Recv[ConnectRequest], Recv[Request] → reflect.DeepEqual with sent values
func TestRecvAlwaysFreshValue(t *testing.T) // Send(ServerFrame{Resp:&Response{Xid:1,Err:ErrNoNode,Path:"/x"}}); Send(ServerFrame{Resp:&Response{Xid:2}})
                                        // second Recv: tu.Eq(t, f.Resp.Err, OK); tu.Eq(t, f.Resp.Path, "")
func TestCommandEncodeDecode(t *testing.T) // all fields set → DecodeCommand(EncodeCommand(c)) DeepEqual c
func TestValidatePath(t *testing.T)     // OK: "/", "/a", "/a/b-0000000001"; ErrBadArguments: "", "a", "/a/", "//a", "/a/./b", "/a/../b", "/a\x00", "/"+strings.Repeat("x",1024)
func TestSplit(t *testing.T)            // "/a/b"→("/a","b"); "/a"→("/","a")
```

- [ ] **Step 3: Run `go test ./internal/proto/` → FAIL (undefined symbols)**
- [ ] **Step 4: Implement the types and functions above.** `testutil.Eventually` polls every 10 ms.
- [ ] **Step 5: Run `make check` → PASS**
- [ ] **Step 6: Commit** `git add -A && git commit -m "chore: bootstrap repo; feat(proto): wire/log types, codec, path rules; docs: guarantees"`

### Task 2: Data tree (`internal/state/tree.go`)

**Files:** Create `internal/state/{tree.go,digest.go}`; Test `internal/state/tree_test.go`

**Interfaces — Consumes:** `proto.Stat, CreateMode, ErrCode, ValidatePath, Split, MaxDataSize`. **Produces (not goroutine-safe; the fsm locks it):**
- `NewTree() *Tree` (root "/" exists, zero Stat)
- `(t *Tree) Create(path string, data []byte, mode proto.CreateMode, owner int64, zxid, timeMs int64) (string, proto.ErrCode)`
- `(t *Tree) Delete(path string, version int32, zxid int64) proto.ErrCode`
- `(t *Tree) SetData(path string, data []byte, version int32, zxid, timeMs int64) (proto.Stat, proto.ErrCode)`
- `(t *Tree) Get(path string) ([]byte, proto.Stat, proto.ErrCode)`
- `(t *Tree) Children(path string) ([]string, proto.Stat, proto.ErrCode)` (names sorted)
- `(t *Tree) Stat(path string) (proto.Stat, bool)`
- `(t *Tree) Digest() uint64` (FNV-64a over a sorted pre-order walk of path, data and Stat)

- [ ] **Step 1: Write failing tests**

```go
func TestCreateSetsStat(t *testing.T)        // Create("/a",[]byte("x"),Persistent,0,7,1000) → ("/a",OK); Stat(/a): Czxid=Mzxid=Pzxid=7, Version 0, Ctime=Mtime=1000, DataLength 1; Stat(/): Cversion 1, Pzxid 7, NumChildren 1
func TestCreateErrors(t *testing.T)          // "/x/y" no parent → ErrNoNode; dup "/a" → ErrNodeExists; data len MaxDataSize+1 → ErrBadArguments; "bad" → ErrBadArguments
func TestSequentialNames(t *testing.T)       // mkdir /q; Create("/q/n-",Seq) → "/q/n-0000000000", then "/q/n-0000000001"; Delete n-0000000000; next → "/q/n-0000000003"
func TestEphemeralOwnerAndNoChildren(t *testing.T) // Create("/e",Ephemeral,owner 42) → Stat.EphemeralOwner 42; Create("/e/c") → ErrNoChildrenForEphemerals
func TestSetDataVersions(t *testing.T)       // SetData(v=1) on version 0 → ErrBadVersion; v=0 → Version 1, Mzxid=zxid, Mtime=time; v=-1 → Version 2; parent Pzxid unchanged
func TestDelete(t *testing.T)                // non-empty → ErrNotEmpty; "/" → ErrBadArguments; bad version → ErrBadVersion; ok → parent Cversion+1, Pzxid=zxid, NumChildren-1
func TestChildrenSorted(t *testing.T)        // create c,a,b → ["a","b","c"]
func TestDigest(t *testing.T)                // same ops on two trees → equal; one extra SetData → different
```

- [ ] **Step 2: Run `go test ./internal/state/` → FAIL**
- [ ] **Step 3: Implement.** Node = `{data []byte; stat proto.Stat; children map[string]*node}`, kept in a map from full path to node. Sort names before any output.
- [ ] **Step 4: Run → PASS**
- [ ] **Step 5: Commit** `feat(tree): hierarchical namespace with versions, sequential and ephemeral nodes`

### Task 3: Watch manager (`internal/state/watch.go`)

**Files:** Create `internal/state/watch.go`; Test `internal/state/watch_test.go`

**Interfaces — Produces (goroutine-safe):**
- `type WatchKind uint8`: `KindData` (set by Get and Exists), `KindChild` (set by Children)
- `type Watcher interface{ Notify(ev proto.WatchEvent) }` (implementations **must not block**)
- `NewWatchManager() *WatchManager`; `(m) Add(path string, k WatchKind, w Watcher)`; `(m) Trigger(path string, ev proto.EventType, zxid int64)`; `(m) RemoveWatcher(w Watcher)`; `(m) Count() int`
- Firing table: `NodeCreated`, `NodeDataChanged` → Data watches. `NodeDeleted` → Data and Child watches. `NodeChildrenChanged` → Child watches. Each fired registration is removed.

- [ ] **Step 1: Write failing tests**

```go
func TestDataWatchFiresOnce(t *testing.T)        // Add(/a,Data,w); Trigger(/a,DataChanged,5) twice → w got exactly [{DataChanged,/a,5}]
func TestCreatedFiresDataWatch(t *testing.T)     // Add(/a,Data,w); Trigger(/a,Created) → 1 event
func TestDeleteFiresDataAndChild(t *testing.T)   // Add(/a,Data,w1); Add(/a,Child,w2); Trigger(/a,Deleted) → w1,w2 each 1 NodeDeleted
func TestChildrenChangedOnlyChild(t *testing.T)  // Add(/a,Data,w1); Add(/a,Child,w2); Trigger(/a,ChildrenChanged) → w1 0, w2 1
func TestDuplicateRegistrationCoalesces(t *testing.T) // Add same (path,kind,w) twice → 1 event
func TestRemoveWatcher(t *testing.T)             // Add; RemoveWatcher(w); Trigger → 0 events; Count()==0
```

- [ ] **Step 2: Run → FAIL**
- [ ] **Step 3: Implement** with `map[WatchKind]map[string]map[Watcher]struct{}` behind one mutex. Call `Notify` after removing the entries.
- [ ] **Step 4: Run → PASS**
- [ ] **Step 5: Commit** `feat(watch): one-shot server-local watch manager`

### Task 4: State machine (`internal/state/fsm.go`)

**Files:** Create `internal/state/{fsm.go,sessions.go}`; Test `internal/state/fsm_test.go`

**Interfaces — Consumes:** `Tree` (Task 2), `WatchManager`/`Watcher` (Task 3), `proto.Command/SetWatches`. **Produces:**
- `NewFSM(wm *WatchManager) *FSM`
- `(f) Apply(index uint64, cmd *proto.Command) Result`. A `cmd == nil` is a Raft no-op and only advances `LastApplied`. It takes the write lock and runs watch triggers **while holding the lock**.
- `type Result struct{ Err proto.ErrCode; Path string; Stat proto.Stat; SessionID int64 }`
- Reads take the read lock and register the watch inside it, when `w != nil`:
  - `(f) Get(path string, w Watcher) ([]byte, proto.Stat, proto.ErrCode)`
  - `(f) Exists(path string, w Watcher) (proto.Stat, bool)`
  - `(f) Children(path string, w Watcher) ([]string, proto.Stat, proto.ErrCode)`
- `(f) SetWatches(sw *proto.SetWatches, w Watcher)`, with these rules for each path:
  - Data: node missing → fire `NodeDeleted`; else `mzxid > RelZxid` → fire `NodeDataChanged`; else register.
  - Exist: node exists → fire `NodeCreated`; else register Data.
  - Child: node missing → `NodeDeleted`; else `pzxid > RelZxid` → `NodeChildrenChanged`; else register Child.
- `(f) LastApplied() uint64`, `(f) HasSession(id int64) bool`, `(f) Sessions() []SessionInfo` (`SessionInfo{ID int64; TimeoutMs int32}`, sorted by ID), `(f) Digest() uint64` (tree digest mixed with sorted sessions and dedup state)
- Apply rules:
  - `CmdCreateSession` → session `ID = int64(index)`, stored timeout = `cmd.TimeoutMs`.
  - Every session-scoped command from an unknown session returns `ErrSessionExpired`.
  - If `cmd.Seq ≤ session.LastSeq`, return the cached `LastResult` and do not mutate anything.
  - Otherwise apply the command and store `(Seq, Result)`. Store it even when the result is an error.
  - `CmdCloseSession` deletes the session's ephemerals in **sorted path order** at zxid=index and then removes the session. It is a no-op for an unknown session.
  - `CmdSync` changes nothing except `LastApplied`.

- [ ] **Step 1: Write failing tests**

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
```

- [ ] **Step 2: Run `go test -race ./internal/state/` → FAIL**
- [ ] **Step 3: Implement.** Use a single `sync.RWMutex` for tree, sessions and lastApplied. Keep a per-session `ephemerals map[string]struct{}` that is updated on create, delete and close.
- [ ] **Step 4: Run with `-race -count=5` → PASS**
- [ ] **Step 5: Commit** `feat(fsm): deterministic state machine with sessions, dedup and atomic watch registration`

### Task 5: `internal/raft` — leader election

**Files:** Create `internal/raft/{raft.go,election.go,log.go,storage.go(MemStorage + interface),transport.go}`, test helpers `internal/raft/sim_test.go` (in-memory network, cluster harness, safety checker); Test `internal/raft/election_test.go`

**Interfaces — Produces:**
- `type Config struct{ ID int; Peers []int /*includes self*/; Transport Transport; Storage Storage; HeartbeatInterval, ElectionTimeoutMin, ElectionTimeoutMax time.Duration; Logger *slog.Logger }`
- `New(cfg Config) (*Node, error)` (loads storage); `(n) Start()`; `(n) Stop()`; `(n) Status() Status`; `(n) Propose(data []byte) (index, term uint64, err error)` (`ErrNotLeader`); `(n) ApplyCh() <-chan ApplyMsg`
- `(n) HandleRequestVote(a *RequestVoteArgs, r *RequestVoteReply)`, `(n) HandleAppendEntries(a *AppendEntriesArgs, r *AppendEntriesReply)`
- `type Role uint8` (`Follower, Candidate, Leader`, with `String()`)
- `Status{ID int; Role Role; Term uint64; LeaderID int; CommitIndex, LastIndex, LeaderCommit uint64; LastLeaderContact time.Time; QuorumActive bool}`
- `RequestVoteArgs{Term uint64; CandidateID int; LastLogIndex, LastLogTerm uint64}`, `RequestVoteReply{Term uint64; VoteGranted bool}`
- `AppendEntriesArgs{Term uint64; LeaderID int; PrevLogIndex, PrevLogTerm uint64; Entries []Entry; LeaderCommit uint64}`, `AppendEntriesReply{Term uint64; Success bool; ConflictIndex, ConflictTerm uint64}`
- `Entry{Index, Term uint64; Data []byte}` (`Data == nil` → leader no-op); `ApplyMsg{Index, Term uint64; Data []byte}`; `HardState{Term uint64; VotedFor int}`
- `type Transport interface{ RequestVote(ctx context.Context, to int, a *RequestVoteArgs) (*RequestVoteReply, error); AppendEntries(ctx context.Context, to int, a *AppendEntriesArgs) (*AppendEntriesReply, error) }`
- `type Storage interface{ LoadState() (HardState, []Entry, error); SaveHardState(HardState) error; Append([]Entry) error; TruncateFrom(index uint64) error; Close() error }`; `NewMemStorage() *MemStorage`
- `newSimNetwork() *simNetwork` (test-only, `sim_test.go`): `Transport(id) Transport`, `Register(id int, n *Node)`, `Disconnect(id)`, `Connect(id)`, `SetReliable(bool)` (unreliable mode: drop 10%, delay 0–27 ms), `SetLongReordering(bool)`
- `newSimCluster(t, n int, reliable bool) *simCluster` (test-only, `sim_test.go`): `CheckOneLeader() int`, `CheckNoLeader()`, `CheckTerms() uint64`, `Disconnect/Connect(id)`, `Crash(id)`, `Restart(id)` (keeps that id's Storage), `One(data []byte, expected int) uint64`, `NCommitted(index uint64) (int, []byte)`. The built-in safety checker fails the test if any two nodes apply different data at the same index.

**Pinned rules** (each must cite a Raft-paper section in a code comment):
- Step down on any higher term.
- Reset the election timer only when granting a vote, when receiving AppendEntries from the current leader, and when starting an election.
- Grant a vote only to a candidate whose log is at least as up-to-date (§5.4.1).
- Persist the HardState before replying to a vote.
- Never hold the mutex while making an RPC or while sending on `ApplyCh`.
- CheckQuorum: a leader steps down if a majority hasn't acknowledged within `ElectionTimeoutMax`. `QuorumActive` reports this.

- [ ] **Step 1: Write failing tests**

```go
func TestInitialElection3(t *testing.T)   // within 2s exactly one leader; term unchanged after 2×ElectionTimeoutMax of quiet
func TestReElection(t *testing.T)         // disconnect leader → new leader ≤2s; reconnect → still one leader; disconnect 2 of 3 → CheckNoLeader after 2s; reconnect 1 → leader
func TestManyElections5(t *testing.T)     // 10 rounds: disconnect 2 random of 5, CheckOneLeader, reconnect; never two leaders in the same term (checker)
func TestLeaderStepsDownWithoutQuorum(t *testing.T) // isolate leader alone → within 1s its Status().Role != Leader and QuorumActive false
func TestEvenSplit4(t *testing.T)         // 4 nodes: partition 2|2 → CheckNoLeader after 2s (majority is 3, not 2); heal → exactly one leader
```

- [ ] **Step 2: Run `go test -race ./internal/raft/ -run Election` → FAIL**
- [ ] **Step 3: Implement** the election, the heartbeat-only AppendEntries, MemStorage and `sim_test.go`.
- [ ] **Step 4: Run with `-race -count=20` → PASS**
- [ ] **Step 5: Commit** `feat(raft): leader election with in-memory test network`

### Task 6: Raft log replication, commit, apply

**Files:** Modify `internal/raft/{raft.go,log.go}`; Create `internal/raft/replicate.go`; Test `internal/raft/replicate_test.go`

**Interfaces:** No new public API. `Propose`, `ApplyCh` and `Status.CommitIndex/LeaderCommit` now actually work.

**Pinned rules:**
- A new leader appends a **no-op entry** immediately.
- The leader commits index N only when a majority's `matchIndex ≥ N` **and** `log[N].Term == currentTerm` (§5.4.2).
- A follower truncates **only from the first conflicting index**. It must not truncate on a matching duplicate or reordered RPC.
- Fast backup uses `ConflictTerm/ConflictIndex`.
- At most `MaxAppendEntries = 256` entries per RPC.
- One applier goroutine delivers committed entries to `ApplyCh` in order, and the leader persists its own entry before counting it.

- [ ] **Step 1: Write failing tests**

```go
func TestBasicAgree(t *testing.T)        // 3 proposals via One(data,3) → increasing indices; every node applied identical sequence (no-ops included)
func TestFollowerFailure(t *testing.T)   // disconnect 1 follower → One(x,2) commits; disconnect 2nd → proposal not committed after 2s (NCommitted==0)
func TestLeaderFailure(t *testing.T)     // disconnect leader → new leader commits One(x,2); old leader's uncommitted Propose never appears
func TestRejoin(t *testing.T)            // partitioned old leader appends 3 entries; new leader commits 1; old rejoins → its entries replaced, all agree
func TestBackup(t *testing.T)            // 5 nodes, 50 entries into minority leader, 50 into majority, swap partitions repeatedly → all agree in < 10s
func TestConcurrentProposals(t *testing.T) // 5 goroutines × 10 Propose → all 50 committed exactly once
func TestRPCCount(t *testing.T)          // 10 sequential commits use < 3×(10+1)×(n-1) AppendEntries calls (no per-heartbeat flooding)
```

- [ ] **Step 2: Run → FAIL**
- [ ] **Step 3: Implement** replication with one goroutine per peer, the commit rule, the applier and fast backup.
- [ ] **Step 4: Run with `-race -count=20` → PASS**
- [ ] **Step 5: Commit** `feat(raft): log replication, commit rule, ordered apply`

### Task 7: Raft durability — WAL file storage, crash/restart, unreliable stress

**Files:** Create `internal/raft/wal.go`; Test `internal/raft/wal_test.go`, `internal/raft/persist_test.go`

**Interfaces — Produces:** `OpenFileStorage(dir string, fsync bool) (*FileStorage, error)`, which implements `Storage`.
Record format: `[u32 len][u32 crc32c(payload)][payload]`. Payload = `[u8 type]` + big-endian body:
- `HardState{term u64, vote i64}`
- `Entry{index u64, term u64, data}`
- `Truncate{from u64}`

Each `Append`, `SaveHardState` and `TruncateFrom` call ends with one fsync (when enabled). Fsync the directory once after creating the file. On load, a short or CRC-bad record ends the log, and the file is truncated to the last good offset, with a logged warning.

- [ ] **Step 1: Write failing tests**

```go
func TestWALRoundTrip(t *testing.T)        // SaveHardState{3,2}; Append e1..e5; TruncateFrom(4); Append e4'(term 4) → reopen: HardState{3,2}, entries e1,e2,e3,e4'
func TestWALTornTail(t *testing.T)         // append 3 entries, write 7 garbage bytes at EOF → reopen yields 3 entries; next Append then reopen yields 4
func TestWALCorruptCRC(t *testing.T)       // flip a byte in record 3 of 5 → reopen yields records 1–2 only
func TestPersistRestartAll(t *testing.T)   // FileStorage in t.TempDir(); commit 10; Crash all; Restart all → One(x,3) works and old entries re-applied identically
func TestPersistLeaderCrash(t *testing.T)  // crash leader after Propose before commit, restart → safety checker clean
func TestFigure8Unreliable(t *testing.T)   // unreliable+long reordering, 1000 rounds of random Propose/Crash/Restart/Disconnect → checker clean; final One(x,5) within 10s
func TestChurn(t *testing.T)               // 5 nodes, clients proposing while nodes crash/restart for 5s → all committed values agree
```

- [ ] **Step 2: Run → FAIL**
- [ ] **Step 3: Implement** `FileStorage`. Make `simCluster` support FileStorage via an option.
- [ ] **Step 4: Run `make stress` → 50/50 PASS.** This is the **Raft decision point** (§E).
- [ ] **Step 5: Commit** `feat(raft): CRC-checked WAL with torn-tail recovery; crash/restart stress tests`

### Task 8: Peer transport (`internal/server/peer.go`) — TCP with fault filter

**Files:** Create `internal/server/peer.go`; Test `internal/server/peer_test.go`

**Interfaces — Produces** (unexported, since only package `server` uses them; `raft` itself stays free of networking):
- `newPeerServer() *peerServer`; `(s) register(name string, rcvr any) error`; `(s) serve(l net.Listener)`; `(s) close()` (wraps `rpc.NewServer()`; one listener carries the `Raft.*` and `Peer.*` services)
- `newPeerClient(self int, addrs map[int]string, filter func(to int) bool) *peerClient`; `(c) call(ctx context.Context, to int, method string, args, reply any) error`; `(c) close()`
  - It uses `rpc.Client.Go` and selects on `ctx.Done()`.
  - On `rpc.ErrShutdown` or any I/O error it drops the cached client and redials on the next call.
  - `filter(to) == false` → returns `errUnreachable` immediately.
- `newRaftTransport(c *peerClient) raft.Transport`; `type RaftService struct{ Node *raft.Node }` (exported because `net/rpc` needs exported methods) with `RequestVote(a *raft.RequestVoteArgs, r *raft.RequestVoteReply) error` and `AppendEntries(...) error`

- [ ] **Step 1: Write failing tests**

```go
func TestCallRoundTrip(t *testing.T)            // Echo service over loopback → reply equals args
func TestFilterBlocksCall(t *testing.T)         // filter returns false for peer 2 → errUnreachable, no dial attempted
func TestCallHonorsContext(t *testing.T)        // service sleeps 1s, ctx 100ms → error within 200ms
func TestRedialAfterPeerRestart(t *testing.T)   // close server, start a new one on same addr → next call succeeds
func TestRaftOverTCP(t *testing.T)              // 3 raft nodes over peer transport on loopback → one leader ≤2s; One-style commit of 5 entries
```

- [ ] **Step 2: Run → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run → PASS**
- [ ] **Step 5: Commit** `feat(server): net/rpc peer transport with redial, ctx timeouts and fault filter`

### Task 9: `internal/server` core + `DevLog` — connections, reads, writes, watches (single node)

**Files:** Create `internal/server/{config.go,server.go,conn.go,propose.go,apply.go,devlog.go}`, `internal/cluster/inprocess.go` (n=1 on `DevLog` only for now; Task 11 adds n>1); Test `internal/server/server_test.go`, `internal/server/rawclient_test.go`

**Interfaces — Consumes:** `state.FSM`, `state.WatchManager`, `proto`, `raft.ApplyMsg/Status/Role`. **Produces:**
- `type Consensus interface{ Propose(data []byte) (index, term uint64, err error); ApplyCh() <-chan raft.ApplyMsg; Status() raft.Status; Stop() }` (`*raft.Node` satisfies it)
- `NewDevLog() *DevLog` (exported so `internal/cluster` can use it): commits on Propose. `Status()` always reports `Role: Leader, QuorumActive: true` and `CommitIndex` = last index.
- `type Config struct{ ID int; PeerAddrs map[int]string; ClientAddr, DataDir string; Fsync bool; Heartbeat, ElectionMin, ElectionMax time.Duration; SessionTimeoutMin, SessionTimeoutMax, TouchInterval, ExpiryTick, ProposeTimeout, CatchUpWait time.Duration; PeerListener, ClientListener net.Listener; PeerFilter func(to int) bool; Consensus Consensus; Hooks *TestHooks; Logger *slog.Logger }`
- `DefaultConfig() Config` (values from Global Constraints); `type TestHooks struct{ DropResponseAfterApply func(op proto.OpCode) bool; StallWriter func(sessionID int64) bool }`. `StallWriter` makes that conn's writer goroutine never write, which simulates a stuck socket. Without it, kernel socket buffers would absorb the frames and the slow-consumer test would pass without testing anything.
- `New(cfg Config) (*Server, error)`; `(s) Start() error`; `(s) Close() error`; `(s) Info() proto.ServerInfo`; `(s) ClientAddr() string`
- Each conn has these goroutines:
  - **Reader:** handles `OpPing` directly by touching the session and enqueuing the reply. Everything else goes onto the FIFO worker queue.
  - **Worker:** one request at a time. Reads go to fsm with the conn as `Watcher` when `Watch` is set. Writes go through `s.propose(ctx, cmd)`.
  - **Writer:** drains the outbound queue (`chan *proto.ServerFrame`, capacity 1024).
- `conn.Notify` is non-blocking. If the queue is full it marks the conn broken, closes it, and sends no further frames. Response `Zxid` = `s.fsm.LastApplied()` at send time.
- `(s) propose(ctx, cmd *proto.Command) (state.Result, error)`:
  - Assigns the PID (boot nonce = `time.Now().UnixNano()` at Start) and registers a waiter.
  - Leader → stamps `TimeMs` and calls `Propose`. A follower path comes in Task 11.
  - Waits up to `ProposeTimeout`, else returns `ErrNotReady`.
- Admin connections (`ConnectRequest.Admin`) accept only `OpServerInfo`.

- [ ] **Step 1: Write failing tests** (they use a raw proto client helper over TCP)

```go
func TestCRUDOverWire(t *testing.T)        // connect (new session) → create /a "x", get → "x" Version 0, set v0 → Version 1, ls / → ["a"], delete v1, exists → false
func TestFIFOPerConnection(t *testing.T)   // pipeline without waiting: Create /a (seq 1), Get /a → Get returns OK with data (processed after create)
func TestWatchEventPrecedesNewData(t *testing.T) // conn A GetW /a; conn B Set /a; A sends Get /a → on A the WatchEvent frame arrives before the Get response with Version 1
func TestDuplicateSeqOverWire(t *testing.T) // send Create /q/n- Seq mode with Seq 1 twice → both responses Path "/q/n-0000000000"; ls /q has 1 child
func TestSlowConsumerDoesNotStallApply(t *testing.T) // RF-2: Hooks.StallWriter(S)=true; S sets 2000 GetW on /w/i; conn F does 2000 Set /w/i → all complete < 5s; S's conn closed by server (queue of 1024 overflowed)
func TestServerInfoAdmin(t *testing.T)     // admin connect → Info.Role "leader", Serving true, LastApplied ≥ 1
```

- [ ] **Step 2: Run → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run `go test -race ./internal/server/` → PASS**
- [ ] **Step 5: Commit** `feat(server): client connections, FIFO pipeline, propose/apply loop, watch delivery (DevLog)`

### Task 10: Sessions — handshake, pings, tracker, replicated expiry, reconnect rules (single node)

**Files:** Create `internal/server/{session.go,tracker.go,handshake.go}`; Test `internal/server/session_test.go`

**Interfaces — Produces:**
- Handshake:
  - `SessionID == 0` → clamp the timeout to [Min, Max] and propose `CmdCreateSession`.
  - Otherwise: if `s.fsm.LastApplied() < LastZxid`, wait up to `CatchUpWait`, then `ErrNotReady`. An unknown session → `ErrSessionExpired`. A known one gets attached and touched.
- Tracker:
  - `localTouch map[int64]time.Time`. A session is touched on a ping and on every request.
  - Every `TouchInterval`: as leader, merge into `lastSeen`. As follower, send `Peer.Touch` (Task 11).
  - When the server becomes leader, or applies a CreateSession, set `lastSeen = now` for every session (the new-leader grace period).
  - Every `ExpiryTick`, while leader and `QuorumActive`: each session with `now − lastSeen > timeout` that isn't already in `expiring` → propose `CmdCloseSession`.
- When the apply loop applies a `CmdCloseSession` for a locally attached session, it sends `WatchEvent{Type: EventSessionExpired}` and then closes the conn. A client's `OpCloseSession` → propose `CmdCloseSession` → respond → close.

- [ ] **Step 1: Write failing tests** (timeout 2 s)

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

- [ ] **Step 2: Run → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run with `-race -count=3` → PASS**
- [ ] **Step 5: Commit** `feat(server): sessions, heartbeats, leader-decided expiry through the log`

### Task 11: Multi-server — Raft integration, forwarding, serving rule, in-process cluster

**Files:** Create `internal/server/{peer_service.go,serving.go}`; Modify `internal/server/{server.go,propose.go,tracker.go}`, `internal/cluster/inprocess.go` (n>1 with real Raft, Kill/Restart/Partition); Test `internal/server/cluster_test.go` (external package `server_test`, so it can import `client` and `internal/cluster` without an import cycle)

**Interfaces — Produces:**
- `server.New` builds a `raft.Node` with `OpenFileStorage(DataDir, Fsync)` and a peer transport, unless `cfg.Consensus` is set.
- `PeerService` methods: `Forward(a *ForwardArgs, r *ForwardReply) error` (`ForwardArgs{Cmd proto.Command}`, `ForwardReply{Index, Term uint64; NotLeader bool}`; the leader stamps `TimeMs`) and `Touch(a *TouchArgs, r *TouchReply) error` (`TouchArgs{IDs []int64}`).
- `propose` on a follower → `Peer.Forward` to `Status().LeaderID`. If there is no leader or `NotLeader` comes back → `ErrNotReady` right away.
- **Serving rule:**
  `serving = caughtUp && ((Role==Leader && QuorumActive) || (Role==Follower && now−LastLeaderContact ≤ ElectionMax))`.
  The `caughtUp` latch is set once `s.fsm.LastApplied() ≥` the first `CommitIndex > 0` observed after boot, and it never resets.
  While not serving, the handshake returns `ErrNotReady`, ops return `ErrNotReady`, and a server that has been not-serving for more than `ElectionMax` closes all its client conns.
- `cluster.NewInProcess(t testing.TB, n int, opts ...Option) *InProcess` (pre-created loopback listeners, `t.TempDir()` data, `Fsync` off unless `WithFsync()`):
  - `Addrs() []string`, `Addr(id int) string`, `Leader(t) int` (waits)
  - `Kill(id)`, `Restart(id)` (same addrs and dir), `Partition(groups ...[]int)`, `Heal()`
  - `Info(id) proto.ServerInfo`, `WaitConverged(t)` (equal LastApplied and Digest across live servers), `Server(id) *server.Server`

- [ ] **Step 1: Write failing tests**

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

- [ ] **Step 2: Run → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run `go test -race -count=3 ./internal/server/` → PASS**
- [ ] **Step 5: Commit** `feat(server): raft-backed ensemble, follower forwarding, serving rule, test cluster`

### Task 12: `client` — library basics

**Files:** Create `client/{client.go,conn.go,ops.go,watch.go,errors.go,options.go}`; Test `client/client_test.go` (external package `client_test`, because `internal/cluster` imports `client`)

**Interfaces — Consumes:** `proto`, server via TCP. **Produces:**
- `Connect(ctx context.Context, servers []string, opts ...Option) (*Client, error)`. Options: `WithSessionTimeout(time.Duration)`, `WithFixedOrder()` (no shuffling), `WithLogger(*slog.Logger)`.
- Ops, all of which take `ctx`:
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
  - `EnsurePath(ctx, path string) error` (creates missing persistent parents and ignores `ErrNodeExists`)
- `SessionID() int64`, `ConnectedServer() string`, `State() State`, `WatchState() <-chan State` (a new buffered channel per call), `Expired() <-chan struct{}`, `Close() error` (sends `OpCloseSession`), `Abandon()` (test/demo helper: drops the TCP conn and stops every goroutine **without** closing the session; permanent), `Freeze(d time.Duration)` (test/demo helper: suspends pings, read timeouts and reconnects for `d` and then resumes normally, which simulates a GC pause or SIGSTOP inside one process on any OS)
- `ServerInfo(ctx, addr string) (proto.ServerInfo, error)` (admin connect)
- `type Stat = proto.Stat`; `type Event = proto.WatchEvent`; `State`: `StateConnecting, StateConnected, StateDisconnected, StateExpired, StateClosed`
- Mode constants: `Persistent, Ephemeral, Sequential, EphemeralSequential`
- Errors: `ErrNoNode, ErrNodeExists, ErrBadVersion, ErrNotEmpty, ErrNoChildrenForEphemerals, ErrBadArguments, ErrSessionExpired, ErrConnectionLoss` (deadline hit, write outcome unknown), `ErrClosed`
- Rules:
  - A `writeMu` is held from sending a write until its final response, which gives one outstanding write per session.
  - `seq` starts at 1 and increments per write.
  - `lastZxid = max` over responses and events.
  - Pings every timeout/3. If no frame arrives for 2·timeout/3, the connection is treated as lost.
  - A watch channel has capacity 1 and gets exactly one Event, then is closed. On session expiry, every outstanding watch channel gets `EventSessionExpired`.

- [ ] **Step 1: Write failing tests** (`cluster.NewInProcess` with n=1, then n=3)

```go
func TestClientCRUD(t *testing.T)            // Create/Get/SetData(v)/Children/Delete; errors map: Get missing → errors.Is(err, ErrNoNode); SetData bad version → ErrBadVersion
func TestClientWatchOneShot(t *testing.T)    // GetW /a; SetData twice → channel yields exactly one Event{NodeDataChanged,/a} then closed
func TestClientChildWatch(t *testing.T)      // ChildrenW /p; Create /p/c → NodeChildrenChanged
func TestClientExistsWatch(t *testing.T)     // ExistsW /x (false); Create /x → NodeCreated
func TestIdleClientStaysAlive(t *testing.T)  // timeout 2s, idle 6s → ephemeral exists, State Connected
func TestCloseRemovesEphemerals(t *testing.T) // Close() → other client sees ephemeral gone ≤ 500ms
func TestAbandonExpires(t *testing.T)        // Abandon() → other client sees ephemeral gone within timeout+1s
```

- [ ] **Step 2: Run → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run `go test -race ./client/` → PASS**
- [ ] **Step 5: Commit** `feat(client): session client with ops, pings, one-shot watches`

### Task 13: `client` — reconnection, transparent retry, watch re-registration

**Files:** Modify `client/{conn.go,watch.go}`; Test `client/reconnect_test.go` (package `client_test`)

**Interfaces — Produces** (same API; new behavior):
- When the connection drops: `StateDisconnected`, then try servers round-robin (starting with the next one) with backoff 50 ms → 1 s.
- Each attempt sends `ConnectRequest{SessionID, TimeoutMs, LastZxid}`. An `ErrNotReady` reply → try the next server.
- On success: `OpSetWatches{RelZxid: lastZxid, Data, Exist, Child}` → resend pending requests in xid order, with the write keeping its seq → `StateConnected`.
- An `ErrSessionExpired` reply → `StateExpired`, close `Expired()`, fail every op with `ErrSessionExpired`.
- An op whose `ctx` expires while disconnected → `ErrConnectionLoss`.

- [ ] **Step 1: Write failing tests** (in-process cluster n=3)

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

- [ ] **Step 2: Run → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run `go test -race -count=3 ./client/` → PASS**
- [ ] **Step 5: Commit** `feat(client): failover reconnect, exactly-once retry, watch re-registration`

### Task 14: Recipes — lock and leader election

**Files:** Create `recipes/{seqwait.go,lock.go,election.go}`; Test `recipes/{seqwait_test.go,lock_test.go,election_test.go}`

**Interfaces — Produces** (package `recipes`; the shared helpers are unexported, only `Mutex` and `Candidate` are public):
- `enqueue(ctx, c *client.Client, dir, prefix string, data []byte) (name string, err error)` (runs `EnsurePath(dir)` and creates an EphemeralSequential node)
- `waitTurn(ctx, c *client.Client, dir, prefix, name string) error`. It loops:
  1. `Children(dir)`, filter by prefix, sort by `Seq`.
  2. If `name` is first, return.
  3. Otherwise run `ExistsW(predecessor)`. If that returns false, go back to step 1 right away. Otherwise wait for the event, `ctx.Done()` or `c.Expired()`.

  If its own node is missing → `client.ErrSessionExpired`. An unexported `var testHookBeforeExists func()` runs between `Children` and `ExistsW`, for the vanishing-predecessor test.
- `seqOf(name string) (int64, error)` (parses the last 10 digits)
- `NewMutex(c *client.Client, dir string) *Mutex`; `(m) Lock(ctx) error`; `(m) Unlock(ctx) error`; `(m) Token() int64`; `(m) Lost() <-chan struct{}` (closed if the session expires while the lock is held)
- `NewCandidate(c *client.Client, dir, id string) *Candidate`; `(e) Campaign(ctx) error` (node data = `id`); `(e) Resign(ctx) error`; `(e) Leader(ctx) (string, error)` (data of the lowest node); `(e) Lost() <-chan struct{}`

- [ ] **Step 1: Write failing tests** (in-process cluster n=3, clients spread over servers)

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

- [ ] **Step 2: Run → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run `go test -race -count=3 ./recipes/` → PASS**
- [ ] **Step 5: Commit** `feat(recipes): lock and leader election, each contender watches its predecessor`

### Task 15: Binaries + process cluster (`internal/cluster/procs.go`) + e2e smoke

**Files:** Create `cmd/zkserver/main.go`, `cmd/zkcli/{main.go,ops.go,cluster.go,recipes.go}`, `internal/cluster/procs.go`; Test `tests/e2e_smoke_test.go` (`//go:build e2e`)

**Interfaces — Produces:**
- `zkserver -id N -peers 1=127.0.0.1:7001,2=... -client 127.0.0.1:800N -data DIR [-fsync=true] [-session-min 2s ...]`, logging slog JSON to stderr
- `zkcli -servers a,b,c [-timeout 5s] [-fixed] <cmd>` (`-fixed` = `WithFixedOrder()`, used to pin a demo client to one server). Commands:
  - `create [-e] [-s] P DATA`, `get [-w] P`, `set P DATA [-v N]`, `delete P [-v N]`
  - `ls [-w] P`, `stat P`, `sync P`, `info`
  - `watch P` (re-arms each time and prints events)
  - `hold P [DATA]` (creates an ephemeral, prints the session id and server, logs state changes, and blocks)
- `zkcli cluster -dir ~/.zkdata <start -n 3|4|5 | stop | kill ID | pause ID | resume ID | restart ID | status | leader | wipe>`. The state lives in `DIR/cluster.json` (pids, addrs) and the logs in `DIR/<id>/server.log`.
- `zkcli -servers ... lock -dir /locks/demo -id A -hold 5s` and `zkcli ... elect -dir /election/demo -id A`, which print timestamped transitions.
- `cluster.Start(o Options) (*Procs, error)` (`Options{N int; BaseDir, ServerBin string; ExtraArgs []string}`), `cluster.Open(baseDir string) (*Procs, error)`, `(c) Kill(id) error` (SIGKILL), `(c) Pause(id)` / `Resume(id)` (SIGSTOP/SIGCONT, Unix only), `(c) Restart(id) error`, `(c) Stop() error`, `(c) ClientAddrs() []string`, `(c) Info(ctx, id) (proto.ServerInfo, error)`, `(c) WaitLeader(ctx) (int, error)`, `(c) WaitConverged(ctx) error`

- [ ] **Step 1: Write failing test**

```go
func TestE2EStartKillRestart(t *testing.T) // TestMain builds binaries into t.TempDir; Start N=3 in t.TempDir; client creates /a; Kill(leader); Create /b succeeds ≤ 3s;
                                           // Restart(killed) → WaitConverged ≤ 10s; Info on all 3: equal LastApplied and Digest
```

- [ ] **Step 2: Run `make e2e` → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run `make build && make e2e` → PASS**
- [ ] **Step 5: Commit** `feat(cmd): server, cli, cluster manager, recipe demos; e2e smoke`

### Task 16: E2E failure suite, demo scripts, runbook

**Files:** Create `tests/e2e_failures_test.go`, `scripts/demo-{leader-crash,follower-restart,session-expiry,reconnect,lock,election,majority-loss}.sh`, `docs/demo-runbook.md`

Each script is 10–30 lines that call `bin/zkcli` (its `cluster`, data, `lock` and `elect` commands). They print each step before running it and stop with `read -p` between steps for the live demo. `DEMO_AUTO=1` skips the pauses (used in rehearsal). The runbook covers each demo: commands, what the audience should see, expected timings, and how to recover if something goes wrong.

- [ ] **Step 1: Write failing tests (one per demo, D1–D7)**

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

- [ ] **Step 2: Run `make e2e` → FAIL**  - [ ] **Step 3: Implement the scripts and fix the bugs these tests reveal**  - [ ] **Step 4: Run `make e2e` 3 times in a row → PASS each time.** Then run every script with `DEMO_AUTO=1` → exit 0.
- [ ] **Step 5: Commit** `test(e2e): failure scenarios D1–D7; demo scripts and runbook`

### Task 17: Consistency checking (linearizability + per-client order)

**Files:** Create `tests/{lin_model_test.go,lin_workload_test.go,lin_test.go}` (`//go:build linearizability`); `go get github.com/anishathalye/porcupine@latest` (test-only)

**Interfaces:**
- Model state is `(value string, version int32)` of `/reg`. Ops: `Set` (unconditional), `CAS` (SetData with version, output ok/ErrBadVersion) and `SyncGet` (Sync then Get).
- Each op is recorded with its call and return times from `time.Now().UnixNano()`.
- An op that fails with `ErrConnectionLoss` is recorded with return time = +∞ (Porcupine's standard treatment of ambiguous results).

- [ ] **Step 1: Write failing tests**

```go
func TestLinearizableUnderFaults(t *testing.T)  // in-process cluster n=5; 5 clients × 30s random Set/CAS/SyncGet; nemesis every 1s: random Partition/Heal/Kill/Restart (≤2 down)
                                                // → porcupine.CheckOperations(model, history) == true; also run with n=3
func TestPlainReadsMonotonicPerClient(t *testing.T) // same nemesis; each client alternates Set (own) and plain Get → per client: observed Version never decreases; Get after own Set ≥ that Set's Version (G3/G4)
func TestNoLostWatchUnderFaults(t *testing.T)   // 3 watchers re-arm GetW /reg in a loop; for every committed version > watcher's last seen version, watcher eventually sees ≥1 event (G7)
```

- [ ] **Step 2: Run `make lin` → FAIL (until harness exists), then fix any real violations found**
- [ ] **Step 3: Implement the workload, the nemesis and the model**  - [ ] **Step 4: Run `make lin` 5 times → PASS**
- [ ] **Step 5: Commit** `test(lin): porcupine linearizability, per-client monotonic reads, watch completeness under faults`

### Task 18: Benchmarks — latency and failover

**Files:** Create `cmd/zkcli/bench.go`, `scripts/plot.py` (optional), `results/`, `docs/results.md`

**Interfaces — Consumes:** `client`, `cluster.Procs`. **Produces:**
- `zkcli bench latency -dir ~/.zkdata -n 3|5 -op create|set|get|exists|syncget -target leader|follower -ops 10000 -warmup 1000 -clients 1|8 -runs 5 -out results/latency.csv`
  - It starts its own cluster through `cluster.Start`, with fsync on (`-fsync=false` is the ablation).
  - CSV columns: `n,op,target,clients,fsync,run,p50_us,p95_us,p99_us,max_us,mean_us,ops_per_s`
- `zkcli bench failover -dir ~/.zkdata -n 3|5 -trials 20 -out results/failover.csv`. Each trial:
  1. Wait for convergence.
  2. Start the writer: one client pinned to a **surviving follower** doing back-to-back `SetData`, recording completion times.
  3. Record `t0`, then SIGKILL the leader.
  4. `t_elect` = first time a survivor's `Info` reports `Role=leader`, a higher term and `Serving=true`, polled every 10 ms.
  5. `t_write` = first completed write after `t0`. `unavail` = the largest gap between consecutive completed writes around `t0`.
  6. Restart the killed server.

  CSV columns: `n,trial,elect_ms,first_write_ms,unavail_ms`. The variant `-writer-on-leader` also measures client reconnect.
- `docs/results.md`:
  - A table of medians, p95 and max for N=3 and N=5, leader vs follower, fsync on vs off.
  - The machine spec: CPU, `go version`, filesystem of `-dir`, governor.
  - An explanation of failover time = detection (election timeout 250–500 ms) + election RTTs + client retry backoff.

- [ ] **Step 1: Write failing test** `cmd/zkcli/bench_test.go`: `TestPercentiles` with samples 1..100 µs → p50 = 50, p95 = 95, p99 = 99, max = 100 (nearest-rank).
- [ ] **Step 2: Run → FAIL**  - [ ] **Step 3: Implement**  - [ ] **Step 4: Run the test → PASS.** Then `zkcli bench latency` and `zkcli bench failover` for N=3 and N=5 → CSVs in `results/` and the table in `docs/results.md`.
- [ ] **Step 5: Commit** `feat(bench): latency and failover benchmarks; results`

### Task 19: Documentation and release checklist

**Files:** Create or finish `docs/{architecture.md,design-decisions.md,test-plan.md}`; update `docs/{requirements.md,guarantees.md,results.md}`, `README.md`

- `architecture.md`: the §B diagram, the write, read, session and watch paths, the package map, and the threading model (which goroutine holds which lock).
- `design-decisions.md`: D1–D10 from §I.4, each with its alternative and reason.
- `test-plan.md`: test tiers (unit / raft-sim / in-process cluster / e2e / linearizability), each test id → the guarantee it pins, and how to run it.
- `requirements.md`: final traceability table (§I.1) with links to tests and demo scripts.
- `README.md`: quickstart (`make build`, `bin/zkcli cluster start -n 3`, `bin/zkcli ...`), demo list, the guarantees summary.

- [ ] **Step 1:** Write the docs. **Step 2:** Run all of §G "Pre-demo" and fix every failure. **Step 3:** Commit `docs: architecture, decisions, test plan, results`; tag `v1.0-demo`.

---

## G. Quality gates and additional checks

**Every commit:** `make check` (gofmt, vet, staticcheck, `go test -race ./...`) and CI green. Tests wait for conditions with `tu.Eventually`. `time.Sleep` is allowed only to show that something does **not** happen within a window (for example, a session not expiring).

**Per task (reviewer checklist):**
- The task's tests fail without the change.
- No mutex is held across network I/O or channel sends to other goroutines.
- Every goroutine has a stop path, and `Close()` waits for it (no goroutines leak in tests: compare `runtime.NumGoroutine()` before and after in the in-process cluster's teardown, with a tolerance of 5).
- Nothing in `FSM.Apply` reads the clock, `rand` or unordered map iteration.

**Per milestone:**
- `make stress` → 50/50 passes (Raft).
- `go test -race -count=10 ./internal/server/ ./client/ ./recipes/...`
- `make e2e` (3 runs in a row).
- `make lin` (5 runs).
- Replica digests equal after every e2e scenario.
- Logs show no `panic`, `DATA RACE` or `unexpected` lines.

**Benchmark hygiene:**
- Data dir on `~/` (btrfs), never on `/mnt/Windows-SSD` (NTFS) or `/tmp` (tmpfs, where fsync does nothing).
- Close heavy apps and set the CPU governor to `performance` if possible.
- Fix the process count, warm up, 5 runs, report the spread.
- Record the CPU model, `go version` and filesystem in `docs/results.md`.
- Note that every server shares one disk and CPU (localhost), so the absolute numbers are a lower bound on network cost and an upper bound on fsync contention.

**Pre-demo (2 days before):**
- Fresh `git clone` into a new dir → `make build && make check && make e2e`.
- Run every `scripts/demo-*.sh` twice in a row on the demo laptop. Time them, and keep each under 2 minutes.
- Run `zkcli cluster wipe` between demos.
- Rehearse the failure fallbacks in the runbook.
- Keep pre-recorded terminal casts (`asciinema`) of every demo as a backup.

**Viva readiness (every member should be able to answer):**
- Why expiry has to go through the log, and what happens if the leader that decided it crashes before commit.
- Why a new leader appends a no-op.
- Why §5.4.2 (no commit by counting replicas for old-term entries) matters.
- Why plain reads are not linearizable, and why sync+read is (G6 argument).
- How G4 survives switching servers.
- Herd effect, and why each contender watches only its predecessor.
- Lock safety under process pauses, and fencing tokens.
- What the failover time is made of.
- Why the duplicate table needs only the last result (D6).
- What happens when a majority is lost.

## H. Cut lines (if time runs short, drop in this order)

**Status for the Nov 25 deadline:** items 1–4 are cut now. Item 5 is cut only under the §E slip rule. Task 17 becomes a stretch goal: A does it on Nov 22 only if M4 is fully green. Without it, G4 is still covered by T13's `TestMonotonicReadsAcrossServers`, and G6 by `TestSyncThenGetIsFresh`.

1. `scripts/plot.py` and the fsync on/off ablation. Results are a table in `docs/results.md`.
2. `zkcli watch` re-arming and the interactive niceties.
3. `TestE2EPausedLeader` and the `pause/resume` commands.
4. Task 17 Porcupine test. Keep `TestPlainReadsMonotonicPerClient`, which needs no dependency.
5. Fast backup in Raft (fall back to decrementing `nextIndex` by 1; slower catch-up).

**Never cut:** replicated expiry, predecessor-watching recipes, the D1–D7 demos, latency and failover numbers for N=3 and N=5, `docs/guarantees.md`.

---

## I. Critical review of this plan

### I.1 Spec coverage

| Spec / write-up item | Tasks | Evidence |
|---|---|---|
| 3–5-node ensemble | T5–T8, T11, T15 | `TestManyElections5`, `TestEvenSplit4`, `TestReplicasConverge` (n=3,4,5), `zkcli cluster start -n 3\|4\|5`, bench N=3/5 |
| Hierarchical namespace, versioned updates | T2, T4 | `TestSetDataVersions`, `TestDelete` |
| Consensus-ordered write log | T5–T7, T11 | Raft safety checker, `TestReplicasConverge`, Porcupine |
| Persistent / ephemeral / sequential nodes | T2, T4 | `TestSequentialNames`, `TestEphemeralOwnerAndNoChildren` |
| One-shot change watches | T3, T4, T9, T12, T13 | `TestClientWatchOneShot`, RF-1, `TestWatchSurvivesReconnect` |
| Ephemerals tied to sessions, removed after replicated expiry decision | T4, T10, T11 | `TestExpiryDecidedOnceAcrossServers`, D3 |
| Lock + election via sequential ephemerals, each contender watches its predecessor | T14 | `TestNoHerdEffect`, `TestPredecessorVanishesBeforeWatch`, D5, D6 |
| Demo: server failure, session expiry, reconnection | T16 | D1–D4, D7 scripts and e2e tests |
| Read freshness and per-client ordering stated precisely | §C, T1, T17 | `docs/guarantees.md` G3–G6, Porcupine, monotonic-read checker |
| Latency and failover time | T18 | `results/*.csv`, `docs/results.md` |
| Restart recovery, retried requests, loss of majority (write-up) | T7, T9, T11, T13, T16 | `TestWALTornTail`, `TestDroppedResponseRetrySafe`, RF-3, D7 |
| Requirements / architecture / decisions / test-plan docs (write-up) | T1, T19 | `docs/*.md` |

No uncovered item.

### I.2 Does the plan work? Defects found in the first draft and fixed above

1. **Waiters keyed by log index return the wrong result.** If a leader change overwrites index *i*, a waiter on *i* gets another client's result. **Fix:** waiters are keyed by `ProposalID`, with a boot nonce so that a restarted server never matches its own old entries.
2. **A dedup table that stores only the last result breaks with pipelined writes.** If w1 and w2 both commit and the client retries w1, w1's result is gone. **Fix:** one outstanding write per session (G2/D6). The latency measurements are unaffected. Only single-client throughput is limited.
3. **A restarted server would serve an empty tree.** Raft doesn't persist `commitIndex`, so it re-applies only after the leader tells it. **Fix:** the `caughtUp` latch in the serving rule, plus the handshake check from G4 (RF-5 test).
4. **Watches were lost on reconnect, which deadlocks the recipes.** A lock waiter would sleep forever. **Fix:** `SetWatches` with `RelZxid` and the rules in Task 4.
5. **Non-deterministic apply.** Wall-clock `mtime`, map-order ephemeral deletion and random IDs would make replicas diverge. **Fix:** leader-stamped `TimeMs`, sorted deletion, `SessionID` = index, and the digest-equality tests.
6. **Mass expiry after failover.** `lastSeen` lives only in memory on the old leader. **Fix:** the new leader resets every session (G8), tested by `TestSessionSurvivesLeaderFailover`.
7. **Apply loop blocked on a slow socket.** **Fix:** non-blocking `Notify` with a bounded queue that disconnects the slow consumer, plus the RF-2 test. Reconnect plus SetWatches makes sure no event is lost.
8. **Watch registration racing apply.** **Fix:** reads register inside the fsm read lock, and apply triggers inside the write lock (RF-1).
9. **gob stale-field trap.** Decoding into a reused struct keeps old fields. **Fix:** `Recv[T]` always allocates (`TestRecvAlwaysFreshValue`).
10. **Benchmarks on the wrong disk.** The repo sits on NTFS and `/tmp` is tmpfs, so fsync numbers would be meaningless. **Fix:** data dirs under `~/.zkdata` (btrfs), recorded in the results.
11. **Team blocked on Raft.** **Fix:** the `server.Consensus` interface plus `DevLog`, so B and C have a working single-node server by M1 (Nov 12), before Raft is done.
12. **An old leader cut off from quorum keeps serving stale reads.** **Fix:** CheckQuorum, the serving rule and closing client conns, which turns G5's best-effort bound into a testable property.
13. **Tests that could pass without testing anything, or be ordered wrong (found in self-review).**
    - The slow-consumer test could pass vacuously because loopback socket buffers absorb the frames → `StallWriter` hook.
    - RF-4 needed a client pause it could resume from → `Freeze(d)`.
    - A reconnect test sat in Task 9 before reconnect existed → moved to Task 10.
    - The client tests needed the in-process cluster before Task 11 → n=1 version created in Task 9.

### I.3 Remaining risks (ranked)

| # | Risk | Likelihood / impact | Mitigation | Trigger |
|---|---|---|---|---|
| 1 | Our own Raft has subtle bugs that show up as flaky integration tests | High / High | Raft-only simulator, safety checker, 50× stress, done by Nov 14 | `make stress` < 50/50 on Nov 14 → §E decision |
| 2 | Timing-based tests flaky under `-race` or on slow laptops | High / Medium | All timings in Config; tests use `Eventually` with ≥2× margins; CI at `-count=1`, stress runs local | Any test failing > 1/50 → widen margin or fix the race; never `t.Skip` |
| 3 | Integration bugs between B and C at M3 (Nov 18) | Medium / High | Interfaces frozen in this plan; T9 raw-wire tests pin the protocol; daily merge to `main` | Interface change → update this plan's Interfaces block in the same PR |
| 4 | Teammates on Windows: SIGSTOP and the bash scripts don't work | Medium / Medium | Cluster control written in Go (`internal/cluster`); `Abandon()` simulates a hung client on any OS; demo laptop = Linux | Check on day 1 |
| 5 | Only 20 days to the Nov 25 deadline; own Raft in about 8 days is aggressive | Certain / High | Cut lines 1–4 applied; Task 9 moved to C to shorten the longest dependency chain; daily merges; freeze Nov 22 | Any milestone in §E slips by more than a day → apply the slip rules |
| 6 | Log grows without bound (no snapshots) | Low / Low | Benchmark ≈ 10⁵ entries; replay is seconds; `zkcli cluster wipe` between runs; documented non-goal | Restart catch-up > 10 s |

### I.4 Alternatives considered (these become `docs/design-decisions.md`)

| # | Decision | Chosen | Main alternative | Why |
|---|---|---|---|---|
| D1 | Consensus | Raft (own code) | Zab, Multi-Paxos, `etcd/raft` | Promised in the write-up; best paper and test lore; `etcd/raft` kept as a fallback behind the same interface |
| D2 | Peer RPC | `net/rpc` + gob | gRPC/protobuf | Stdlib only (write-up), no codegen; peers only need request/response |
| D3 | Client protocol | Custom gob frames over TCP | `net/rpc`, HTTP/JSON | Needs server push (watch events) on the same FIFO stream as responses for G7 ordering |
| D4 | Reads | Local copy, plus `Sync` | ReadIndex / leader leases | Matches ZooKeeper; the spec asks us to state freshness, and local + sync gives both a fast and a linearizable path to explain |
| D5 | Expiry | Leader detects, log decides | Every server votes; client-side timers | Single decision point (spec: "replicated expiry decision"); same as ZooKeeper |
| D6 | Write concurrency | One outstanding write per session | Pipelining with a dedup window | Keeps G2/G3 trivially correct; latency, the measured metric, is unchanged |
| D7 | zxid | Raft log index | `epoch<<32 \| counter` | Already unique, totally ordered, and shared by all replicas |
| D8 | Durability | One WAL file (state + entries), CRC, fsync | Two files, or BoltDB | One fsync per batch; torn-tail recovery is easy to test; stdlib only |
| D9 | Snapshots | Not built | Snapshot + InstallSnapshot | Large piece of work with no spec requirement; log size stays small for the demos |
| D10 | Test tiers | Raft simulator + in-process cluster + process e2e + Porcupine | Process-level only | The simulator and in-process cluster give fast, controllable partitions; e2e gives real SIGKILL; Porcupine backs the "precise guarantees" claim with evidence |

### I.5 Verdict

For the constraints (3 people, Go stdlib, our own Raft as promised in the write-up, 20 days to Nov 25, everything on one laptop), I think this is the strongest plan available. It covers every item in the spec and the write-up. The guarantees come first and every test is tied to one of them. The parallel work is set up so nobody waits on Raft. Every ambiguous-outcome path (failover mid-write, reconnect at the expiry edge, a server lagging behind its client) has a pinning test. Two conditions apply:
1. Keep to the milestones in §E. With 20 days there is no buffer, so a slip of more than a day has to trigger the slip rules at once.
2. Make the Raft call on 2026-11-14 based on `make stress`, not on how confident people feel.

The one thing that would improve the plan further is information we don't have yet: whether the instructor would accept `etcd/raft` as a fallback. Ask now, while the decision is cheap.
