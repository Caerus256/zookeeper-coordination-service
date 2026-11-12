# Architecture

This is how the service is put together: what each package does, what happens on a write, a read, a session and a watch, and which goroutine holds which lock. The guarantees it all adds up to are in `guarantees.md`.

## The pieces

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

| Package | What it does |
|---|---|
| `internal/proto` | The messages between clients and servers, the command stored in each log entry, error codes, path rules, and a gob codec that always decodes into a fresh value |
| `internal/state` | The data tree, the one-shot watch manager, and the FSM that applies log commands: sessions, ephemeral nodes and the duplicate table for retries |
| `internal/raft` | Our Raft: elections, replication, commit, the applier, and the on-disk log (`FileStorage`). It does no networking itself |
| `internal/server` | One server: client connections, the read and write paths, forwarding writes to the leader, the session tracker, the rule for when to serve, and the net/rpc transport between servers |
| `client` | The client library: sessions, pings, watches, reconnecting to another server, and retrying writes with the same sequence number |
| `recipes` | The lock and leader election, both built on sequential ephemeral nodes |
| `internal/cluster` | Runs a cluster inside one test process, or as real `zkserver` processes for the CLI, benchmarks and e2e tests |
| `cmd/zkserver`, `cmd/zkcli` | The server binary, and one CLI for data commands, cluster control, the recipe demos and benchmarks |

## A write

1. The client sends the request with the next sequence number for its session. Only one write per session is in flight at a time.
2. The server it's connected to (call it S) turns it into a `Command`, gives it a `ProposalID` (server id, boot nonce, counter) and registers a waiter for that id.
3. If S is the leader it calls `raft.Propose`, which saves the entry to disk. Otherwise it sends the command to the leader with `Peer.Forward`, and the leader fills in the timestamp. Every replica uses that same timestamp, so applying stays deterministic.
4. The leader's replicator for each peer sends the entry. Once a majority has it and it's from the current term, it's committed, and the leader tells the followers straight away rather than waiting for the next heartbeat.
5. Every server's applier hands committed entries to its apply loop in order, which calls `FSM.Apply`. When S applies the entry with its `ProposalID`, it gives the result to the waiter, and the response goes back to the client.
6. If the leader dies before S hears back, S stops waiting as soon as it sees a new term (or after `ProposeTimeout` at the latest), answers "not ready", and the client retries with the same sequence number. If the first try did commit, the FSM's duplicate table hands back its original result, so the write happens once.

## A read

Reads are answered from S's own copy of the tree, under the FSM's read lock. A read that sets a watch registers it under that same lock, so a write can't be applied between the read and the registration. That's why a client always either sees the new data or gets the event.

A plain read can miss writes S hasn't applied yet (G5). `Sync` goes through the log as a no-op, and a read after it sees everything committed before the `Sync` (G6). Every response carries S's `lastApplied` zxid, and the client remembers the largest it has seen. It starts at the session id, which is the index of the session's CreateSession, and also counts zxids from watch events. A server won't take a reconnecting client until it has applied at least that far, so a client never goes back in time, and a server that's merely behind never calls a live session expired (G4).

## A session

- **Creating a session** is a log entry, and the session id is that entry's index, so every server agrees on it.
- **Pings and touches:** clients ping every third of their timeout. Each server records when it last heard from each of its sessions, and every 250 ms sends that to the leader with `Peer.Touch`.
- **Expiry:** the leader checks every 100 ms. A session it hasn't heard about for longer than its timeout gets a `CloseSession` entry in the log. Applying it deletes the session's ephemeral nodes, in sorted order, on every server at the same point in the log (G8).
- **After a failover:** a new leader gives every session a fresh full timeout, because the last-heard times only lived in the old leader's memory.

## A watch

Watches live only on the server the client is connected to. Applying a change fires the matching watches while the FSM's write lock is still held, and events go out on the same ordered stream as responses.

When a client reconnects, it sends `SetWatches` with its watch paths and its `lastZxid`, before retrying anything else. The new server fires straight away for any watched node that changed after that zxid, and registers the rest again (G7). The reconnect only counts as done once the server answers OK. A server that took the session but then lost its leader answers "not ready", and the client moves on to another server, replaying from the same zxid.

The client keeps two zxids for this, because "I saw a change" and "I got every notification for that change" aren't the same thing. One log entry can fire several watches, and the connection can drop between their events.
- The reconnect asks for a server that has applied everything the client has seen, events included (`seenZxid`). Otherwise the app could hear about a change and then read the old value from a lagging server.
- `SetWatches` replays from the last zxid seen in a response (`lastZxid`). Responses and events share one ordered stream, so a response at or past an entry always comes after all of that entry's events. Replaying from an event's zxid instead would skip the watches whose events never arrived.

## Goroutines and locks

- **Per connection:** a reader, a worker that handles one request at a time in arrival order, and a writer that drains the outbound queue.
- **Never blocking:** `Notify` and other sends to the queue never block. A client whose queue fills up is disconnected rather than holding everyone else up.
- **Per server:** an accept loop, the apply loop, the session tracker's loop, and a loop that keeps the serving rule up to date.
- **The FSM lock:** an `RWMutex` that the apply loop takes for writing and reads take for reading. Watch triggers run inside it. The watch manager has its own mutex, but notifies watchers outside it.
- **The Raft lock:** one mutex. It's never held during an RPC or while sending on `ApplyCh`. Each peer has its own replicator goroutine with at most one AppendEntries in flight. There's also one applier goroutine and one ticker for timeouts and heartbeats.
- **Shutting down:** `Stop`/`Close` wait for every goroutine they started, and the tests check that none are left behind.

## On disk

Each server's data directory holds one file, `raft.wal`. Every change is a record of `[length][CRC32C][type and body]`: a new term or vote, an entry, or "truncate from here". Each change is fsynced before Raft acts on it. On startup the file is replayed, and if it ends with half a record or a bad checksum from a crash, it's cut off there. The tree itself is never saved: a restarted server rebuilds it by applying the log again once the leader tells it what's committed.
