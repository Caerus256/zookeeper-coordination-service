# Guarantees

These are the guarantees our coordination service makes. Every test cites one of these ids (G1–G9). Source: plan §C.

- **G1 Linearizable writes.** Create, delete, setData, session create/close/expire and sync are all Raft log entries, applied in index order on every server. A write is acknowledged only after it has been committed (fsynced on a majority) **and** applied on the server that answers.
- **G2 Exactly-once writes per session.** Each write carries `(SessionID, Seq)`. The state machine applies a seq at most once and returns the cached result to any retry. The client library allows **one outstanding write per session**.
- **G3 FIFO client order.** A session's operations take effect in the order the library sends them. The server handles each connection's requests one at a time, in arrival order. After a reconnect, the client resends unanswered requests in their original order.
- **G4 Read-your-writes and monotonic reads, also across servers.** Every response carries the server's `lastApplied` zxid, and the client keeps the largest one it has seen as `lastZxid`. A server refuses a connect or reconnect while `lastApplied < lastZxid` (it waits up to `CatchUpWait`, then returns `ErrNotReady`).
- **G5 Plain reads are sequentially consistent, not linearizable.** They are served from the local copy and can miss other clients' writes that this server has not applied yet. No hard time bound is guaranteed. Best-effort bound: a server that has lost contact with the leader (as follower) or with a quorum (as leader) for more than 500 ms stops serving and closes its client connections.
- **G6 Sync followed by a read is linearizable.** `Sync` commits a no-op entry and returns after the local server has applied it. A read after it reflects every write committed before `Sync` was called.
- **G7 Watches.** A watch fires once, with at most one event per registration. Events travel on the session's FIFO stream, so the event arrives before any response that shows the change. Several changes can merge into one event. After a reconnect the client re-registers its watches along with `lastZxid`, and the server fires immediately for changes the client missed. Exception (same as ZooKeeper): a node created and deleted entirely while the client was disconnected goes unreported.
- **G8 Sessions and ephemerals.** A session ends only through a `CloseSession` log entry, from an explicit close or a leader-decided expiry. All of its ephemerals are deleted at that log position on every server. A new leader gives every session a fresh full timeout, so a failover alone never expires sessions. Writes from an ended session fail with `SessionExpired`, and that check happens at apply time.
- **G9 Availability.** The service keeps working while a majority (2 of 3, 3 of 4, 3 of 5) is up and connected. Without a majority, writes and session operations fail after their deadline and the remaining servers stop serving.

## Failure model

Servers crash and recover with stable storage. The network is asynchronous and can drop, delay, duplicate or reorder messages, and partition. There are no Byzantine faults. Liveness assumes delays eventually stay well below the election timeout. Clients crash and stop.

## Lock caveat

Mutual exclusion holds among clients whose sessions are live. A holder paused past its timeout can still believe it holds the lock, so `Token()` returns the lock node's sequence number, which only increases within a lock dir, as a fencing token.

## Non-goals

ACLs/auth, session passwords, dynamic membership, snapshots/log compaction, read-only mode, multi-op transactions, ZooKeeper wire compatibility, pipelined writes.
