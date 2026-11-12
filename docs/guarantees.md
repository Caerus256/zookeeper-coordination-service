# Guarantees

What our service promises, and the failure model those promises assume. Each test says which of these it checks (G1 to G9).

## G1. Writes are linearizable

Create, delete, setData, session create/close/expire and sync all go through the Raft log, and every server applies log entries in index order. A write is only acknowledged after it is committed (fsynced on a majority of servers) and applied on the server that answers the client.

## G2. Each write happens exactly once per session

Every write carries `(SessionID, Seq)`. The state machine applies a given seq at most once and gives any retry the cached result. The client library only allows one outstanding write per session, so keeping the last result is enough.

## G3. A session's operations happen in order

What we promise, precisely:

- On one connection, the server handles a session's requests one at a time, in the order they arrive. So they take effect in the order the client library sent them, and a read sees every earlier write from the same session.
- Writes stay in order across reconnects too. A session has at most one write in flight, and a write that's retried after a reconnect keeps its sequence number. So each write takes effect exactly once, and in the order the writes were issued.
- Code that waits for each call before making the next one (one goroutine, one call at a time) gets everything in order, reads included, even across reconnects.
- What we don't promise: if several goroutines have calls in flight on the same client when the connection drops, each call retries on its own after the reconnect. Their order relative to each other isn't fixed, because they were concurrent in the first place.

## G4. Read-your-writes and monotonic reads, even across servers

Every response carries the server's `lastApplied` zxid, and every watch event carries the zxid of the change that fired it. The client keeps two numbers:
- `seenZxid`, the highest zxid in any response or event. It's what the app may already know about.
- `lastZxid`, the highest zxid in a response. Every event up to there has been delivered.

Both start at the session id, because that's the log index of the session's own CreateSession. They only differ while one log entry's watch events are still arriving.

A reconnect sends `seenZxid`. A server won't take the session while its `lastApplied` is behind that or behind the session id. It waits up to `CatchUpWait` and then returns `ErrNotReady`, and the client tries another server. So a client never sees older state than it has already seen, even after switching servers, and a server that's merely behind never calls a live session expired.

## G5. Plain reads are sequentially consistent, not linearizable

Plain reads come from the server's local copy, so they can miss other clients' writes that this server hasn't applied yet. There's no hard limit on how stale they can be. In practice, a server that loses contact with the leader (as a follower) or with a quorum (as the leader) for more than 500 ms stops serving and closes its client connections.

## G6. Sync followed by a read is linearizable

`Sync` commits a no-op entry and returns once the local server has applied it. A read after that sees every write that was committed before `Sync` was called.

## G7. Watches

A watch fires once and delivers at most one event. Events go out on the same ordered stream as responses, so the client gets the event before any response that shows the change. Several changes can collapse into one event. After a reconnect, the client re-registers its watches along with `lastZxid`, and the server fires straight away for anything the client missed. The client doesn't count itself as connected until the server confirms this. If the server can't do it right then, the client tries another server. The one gap, which ZooKeeper has too, is a node that was created and deleted entirely while the client was disconnected.

## G8. Sessions and ephemeral nodes

A session only ends through a `CloseSession` log entry, either from an explicit close or because the leader decided it expired. All of its ephemeral nodes are deleted at that point in the log on every server. A new leader gives every session a fresh full timeout, so a failover on its own never expires anyone. Writes from a session that has ended fail with `SessionExpired`, and that check happens when the entry is applied.

## G9. Availability

The service keeps working while a majority of servers (2 of 3, 3 of 4 or 3 of 5) is up and connected. Without a majority, writes and session operations fail once their deadline passes, and the servers that are still up stop serving.

## Failure model

Servers can crash and come back with their disk intact. The network can drop, delay, duplicate or reorder messages, and it can partition. We don't handle Byzantine faults. To make progress, network delays eventually have to settle well below the election timeout. Clients can crash, and they don't come back.

## Locks

Mutual exclusion holds among clients whose sessions are alive. A holder that gets paused past its session timeout can still think it holds the lock. That's why `Token()` returns the lock node's sequence number, which only goes up within a lock directory, so it can be used as a fencing token.

## Out of scope

ACLs and authentication, session passwords, adding or removing servers at runtime, snapshots and log compaction, read-only mode, multi-op transactions, ZooKeeper wire compatibility and pipelined writes.
