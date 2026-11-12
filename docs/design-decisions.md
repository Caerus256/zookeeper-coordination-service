# Design decisions

The main choices we made, what we could have done instead, and why we didn't.

| # | Decision | What we picked | Main alternative | Why |
|---|---|---|---|---|
| D1 | Consensus | Raft, our own code | Zab, Multi-Paxos, `etcd/raft` | We promised our own implementation in the write-up, and Raft has the clearest paper and the best-known ways to test it. It sits behind a small `Consensus` interface, so `etcd/raft` could have replaced it if ours hadn't been stable in time |
| D2 | RPC between servers | `net/rpc` with gob | gRPC with protobuf | Standard library only, no code generation, and servers only need request and reply |
| D3 | Client protocol | Our own gob frames over TCP | `net/rpc`, HTTP with JSON | The server has to push watch events on the same ordered stream as responses, so an event always arrives before any response that shows the change (G7) |
| D4 | Reads | From the local copy, plus `Sync` | ReadIndex or leader leases | It's what ZooKeeper does. The spec asks us to state read freshness precisely, and fast local reads plus a linearizable `Sync` path give us two clear guarantees to explain |
| D5 | Session expiry | The leader notices, the log decides | Each server decides; timers in the client | One decision point, which is what "a replicated expiry decision" in the spec means. Every server deletes the ephemeral nodes at the same log position |
| D6 | Writes per session | One in flight at a time | Pipelining with a window of remembered results | With one at a time, remembering the last result is enough to make retries safe, and per-client order is simple. Latency, which is what we measure, is the same |
| D7 | zxid | The Raft log index | `epoch<<32 \| counter` like ZooKeeper | The index is already unique, totally ordered and the same on every replica |
| D8 | Storage | One append-only file with checksums and fsync | Two files, or an embedded database | One fsync per change, easy to recover from a torn last write, standard library only |
| D9 | Snapshots | Not built | Snapshots plus InstallSnapshot | A lot of work the spec doesn't ask for. The log stays small enough for the demos and benchmarks |
| D10 | Testing | A Raft simulator, an in-process cluster, real-process e2e tests, and Porcupine | Real-process tests only | The simulator and in-process cluster give fast, controllable partitions and crashes. The e2e tests use real SIGKILLs. Porcupine checks the consistency claims against what actually happened |

A few smaller decisions that came up while building it:

- **Leader-stamped timestamps.** The leader fills in each command's timestamp, so applying an entry never reads the clock and every replica ends up with the same tree.
- **Session id = log index of CreateSession.** It's unique, and every replica picks the same one without talking to anyone.
- **Sequential names use the parent's cversion,** like ZooKeeper, so the counter never goes back down even after children are deleted.
- **A cut-off server stops serving.** A leader that hasn't heard from a majority for 500 ms steps down (CheckQuorum), and a server without a leader stops answering clients. That keeps plain reads from going stale for long.
- **A restarted server waits until it has caught up** before it serves anyone, so it never answers from an empty tree.
- **One NodeDeleted per connection.** When a node with both a data and a child watch is deleted, the server sends one event and the client hands it to both, the same as ZooKeeper.
- **Reconnect retries ops instead of replaying a queue.** After a reconnect, every op that was waiting retries itself, and a write keeps its sequence number. Writes still go one at a time, so for one caller making one call at a time the result is the same as replaying them in order. Calls that were in flight together from different goroutines can come back in a different order, which G3 says.
- **Two zxids in the client, both starting at the session id.** The reconnect uses the highest zxid seen in a response or an event, and `SetWatches` replays from the highest seen in a response. These came from an outside review, in two rounds. First, a lagging server could call a brand-new session expired. Then the fix for a lost watch let a client hear about a change and read the old value from a lagging server. Keeping both numbers fixes both.
- **Unlock and Resign keep the node until the delete is confirmed.** If the delete fails (say a timeout during a network blip), we may still hold the lock, so the caller can retry instead of leaving the queue stuck.
- **Fail-stop on disk errors.** If a server can't save its vote or log, it crashes rather than carrying on, because carrying on could elect two leaders or lose a committed write.
