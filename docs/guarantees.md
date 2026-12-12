# Python service guarantees

The service assumes a fixed ensemble of trusted peers and clients. A crashed server recovers its disk. Progress needs a connected majority with eventual network stability.

| Contract | How the Python service implements it |
| --- | --- |
| G1 · Write order | Raft commits entries in log order. With fsync enabled, a majority persists a write before the serving server acknowledges local application. |
| G2 · Deduplication | A session has one outstanding write. Retries reuse its sequence number and the state machine caches the last result, including a failed version check. A timed-out call has an unknown outcome. Starting a new call assigns a new sequence. |
| G3 · Session ordering | The client serializes its requests. The server reads requests in order. Concurrent callers cannot assume which one acquires the session lock first. |
| G4 · Monotone reads | A reconnect sends the greatest zxid the client saw in any event or response. The replica waits until it has applied that index and the original session creation. |
| G5 · Local reads | A plain read can miss another client's latest write. A replica stops serving when its leader contact or quorum becomes stale. The configured election maximum defaults to 500 ms. |
| G6 · Strong reads | Call `sync` and then read on the same client. The local copy includes writes committed before the barrier began. Each short-lived CLI command opens a separate session. |
| G7 · Watches | Registration shares the state lock with the read. The connection queues events before responses that show the change. Restoration uses the last response zxid so partially received event batches can be recovered. A create and delete entirely within a disconnection can go unseen. |
| G8 · Expiry | The leader grants a fresh timeout on election. Only an applied close entry removes the session and its ephemeral nodes. An isolated former leader cannot forward an expiry decision to its successor. |
| G9 · Availability | 3, 4 and 5 replicas require 2, 3 and 3 votes respectively. Without a majority new writes cannot commit. |

Lock holders must use fencing tokens when performing external work. A paused holder can believe it still owns the lock after the server has expired its session. Preserve the lock directory to preserve its sequence counter.
