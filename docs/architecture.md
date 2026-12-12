# How the coordination service works

## Processes and communication

Each replica runs a client listener and a peer listener. A client connection has an ordered handler and a writer with space for 1,024 queued frames. A stalled connection closes when its queue fills, so the apply loop can keep serving other clients. TCP frames contain newline-delimited JSON. Node contents travel as Base64 so the public API accepts arbitrary bytes.

The peer listener handles RequestVote, AppendEntries, forwarded commands and session touches. Only peer addresses must be known across replicas. The `-client` port can vary independently. The commands below use a private directory for a three-server cluster. Start each server in its own terminal with the same peer list and a different ID, client port and data path.

```sh
peers=1=127.0.0.1:7201,2=127.0.0.1:7202,3=127.0.0.1:7203
bin/zkserver -id 1 -peers "$peers" -client 127.0.0.1:9301 -data "$HOME/.zkdata-python-manual/1"
bin/zkserver -id 2 -peers "$peers" -client 127.0.0.1:9302 -data "$HOME/.zkdata-python-manual/2"
bin/zkserver -id 3 -peers "$peers" -client 127.0.0.1:9303 -data "$HOME/.zkdata-python-manual/3"
```

Check the processes with `bin/zkcli -servers 127.0.0.1:9301,127.0.0.1:9302,127.0.0.1:9303 info`. Stop each manual server with Ctrl-C.

## Writes, reads and recovery

1. `client.py` assigns a sequence to each mutation. After a dropped reply the same request carries that sequence to another serving replica.
2. `server.py` records a local waiter for the proposal. A follower forwards the command over the peer port. The leader supplies the timestamp so replicas use the same metadata.
3. `raft.py` saves terms, votes and log entries to a checksummed write-ahead log. It holds an exclusive file lock. With fsync enabled, a follower flushes new entries before acknowledging. Each peer has a replication worker that repairs conflicting suffixes. Commits by replica count require a current-term entry.
4. The applier runs committed commands in index order. `state.py` updates the tree, session table and cached result, sends any watch notifications and wakes the local waiter. A follower replies to its client only after local application.
5. A local read and any watch registration share the state lock. A sync adds a barrier to the log. The client remembers separate zxids for reconnect freshness and watch restoration.

On restart, the server replays valid records and truncates an incomplete or checksum-invalid tail. A new leader commits a no-op in its term to establish the committed prefix. A returning replica waits to catch up before serving. Recovery assumes intact disks aside from incomplete tail writes. Keep backups outside the cluster if the data matters.

## Sessions and recipes

The session ID is the creation log index. The server clamps requested timeouts to 2–60 seconds by default. Followers batch activity reports to the leader. The leader starts a fresh timeout after election and proposes expiration only in its own term. Closing a session removes its ephemeral nodes in sorted order.

Lock contenders and election candidates create ephemeral sequential children. Each waiter watches the immediately preceding child and checks the list again if it vanishes during registration. The lowest number wins. The lock exposes that number as its fencing token. See [the guarantees](guarantees.md) for the assumptions behind this algorithm.
