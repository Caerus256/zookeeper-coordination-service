# ZooKeeper-Inspired Coordination Service

Our project for the Distributed Systems course (Project 34), by Team 17: Maram Charan Teja, Madaka Narasinga Rao and Bhanu Sai Akhil.

We're building a small ZooKeeper-like service in Go. It runs on 3 to 5 servers that agree on every write through our own Raft implementation. On top of that there are sessions, ephemeral and sequential nodes, one-shot watches, and lock and leader election recipes.

So far we have the protocol types, the state machine (data tree, watches and sessions), Raft (elections and log replication), the server (connections, sessions with expiry through the log, forwarding and the serving rule), the peer transport and the client library (which moves to another server when its server fails, keeping its session and watches), and the lock and leader election recipes, all with tests. Three servers now run together on real Raft in the tests, and each server keeps its Raft log on disk, so it comes back with its data after a restart. `make build` gives you `bin/zkserver` and `bin/zkcli`; try `bin/zkcli cluster start -n 3`, then `bin/zkcli create /hello world` and `bin/zkcli info`. The seven demos are in `scripts/` and `docs/demo-runbook.md` walks through them.

## Layout

| Path | What's in it |
|---|---|
| `cmd/zkserver`, `cmd/zkcli` | The server, and one CLI for data commands, cluster control, the recipe demos and benchmarks |
| `internal/proto` | Wire and log types, encoding, error codes, path rules |
| `internal/state` | Data tree, watch manager and the replicated state machine |
| `internal/raft` | Our Raft: elections, log replication, the on-disk log |
| `internal/server` | Client connections, forwarding writes to the leader, sessions, the apply loop, server-to-server transport |
| `internal/cluster` | Runs a whole ensemble, either inside a test or as real processes |
| `internal/testutil` | Small helpers for tests |
| `client/` | The client library |
| `recipes/` | Distributed lock and leader election |
| `tests/` | End-to-end and linearizability tests (behind build tags) |
| `docs/` | Plan, requirements and guarantees. `docs/course/` has the topic list and our write-up. |

## Building and testing

You need Go 1.25 or newer (we use 1.27) and staticcheck:

```sh
go install honnef.co/go/tools/cmd/staticcheck@latest
make check    # gofmt, go vet, staticcheck, then go test -race ./...
make build    # puts the binaries in bin/ once they exist
```

Run `make check` before you push.

Put server data on a normal Linux filesystem. The default will be `~/.zkdata`. On an NTFS (Windows) drive or in `/tmp` the fsync timings are meaningless, so don't benchmark there.

## Docs

- `docs/plan.md`: what we're building, in what order, and who's doing what
- `docs/guarantees.md`: the consistency guarantees our tests check
- `docs/requirements.md`: the project spec and where each part of it is handled
