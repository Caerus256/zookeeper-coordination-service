# ZooKeeper-Inspired Coordination Service

A ZooKeeper-inspired coordination service in Go. Distributed Systems Project 34, Team 17: Maram Charan Teja, Madaka Narasinga Rao, Bhanu Sai Akhil.

**Status:** project base only (plan Task 1). There are no runnable servers yet.

## Layout

| Path | What lives there |
|---|---|
| `cmd/zkserver`, `cmd/zkcli` | The server, and one CLI for data commands, cluster control, recipe demos and benchmarks |
| `internal/proto` | Wire and log types, codec, error codes, path rules |
| `internal/state` | Data tree, watch manager, replicated state machine |
| `internal/raft` | Our Raft: election, replication, WAL |
| `internal/server` | Client connections, write forwarding, sessions, apply loop, peer transport |
| `internal/cluster` | Run an ensemble in-process (tests) or as real processes (CLI, e2e) |
| `internal/testutil` | Test assertion helpers |
| `client/` | Public client library |
| `recipes/` | Distributed lock and leader election |
| `tests/` | End-to-end and linearizability tests (build tags) |
| `docs/` | Plan, requirements, guarantees; `docs/course/` has the topic list and write-up |

## Develop

You need Go 1.25 or newer (we use 1.27.x) and staticcheck:

```sh
go install honnef.co/go/tools/cmd/staticcheck@latest
make check    # gofmt, go vet, staticcheck, then go test -race ./...
make build    # binaries into bin/, as they get written
```

Keep server data directories on a native Linux filesystem (the default will be `~/.zkdata`). Don't put them on the NTFS mount or in `/tmp`, because fsync timings there are meaningless.

## Docs

- Plan: `docs/plan.md`
- Guarantees: `docs/guarantees.md`
- Requirements and traceability: `docs/requirements.md`
