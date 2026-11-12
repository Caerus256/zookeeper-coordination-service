# ZooKeeper-Inspired Coordination Service

Our project for the Distributed Systems course (Project 34), by Team 17: Maram Charan Teja, Madaka Narasinga Rao and Bhanu Sai Akhil.

It's a small ZooKeeper-like service in Go. 3 to 5 servers agree on every write through our own Raft implementation and keep their log on disk. Clients see a tree of nodes with version numbers, and get:
- sessions, with ephemeral nodes that go away when a session expires (decided through the log)
- sequential nodes and one-shot watches
- a lock and a leader election built on top of them

A client whose server fails moves to another one and keeps its session and watches.

## Quick start

You need Go 1.25 or newer (we use 1.27) on Linux, or WSL on Windows.

```sh
make build                          # bin/zkserver and bin/zkcli
bin/zkcli cluster start -n 3        # three servers on ports 8001 to 8003, data in ~/.zkdata
bin/zkcli create /hello world
bin/zkcli get /hello
bin/zkcli info                      # each server's role, term and how far it has applied
bin/zkcli cluster kill 1            # SIGKILL server 1, and keep using the others
bin/zkcli cluster restart 1         # it comes back from its log
bin/zkcli cluster wipe              # stop everything and delete the data
```

Run `bin/zkcli` with no arguments for the full list of commands.

## Demos

Seven scripts in `scripts/`, each starting its own cluster:

| Script | Shows |
|---|---|
| `demo-leader-crash.sh` | Killing the leader: a new one is elected and writes carry on |
| `demo-follower-restart.sh` | A follower catching up after being down |
| `demo-session-expiry.sh` | A crashed client's ephemeral node disappearing on every server |
| `demo-reconnect.sh` | A client moving to another server and keeping its session |
| `demo-lock.sh` | Lock handoff when the holder dies, waking only the next waiter |
| `demo-election.sh` | Leader election and failover |
| `demo-majority-loss.sh` | No majority, no writes; the service comes back with one server |

`docs/demo-runbook.md` says what to show and say for each one. `DEMO_AUTO=1 scripts/demo-lock.sh` runs one straight through, as a rehearsal.

## Results in short

On one laptop, with fsync on: writes take about 1.6 to 1.9 ms (fsync dominates) and plain reads about 16 µs. When the leader is killed, a new one is serving after about 0.3 s (median), and writes pause for 0.35 s median and 0.76 s at worst. The full tables and where the time goes are in `docs/results.md`.

## Testing

```sh
make check    # gofmt, go vet, staticcheck, then every test with the race detector (needs staticcheck:
              #   go install honnef.co/go/tools/cmd/staticcheck@latest)
make stress   # Raft crash and churn stress tests, 50 times (about 15 min)
make e2e      # end-to-end tests on real server processes
make lin      # Porcupine linearizability check under partitions and crashes
```

Run `make check` before you push. `docs/test-plan.md` lists which tests check which guarantee.

Keep server data on a normal Linux filesystem. On an NTFS (Windows) drive or in `/tmp`, fsync timings mean nothing.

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
| `scripts/` | The demo scripts |
| `results/` | Benchmark CSVs |
| `docs/` | Everything written down (below). `docs/course/` has the topic list and our write-up. |

## Docs

- `docs/guarantees.md`: what the service promises (G1 to G9) and the failure model
- `docs/architecture.md`: how it's put together, and what happens on a write, a read, a session and a watch
- `docs/design-decisions.md`: the main choices and the alternatives we didn't take
- `docs/test-plan.md`: how it's tested, and which test checks which guarantee
- `docs/results.md`: latency and failover measurements
- `docs/demo-runbook.md`: the demos
- `docs/requirements.md`: the project spec and where each part of it is handled
- `docs/plan.md`: the plan we worked from, with notes on what changed along the way
