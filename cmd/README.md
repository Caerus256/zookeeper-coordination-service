# Binaries

There are two programs, both added in Task 15.

`zkserver` runs one server in the ensemble.

`zkcli` is the client and the tool for everything else:
- data commands: create, get, set, delete, ls, stat, sync, watch, hold and info
- `cluster` commands to start, stop, kill, restart and check a local ensemble
- the `lock` and `elect` demos
- `bench` for the latency and failover measurements (Task 18)

`zkcli` has one file per group of commands: `ops.go`, `cluster.go`, `recipes.go` and `bench.go`.
