# Binaries

| Binary | Purpose | Plan task |
|---|---|---|
| `zkserver` | One ensemble server | T15 |
| `zkcli` | Data commands (create / get / set / delete / ls / stat / sync / watch / hold / info), `cluster` control (start / stop / kill / restart / status / leader / wipe), `lock` and `elect` demos | T15 |
| `zkcli bench` | Latency and failover benchmarks, written to CSV | T18 |

Each binary is `cmd/<name>/`. `zkcli` keeps one file per command group: `ops.go`, `cluster.go`, `recipes.go`, `bench.go`.
