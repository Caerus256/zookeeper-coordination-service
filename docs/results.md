# Latency and failover

Measured on 13 December 2026 with Python 3.14.10, real server processes on one Linux machine, loopback TCP, and Btrfs log directories with fsync enabled. Other verification tasks shared the machine.

## Operation latency

Each cell gives the median of three p50 measurements in **microseconds**. Each run used 40 warm-up operations followed by 200 measured operations split among the clients. The [90 raw rows](../results/latency.csv) include p95, p99, maximum, mean and throughput.

| Servers | Clients | Target | Create | Set | Get | Exists | Sync + get |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 3 | 1 | Leader | 2032.1 | 1920.9 | 65.3 | 44.3 | 1986.5 |
| 3 | 1 | Follower | 3436.5 | 2348.7 | 44.8 | 53.7 | 2486.5 |
| 5 | 1 | Leader | 1715.7 | 2154.6 | 54.5 | 44.7 | 2121.1 |
| 5 | 1 | Follower | 2192.5 | 2650.9 | 38.4 | 47.0 | 2363.7 |
| 3 | 8 | Leader | 7286.2 | 8347.2 | 324.5 | 309.2 | 8358.0 |
| 3 | 8 | Follower | 8911.9 | 9083.6 | 333.6 | 331.3 | 8433.6 |

For three servers and one client on the leader, a local get took about 65 µs at the median. Adding the replicated sync barrier raised that to about 2 ms. Eight concurrent clients increased median set throughput from 521 to 928 operations per second on that leader. The median latency per set rose from 1.92 to 8.35 ms.

## Leader failover

The benchmark killed the Raft leader 20 times per setup while one client issued writes. Each trial restarted the failed replica. [All 60 trials](../results/failover.csv) report **milliseconds**.

| Servers | Writer started on | Median time to observe a serving leader | Median first new write | Median write gap | Largest write gap |
| --- | --- | ---: | ---: | ---: | ---: |
| 3 | Follower | 329.6 | 337.9 | 337.1 | 485.7 |
| 5 | Follower | 325.9 | 346.8 | 345.8 | 466.1 |
| 3 | Leader | 351.3 | 385.4 | 383.8 | 450.2 |

The first new write must start after the kill. The gap measures time between completed writes, starting with the last completion before the kill. Polling can observe the new leader slightly after a write succeeds.

## Reproduce

Run from the root of the repo with a fresh output folder. The tools append to existing CSVs. Use the default log directory on a native Linux filesystem or supply `-dir` with a suitable path.

```sh
out=$(mktemp -d)
for n in 3 5; do
    bin/zkcli bench latency -n "$n" -ops 200 -warmup 40 -runs 3 -out "$out/latency.csv"
done
bin/zkcli bench latency -n 3 -clients 8 -ops 200 -warmup 40 -runs 3 -out "$out/latency.csv"
for n in 3 5; do
    bin/zkcli bench failover -n "$n" -trials 20 -out "$out/failover.csv"
done
bin/zkcli bench failover -n 3 -trials 20 -writer-on-leader -out "$out/failover.csv"
echo "$out"
```

For a longer latency run, use `-ops 10000 -warmup 1000 -runs 5` with one client or `-runs 3` with eight clients.
