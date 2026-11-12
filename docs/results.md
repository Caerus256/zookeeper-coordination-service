# Results

Measured on Nov 12, 2026 with `zkcli bench`. The raw numbers are in `results/latency.csv` and `results/failover.csv`.

## Setup

- AMD Ryzen 7 260 (8 cores, 16 threads), 27 GB RAM, Linux 7.3.3 (CachyOS), Go 1.27.4
- CPU governor `powersave`, left as it was. That makes the numbers somewhat slower and noisier than `performance` would.
- All servers and clients on one machine, talking over loopback TCP. The data directory was on btrfs, with fsync on for every log write.
- Latency: 10,000 measured operations per run after 1,000 warm-up ones, 5 runs per setting (3 runs for 8 clients). The tables give the median across runs; "max" is the worst single operation.
- Failover: 20 trials per setting. Each trial SIGKILLs the leader while a client writes back to back.

Since everything shares one disk and one CPU, the network costs here are much lower than across machines, and the fsync cost is shared by every server. Treat the numbers as a picture of where time goes, not as what a real deployment would get.

## Operation latency, one client

All times in microseconds. "follower" means the client was connected to a follower, so writes were forwarded to the leader.

| Servers | Server | Operation | p50 | p95 | p99 | max | ops/s |
|---|---|---|---|---|---|---|---|
| 3 | leader | create | 1782 | 2212 | 2522 | 52972 | 543 |
| 3 | leader | set | 1805 | 2253 | 2598 | 61917 | 537 |
| 3 | leader | Sync + get | 1768 | 2093 | 2385 | 35814 | 558 |
| 3 | leader | get | 16 | 26 | 33 | 476 | 55352 |
| 3 | leader | exists | 16 | 26 | 33 | 610 | 55361 |
| 3 | follower | create | 1793 | 2227 | 2560 | 25621 | 547 |
| 3 | follower | set | 1818 | 2321 | 2779 | 42418 | 530 |
| 3 | follower | Sync + get | 1718 | 2202 | 2698 | 37251 | 569 |
| 3 | follower | get | 16 | 27 | 36 | 518 | 53228 |
| 3 | follower | exists | 16 | 27 | 35 | 273 | 53665 |
| 5 | leader | create | 1590 | 2101 | 2714 | 48849 | 593 |
| 5 | leader | set | 1568 | 2084 | 2757 | 61336 | 603 |
| 5 | leader | Sync + get | 1800 | 2232 | 2641 | 41301 | 541 |
| 5 | leader | get | 17 | 30 | 41 | 772 | 49476 |
| 5 | leader | exists | 17 | 30 | 42 | 453 | 50012 |
| 5 | follower | create | 1812 | 2244 | 2684 | 32633 | 541 |
| 5 | follower | set | 1788 | 2308 | 2944 | 40024 | 544 |
| 5 | follower | Sync + get | 1862 | 2317 | 2747 | 30799 | 525 |
| 5 | follower | get | 17 | 30 | 40 | 1030 | 49974 |
| 5 | follower | exists | 17 | 30 | 40 | 631 | 49600 |

What this shows:

- **Writes take about 1.6 to 1.9 ms,** and almost all of that is fsync. The leader writes the entry to disk, followers write it to disk, and a majority has to finish before it commits. Network time on loopback is tiny next to that.
- **Going through a follower costs almost nothing extra here,** at most a few hundred microseconds and usually less, because the forward to the leader is one loopback round trip. Across real machines it would add a network round trip.
- **Five servers are about as fast as three,** because the leader only waits for a majority and the extra followers reply in parallel.
- **Plain reads are about 100 times faster than writes** (16 to 17 µs, around 50,000 per second for one client), since they're answered from the server's own copy without touching the log (G5).
- **Sync + get costs about the same as a write,** because `Sync` goes through the log as a no-op. That's the price of a linearizable read (G6).
- **The occasional "max" of 25 to 60 ms** is a single slow fsync, or Go's garbage collector. It shows up in under 1% of operations (p99 is still under 3 ms).

## Eight clients at once (3 servers)

| Server | Operation | p50 µs | p95 µs | ops/s |
|---|---|---|---|---|
| leader | set | 6901 | 11035 | 1103 |
| leader | create | 7049 | 11109 | 1091 |
| leader | Sync + get | 6880 | 10259 | 1112 |
| leader | get | 24 | 39 | 295381 |
| follower | set | 7539 | 10980 | 1057 |
| follower | get | 24 | 38 | 299464 |

With eight clients, write throughput only roughly doubles, from about 550 to about 1,100 per second, while each write takes about 7 ms. The likely reason is that the leader does one fsync per entry and doesn't batch entries that arrive at the same time, so writes queue up behind each other's fsyncs. Batching (group commit) would be the first thing to add for throughput; it isn't needed for the project. Reads scale nearly perfectly: about 300,000 per second.

## Failover

The leader is SIGKILLed while a client writes as fast as it can. "Elect" is the time until a surviving server reports itself leader in a newer term and serving. "Unavailable" is the longest gap between two completed writes around the kill. All in milliseconds.

| Servers | Writer connected to | Elect: median / p95 / max | Unavailable: median / p95 / max |
|---|---|---|---|
| 3 | a follower | 321 / 420 / 430 | 346 / 758 / 758 |
| 5 | a follower | 306 / 410 / 424 | 355 / 757 / 758 |
| 3 | the leader (has to reconnect) | 350 / 451 / 467 | 358 / 760 / 760 |

Where the time goes:

1. **Noticing the leader is gone:** a follower only starts an election when it hasn't heard from the leader for its election timeout, picked at random between 250 and 500 ms. This is most of the failover time, and it's why "elect" always falls between about 250 and 470 ms.
2. **The election itself:** one round of RequestVote over loopback, a millisecond or two, plus the new leader committing its no-op entry (one fsync).
3. **The client's retry backoff:** while there's no leader, the server answers "not ready" and the client waits before retrying, 50 ms at first and doubling to 100, 200 and 400 ms. The unavailability numbers fall into two groups, about 350 ms and about 760 ms. That matches whether the next retry came right after the new leader was ready, or had just missed it and waited out a longer backoff step. A smaller cap on the backoff would shorten the tail.

A writer connected to the leader itself only adds a few tens of milliseconds over one connected to a follower. It has to notice the connection is dead and move to another server, which happens while the election is going on anyway.

Five servers fail over as fast as three. The election timeout is the same, and a majority of five replies as quickly as a majority of three.

## How to repeat this

```sh
make build
bin/zkcli bench latency -n 3 -ops 10000 -warmup 1000 -runs 5
bin/zkcli bench latency -n 5 -ops 10000 -warmup 1000 -runs 5
bin/zkcli bench latency -n 3 -ops 10000 -warmup 1000 -runs 3 -clients 8
bin/zkcli bench failover -n 3 -trials 20
bin/zkcli bench failover -n 5 -trials 20
bin/zkcli bench failover -n 3 -trials 20 -writer-on-leader
```

Each command starts its own cluster in `~/.zkdata/bench` and removes it afterwards, and appends to the CSV files in `results/`. The whole set takes about 25 minutes.
