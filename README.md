# ZooKeeper-inspired coordination service

Maram Charan Teja, Madaka Narasinga Rao and Bhanu Sai Akhil

We built a small service that lets processes share data and watch for changes. For example, a worker can create an ephemeral node under `/workers` when it starts. If the worker crashes, the cluster removes that node when the session expires. Anyone watching the list of workers gets a notification.

We use Raft to keep three to five servers in agreement. Clients can connect to any server. A follower forwards writes to the leader and answers reads locally, so a read can be a little behind. If you need to see another client's completed write, call `sync` before reading on the same connection.

## Run it locally

Follow the [setup instructions](EXECUTION.md) and run these commands from the root of the repo. The three servers use ports 7001 to 7003 for replication and 8001 to 8003 for clients.

```sh
make build
data=$(mktemp -d)
bin/zkcli cluster -dir "$data" start -n 3
bin/zkcli create /config blue
bin/zkcli get /config
bin/zkcli info
```

You should see `blue`, then one leader and two followers. Now kill the leader and try changing the value while it's down.

```sh
leader=$(bin/zkcli cluster -dir "$data" leader)
bin/zkcli cluster -dir "$data" kill "$leader"
bin/zkcli set /config green -v 0
bin/zkcli get /config
bin/zkcli cluster -dir "$data" restart "$leader"
bin/zkcli info
```

The two remaining servers can still form a majority. They elect a new leader and the write goes through. The `-v 0` flag tells the server to accept the change only if nobody has updated `/config` since we created it. Run the same `set` again and you'll get a version conflict.

The old leader replays its log and catches up on the write it missed. Run `bin/zkcli info` again to check that all three servers are serving and their `applied` indexes agree.

## Try a lock

With the cluster still running, open two terminals in the repo. Run this in the first one.

```sh
bin/zkcli lock -dir /locks/jobs -id alice -hold 0
```

Once Alice has the lock, run this in the second terminal.

```sh
bin/zkcli lock -dir /locks/jobs -id bob -hold 0
```

Bob waits. Press Ctrl+C in Alice's terminal and Bob should acquire the lock with a higher fencing token. Each client watches just the node ahead of it in the queue. Even with ten clients waiting, releasing the lock only wakes the next one.

Press Ctrl+C to release Bob's lock. Back in the shell where you started the cluster, stop the servers and keep their logs.

```sh
bin/zkcli cluster -dir "$data" stop
```

To delete this example's data as well, run `bin/zkcli cluster -dir "$data" wipe`.

## Tests and demos

```sh
make check    # run all 213 tests
make e2e      # start real server processes and test failures and restarts
make lin      # check concurrent reads and writes during partitions and crashes
make stress   # repeat the Raft tests
make demos    # run all seven demos
```

The [demo guide](EXECUTION.md#rehearse-the-seven-demos) covers session expiry, reconnects, lock handoff, leader election and what happens when the cluster loses its majority. Each script wipes its selected data directory on startup. `make demos` uses a temporary one.

## What we measured

We ran three servers on one machine and connected a single client to the leader. A local read took 65 µs at the median. Calling `sync` first brought that up to about 2 ms. We also killed the leader during a stream of writes. With the writer connected to a follower, the median gap between successful writes was 337 ms over 20 trials.

See the [benchmark results](docs/results.md) for the other configurations and the commands we used. The [architecture notes](docs/architecture.md) explain how requests move through the cluster and [the guarantees](docs/guarantees.md) cover what a client can rely on after a failure.

This is a course project for a trusted network. The servers use a fixed membership and have no authentication or TLS. They speak their own protocol, so use the client in this repo.
