# Running the coordination service

Use Linux with Python 3.10 or newer, Make and Bash. Run the commands from the root of the repo. Build the launchers with `make build`. If a shared folder blocks executable scripts or the working directory cannot be resolved, copy this folder to a native Linux directory and run it there. Keep the server logs on a filesystem with exclusive locks and fsync.

## Rehearse the seven demos

Run `make demos` with ports 7001–7003 and 8001–8003 free. It starts a private cluster for each scenario and cleans up the rehearsal data. A failing script stops the run.

| Demo | Script in `scripts/` | What to check |
| --- | --- | --- |
| D1 | `demo-leader-crash.sh` | Another server leads in a higher term. A write completes and the restarted replica catches up. |
| D2 | `demo-follower-restart.sh` | The returning follower reports all 50 children created during its outage. |
| D3 | `demo-session-expiry.sh` | Killing the worker eventually fires `NodeChildrenChanged`. All replicas lose the ephemeral child. |
| D4 | `demo-reconnect.sh` | The connection moves off server 2, the session ID stays the same and `/app/w1` survives. |
| D5 | `demo-lock.sh` | One waiter replaces the killed holder and gets a larger token. |
| D6 | `demo-election.sh` | Exactly one surviving candidate takes leadership. This election belongs to the application. Raft separately chooses the server that orders writes. |
| D7 | `demo-majority-loss.sh` | A write times out with one survivor. Restarting one more server restores writes. |

For a live walkthrough, run one script and press Enter at each step. The script wipes the selected cluster at the start and leaves it running at the end. Use a dedicated directory.

```sh
export ZK_DIR="$HOME/.zkdata-python-demo"
bash scripts/demo-lock.sh
bin/zkcli cluster -dir "$ZK_DIR" status
bin/zkcli cluster -dir "$ZK_DIR" wipe
```

## Manual checks

Start with an empty data directory. The commands below use the default `~/.zkdata-python`. Use `cluster stop` to preserve state across restarts.

```sh
bin/zkcli cluster start -n 3
bin/zkcli info
bin/zkcli create /config v0
bin/zkcli set /config v1 -v 0
bin/zkcli set /config stale -v 0   # expected version conflict
bin/zkcli get /config              # v1
bin/zkcli stat /config
bin/zkcli create /q
bin/zkcli create -s /q/job- a
bin/zkcli create -s /q/job- b
bin/zkcli ls /q
```

To observe a one-shot watch, run `bin/zkcli get -w /config` in another terminal. Change the data using `bin/zkcli set /config v2`. The watcher should print one `NodeDataChanged` event and exit. `bin/zkcli watch /config` keeps registering watches until interrupted.

```sh
leader=$(bin/zkcli cluster leader)
bin/zkcli cluster kill "$leader"
bin/zkcli set /config recovered
bin/zkcli cluster restart "$leader"
bin/zkcli cluster status
bin/zkcli cluster stop
```

A restarted process can listen before it has replayed its log. Check `info` for serving status and matching applied indexes. If startup fails, read `~/.zkdata-python/<id>/server.log`.

## Verification commands

| Command | What it runs |
| --- | --- |
| `make check` | Check the syntax and run all 213 tests. |
| `make scenarios` | Run the 168 tests in [tests/scenarios](tests/scenarios). |
| `python3 tests/run_suite.py --list` | List every discovered test without starting servers. |
| `make e2e` | Start real processes and exercise the CLI, server failures, pauses and restarts. |
| `make lin` | Check concurrent operations under partitions and restarts. `LIN_SECONDS` sets the duration of the extra partition test. |
| `make stress` | Repeat the 11 Raft regression tests ten times. |
| `make stress-faults` | Repeat the Figure 8 and churn tests 50 times. Use `RUNS=1 make stress-faults` for one pass. |
| `make demos` | Run all seven demos on the default ports. |

To run a single test, copy its name from the [test list](tests/manifest.txt). For example, this checks that a client keeps its session when its server fails.

```sh
PYTHONPATH=tests python3 -m unittest -v scenarios.test_client.ClientCases.test_ReconnectToAnotherServer
```

See [test coverage](ANALYSIS.md) and [benchmark results](docs/results.md) for details.
