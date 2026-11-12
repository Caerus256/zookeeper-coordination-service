# Demo runbook

Seven demos, one script each, in `scripts/`. Every script starts its own fresh 3-server cluster, prints each command before running it, and waits for Enter between steps. Afterwards the cluster stays up so you can poke at it with `bin/zkcli`.

## Before the demo

- Run `make build` once. The scripts use `bin/zkcli` and `bin/zkserver`.
- Rehearse with `DEMO_AUTO=1 scripts/demo-<name>.sh`: no pauses, and it exits with an error if something didn't happen the way it should. Every script should finish with exit code 0.
- The cluster uses ports 7001 to 7003 (servers) and 8001 to 8003 (clients), and keeps its data in `~/.zkdata`. Set `ZK_DIR=/some/dir` to put it somewhere else.
- Use a Linux terminal (or WSL). The scripts need bash and `kill -9`.
- Make the font big enough that the timestamps can be read from the back.

If anything gets stuck: press Ctrl-C, then run `bin/zkcli cluster wipe` and start the script again. Every script starts from scratch, so nothing carries over.

## A good order for the judges

1. D1 (one server fails), then D7 (a second one fails). Together they show the higher term and a write going through after the first failure, the restarted server catching up, and then a lone server refusing to serve because acknowledging a write without a majority would be unsafe.
2. D5 (lock handoff). Before killing the holder, ask the audience which waiter will wake up. It's the next one in line, and only that one.
3. D6 (leader election), to point out there are two kinds of leader here: the Raft leader orders the writes, and the application leader is chosen using the service itself.
4. The version check below (one minute).
5. D3 and D4 if there's time, or when asked about sessions.

## D1. Leader crash (`demo-leader-crash.sh`, about 30 s)

Shows: a server failing, and Raft electing a new leader.

1. Three servers start and the status table shows one leader.
2. We write `/d1` and SIGKILL the leader.
3. `set` and `get` still work right away; `info` shows a new leader in a higher term and the killed server as down.
4. We restart the killed server. A second later `status` shows it as a follower with the same applied index as the others.

Say: the client didn't notice anything. Writes paused for a fraction of a second while the other two elected a leader (the e2e test measured about 0.3 s). The restarted server read its log back from disk and got the rest from the leader.

## D2. Follower restart (`demo-follower-restart.sh`, about 30 s)

Shows: a server catching up after being down.

1. A follower is killed, and 50 nodes are written while it's down.
2. `status` shows it as down while the others moved on.
3. After the restart it has the same applied index, and the script counts 50 nodes under `/d2` on that server.

Say: the leader keeps the whole log, so the follower just gets what it missed. That's the same path a new server would use.

## D3. Session expiry (`demo-session-expiry.sh`, about 40 s)

Shows: ephemeral nodes tied to sessions, removed by a replicated expiry decision.

1. A worker process holds the ephemeral node `/app/w1`, with a 5 s session timeout.
2. We `kill -9` the worker, then watch `/app` from server 2 with `ls -w`.
3. About 5 s later the watch prints `event NodeChildrenChanged /app`.
4. `/app` is empty on all three servers.

Say: no server decided this alone. The leader noticed the missing heartbeats and put a CloseSession entry in the log, so every server deleted the node at the same point in the log (G8). The watch fired once (one-shot).

If the watch doesn't fire after 10 s: check `bin/zkcli info` to see that the cluster has a leader. Without one, nothing can expire.

## D4. Reconnection (`demo-reconnect.sh`, about 40 s)

Shows: a client moving to another server and keeping its session.

1. A worker connects to server 2 and holds `/app/w1`.
2. We kill server 2.
3. Within a fraction of a second the worker's log shows `session 0x.. is disconnected` and then `is connected` to another server, with the same session id.
4. After waiting past the 5 s timeout, `/app/w1` is still there.

Say: the client remembered its session id and the last zxid it had seen, so the new server could take the session over and wouldn't show the client older data than it had already seen (G4). Its watches were put back on the new server too.

## D5. Lock handoff (`demo-lock.sh`, about 30 s)

Shows: the lock recipe, with each waiter watching only its predecessor.

1. Three processes on three different servers ask for `/locks/demo`. One prints `ACQUIRED token 0` and the others wait.
2. We kill the holder.
3. About 2 s later (the session timeout here is 2 s) exactly one of the other two prints `ACQUIRED`, with a higher token.

Say: only the next process in line woke up. The other one is watching a different node and didn't hear anything (no herd effect). The token only goes up, so a resource protected by the lock can reject a holder that was paused past its timeout (fencing).

## D6. Leader election (`demo-election.sh`, about 30 s)

Shows: the leader election recipe.

1. Three candidates campaign. One prints `is LEADER`.
2. We kill it, and about 2 s later exactly one other candidate prints `is LEADER`.
3. `ls /election/demo` shows the two remaining candidate nodes; the lowest one is the leader.

Say: it's the same queue as the lock. Leading means having the lowest node.

## D7. Losing the majority (`demo-majority-loss.sh`, about 40 s)

Shows: what happens without a majority, and that the service comes back.

1. We kill two of the three servers.
2. A write gives up after 4 s: it can't be committed.
3. `info` shows the last server as a candidate that is not serving, with its term going up as it keeps trying to get elected.
4. We restart one server. A write works again, and `info` shows a leader.

Say: two of three is the minimum (G9). The last server stops serving reads because it can't know whether it's missing writes (G5), so it doesn't serve stale data.

## Bonus: two clients updating with the same version (about 1 min)

Shows: versioned updates, which the failure demos only use in passing. Run it on any cluster, for example the one D1 leaves running.

```sh
bin/zkcli create /config "v0"
bin/zkcli set /config "from A" -v 0     # prints: version 1
bin/zkcli set /config "from B" -v 0     # fails: version conflict
bin/zkcli get /config                   # from A
```

Say: both clients read version 0 and asked to write only if it's still version 0. The first one won. The second got `ErrBadVersion` instead of silently overwriting the first one's change, which is how you build a safe read-modify-write without a lock.

## If something goes wrong

- **A step hangs:** Ctrl-C, then `bin/zkcli cluster status` to see what's running. Then `bin/zkcli cluster wipe` and run the script again.
- **"a cluster is already running":** run `bin/zkcli cluster wipe` (or `stop` to keep the data).
- **"address already in use":** something else has ports 7001 to 7003 or 8001 to 8003. Find it with `ss -ltnp | grep -E ':(700|800)[1-3]'`.
- **A server won't start:** read `~/.zkdata/<id>/server.log`.
- **Plan B:** the same scenarios run as automated tests in `make e2e` (about 25 s). Have a recording of each demo ready as well.
