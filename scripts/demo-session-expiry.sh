#!/usr/bin/env bash
# D3: a client holding an ephemeral node dies. When its session expires,
# the node is deleted on every server and a watcher hears about it.
source "$(dirname "$0")/lib.sh"

step "Start three servers"
fresh_cluster 3
show $ZK create /app ""
step "A worker joins (session timeout 5s) and holds the ephemeral node /app/w1"
bg worker $ZK -servers "$(servers_from 1)" -fixed -timeout 5s hold /app/w1 "worker one"
wait_for worker "holding /app/w1"
bglog worker
show $ZK ls /app
step "The worker crashes (kill -9). Watch /app from server 2: about 5s later w1 is gone"
kill -9 "$(bgpid worker)"
show $ZK -servers 127.0.0.1:8002 -fixed ls -w /app
step "It's gone on every server, at the same point in the log"
for p in 1 2 3; do
	echo "   server $p: [$($ZK -servers "127.0.0.1:800$p" -fixed ls /app | xargs)]"
	[ -z "$($ZK -servers "127.0.0.1:800$p" -fixed ls /app)" ]
done
