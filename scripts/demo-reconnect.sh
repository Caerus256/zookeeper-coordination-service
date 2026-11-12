#!/usr/bin/env bash
# D4: the server a client is connected to dies. The client moves to another
# server with the same session, so its ephemeral node stays.
source "$(dirname "$0")/lib.sh"

step "Start three servers"
fresh_cluster 3
show $ZK create /app ""
step "A worker connects to server 2 and holds /app/w1"
bg worker $ZK -servers "$(servers_from 2)" -fixed -timeout 5s hold /app/w1
wait_for worker "holding /app/w1"
bglog worker
step "Kill server 2, the one the worker is talking to"
show $ZK cluster -dir "$DIR" kill 2
wait_for worker "is connected"
step "The worker moved to another server and kept its session"
bglog worker
step "Its ephemeral node is still there (we wait past the 5s timeout to be sure)"
sleep 6
show $ZK ls /app
[ "$($ZK ls /app)" = "w1" ]
