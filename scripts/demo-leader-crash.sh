#!/usr/bin/env bash
# D1: kill the leader. A new one is elected and writes carry on.
source "$(dirname "$0")/lib.sh"

step "Start three servers"
fresh_cluster 3
step "Write something"
show $ZK create /d1 "before the crash"
L=$($ZK cluster -dir "$DIR" leader)
step "Kill the leader (server $L) with SIGKILL, like a crash"
show $ZK cluster -dir "$DIR" kill "$L"
step "Writes still work: the other two elected a new leader"
show $ZK set /d1 "after the crash"
show $ZK get /d1
show $ZK info
step "Bring server $L back. It rejoins as a follower and catches up from its own log"
show $ZK cluster -dir "$DIR" restart "$L"
sleep 1
show $ZK cluster -dir "$DIR" status
