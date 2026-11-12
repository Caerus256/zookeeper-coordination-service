#!/usr/bin/env bash
# D5: three processes want one lock. Kill the holder and exactly one of the
# others gets it. Each waiter only watches the one before it.
source "$(dirname "$0")/lib.sh"

step "Start three servers"
fresh_cluster 3
step "Three processes, on three different servers, ask for /locks/demo"
for i in 1 2 3; do
	bg "p$i" $ZK -servers "$(servers_from "$i")" -fixed -timeout 2s lock -dir /locks/demo -id "p$i" -hold 0
done
wait_count ACQUIRED 1 10 p1 p2 p3
for i in 1 2 3; do bglog "p$i"; done
H=$(who_printed ACQUIRED p1 p2 p3)
step "Kill the holder ($H). Its session expires in about 2s and the next in line gets the lock"
kill -9 "$(bgpid "$H")"
OTHERS=$(for i in 1 2 3; do [ "p$i" = "$H" ] || echo "p$i"; done)
wait_count ACQUIRED 1 8 $OTHERS
sleep 1
wait_count ACQUIRED 1 1 $OTHERS
for p in $OTHERS; do bglog "$p"; done
