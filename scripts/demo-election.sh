#!/usr/bin/env bash
# D6: three candidates, one leader. Kill the leader and exactly one other
# candidate takes over.
source "$(dirname "$0")/lib.sh"

step "Start three servers"
fresh_cluster 3
step "Three candidates campaign in /election/demo"
for i in 1 2 3; do
	bg "c$i" $ZK -servers "$(servers_from "$i")" -fixed -timeout 2s elect -dir /election/demo -id "cand$i"
done
wait_count "is LEADER" 1 10 c1 c2 c3
for i in 1 2 3; do bglog "c$i"; done
W=$(who_printed "is LEADER" c1 c2 c3)
step "Kill the leader ($W). About 2s later its session expires and one other takes over"
kill -9 "$(bgpid "$W")"
OTHERS=$(for i in 1 2 3; do [ "c$i" = "$W" ] || echo "c$i"; done)
wait_count "is LEADER" 1 8 $OTHERS
for c in $OTHERS; do bglog "$c"; done
step "Everyone sees the same leader node"
show $ZK ls /election/demo
