#!/usr/bin/env bash
# D2: a follower misses writes while it's down and catches up when it's back.
source "$(dirname "$0")/lib.sh"

step "Start three servers"
fresh_cluster 3
L=$($ZK cluster -dir "$DIR" leader)
F=$((L % 3 + 1))
step "Kill server $F, a follower"
show $ZK cluster -dir "$DIR" kill "$F"
step "Write 50 nodes while it's down"
show $ZK create /d2 ""
for i in $(seq 1 50); do $ZK create "/d2/n$i" "$i" >/dev/null; done
echo "   (created /d2/n1 to /d2/n50)"
show $ZK cluster -dir "$DIR" status
step "Restart server $F. It gets the missing entries from the leader"
show $ZK cluster -dir "$DIR" restart "$F"
sleep 1
show $ZK cluster -dir "$DIR" status
echo "   server $F has $($ZK -servers "127.0.0.1:800$F" -fixed ls /d2 | wc -l) nodes under /d2"
[ "$($ZK -servers "127.0.0.1:800$F" -fixed ls /d2 | wc -l)" -eq 50 ]
