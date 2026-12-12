#!/usr/bin/env bash
# D7: with two of three servers gone there's no majority. Nothing can be
# written and the last server stops serving. One server back fixes it.
source "$(dirname "$0")/lib.sh"

step "Start three servers"
fresh_cluster 3
show $ZK create /d7 "start"
step "Kill servers 1 and 2"
show $ZK cluster -dir "$DIR" kill 1
show $ZK cluster -dir "$DIR" kill 2
step "Try to write. Without a majority it can't commit (we give up after 4s)"
if timeout 4 $ZK set /d7 "no majority" >/dev/null 2>&1; then
	echo "!! the write went through without a majority" >&2
	exit 1
fi
echo "   the write did not go through"
step "Server 3 stopped serving: it can't be sure its data is current"
sleep 1
show $ZK info
step "Bring server 1 back: two of three is a majority again"
show $ZK cluster -dir "$DIR" restart 1
show $ZK set /d7 "back"
show $ZK info
