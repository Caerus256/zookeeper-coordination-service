# Shared helpers for the demo scripts. Each demo sources this file.
#
#   ZK_DIR=...    where the cluster lives (default ~/.zkdata-python)
#   DEMO_AUTO=1   don't wait for Enter between steps (for rehearsals)

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ZK=bin/zkcli
DIR=${ZK_DIR:-$HOME/.zkdata-python}
LOGS=$(mktemp -d)
trap cleanup EXIT

# step prints what's about to happen and waits for Enter during a live demo.
step() {
	printf '\n\033[1m== %s\033[0m\n' "$*"
	if [ "${DEMO_AUTO:-}" != 1 ]; then read -rp "   (Enter) " _; fi
}

# show prints a command and then runs it.
show() {
	printf '$ %s\n' "$*"
	"$@"
}

# fresh_cluster wipes any old cluster and starts a new one with N servers.
fresh_cluster() {
	[ -x "$ZK" ] || make build >/dev/null
	$ZK cluster -dir "$DIR" wipe >/dev/null 2>&1 || true
	show $ZK cluster -dir "$DIR" start -n "${1:-3}"
}

# servers_from ID prints the client addresses starting with server ID, for -fixed.
servers_from() {
	local first=$1 out="" i
	for i in 0 1 2; do out+="127.0.0.1:800$(( (first - 1 + i) % 3 + 1 )),"; done
	echo "${out%,}"
}

# bg NAME CMD... runs a command in the background with its output in a log.
bg() {
	local name=$1
	shift
	"$@" >"$LOGS/$name.log" 2>&1 &
	echo $! >"$LOGS/$name.pid"
	disown # so bash doesn't print "Killed" when we kill it
}
bgpid() { cat "$LOGS/$1.pid"; }
bglog() { echo "   [$1]"; sed 's/^/     /' "$LOGS/$1.log"; }

# wait_for NAME TEXT [SECONDS] waits until NAME's output contains TEXT.
wait_for() {
	local name=$1 text=$2 secs=${3:-10} i
	for ((i = 0; i < secs * 10; i++)); do
		grep -q -- "$text" "$LOGS/$name.log" 2>/dev/null && return 0
		sleep 0.1
	done
	echo "!! timed out waiting for \"$text\" from $name" >&2
	return 1
}

# who_printed TEXT NAME... prints the names whose output contains TEXT.
who_printed() {
	local text=$1 name
	shift
	for name in "$@"; do
		if grep -q -- "$text" "$LOGS/$name.log" 2>/dev/null; then echo "$name"; fi
	done
}

# wait_count TEXT N SECONDS NAME... waits until exactly N of them printed TEXT.
wait_count() {
	local text=$1 want=$2 secs=$3 i
	shift 3
	for ((i = 0; i < secs * 10; i++)); do
		[ "$(who_printed "$text" "$@" | wc -l)" -eq "$want" ] && return 0
		sleep 0.1
	done
	echo "!! wanted $want of [$*] to print \"$text\", got: $(who_printed "$text" "$@" | xargs)" >&2
	return 1
}

cleanup() {
	local f
	for f in "$LOGS"/*.pid; do
		[ -e "$f" ] && kill -9 "$(cat "$f")" 2>/dev/null || true
	done
	rm -rf "$LOGS"
	# In a rehearsal, leave nothing running. In a live demo the cluster stays
	# up so you can poke at it; zkcli cluster stop when you're done.
	if [ "${DEMO_AUTO:-}" = 1 ]; then $ZK cluster -dir "$DIR" stop >/dev/null 2>&1 || true; fi
}
