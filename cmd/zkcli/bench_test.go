package main

import (
	"flag"
	"testing"
	"time"

	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func TestPercentiles(t *testing.T) {
	var samples []time.Duration
	for i := 100; i >= 1; i-- { // out of order on purpose
		samples = append(samples, time.Duration(i)*time.Microsecond)
	}
	s := summarize(samples, time.Second)
	tu.Eq(t, s.p50, 50*time.Microsecond)
	tu.Eq(t, s.p95, 95*time.Microsecond)
	tu.Eq(t, s.p99, 99*time.Microsecond)
	tu.Eq(t, s.max, 100*time.Microsecond)
	tu.Eq(t, s.mean, 50500*time.Nanosecond)
	tu.Eq(t, s.opsPerSec, 100.0)
}

func TestPercentilesSmall(t *testing.T) {
	s := summarize([]time.Duration{7 * time.Millisecond}, time.Second)
	tu.Eq(t, s.p50, 7*time.Millisecond)
	tu.Eq(t, s.p99, 7*time.Millisecond)
}

// A write that was already in flight when the leader died can finish right
// after t0, so "first write after the kill" counts only writes that started
// after it. The longest gap is between completed writes, from the last one
// before t0 on.
func TestAfterKill(t *testing.T) {
	base := time.Unix(1000, 0)
	at := func(ms int) time.Time { return base.Add(time.Duration(ms) * time.Millisecond) }
	writes := []write{
		{at(0), at(5)}, {at(5), at(10)},
		{at(22), at(27)}, // started before the kill at 25, finished just after
		{at(27), at(450)}, {at(450), at(455)},
	}
	first, gap := afterKill(writes, at(25))
	tu.Eq(t, first, 425*time.Millisecond) // started at 27, done at 450
	tu.Eq(t, gap, 423*time.Millisecond)   // 27 to 450
}

// The usage text puts flags after the arguments (set PATH DATA -v N), so
// parse has to accept them anywhere, not only before the first argument.
func TestFlagsAfterArguments(t *testing.T) {
	for _, args := range [][]string{
		{"/config", "x", "-v", "3"},
		{"-v", "3", "/config", "x"},
		{"/config", "-v", "3", "x"},
	} {
		fs := flag.NewFlagSet("set", flag.ContinueOnError)
		v := fs.Int("v", -1, "")
		rest, err := parse(fs, args, 2, 2)
		tu.NoErr(t, err)
		tu.Eq(t, rest, []string{"/config", "x"})
		tu.Eq(t, *v, 3)
	}
	// After "--" everything is an argument, so data may start with a dash.
	fs := flag.NewFlagSet("set", flag.ContinueOnError)
	fs.Int("v", -1, "")
	rest, err := parse(fs, []string{"/n", "--", "-5", "-6"}, 3, 3)
	tu.NoErr(t, err)
	tu.Eq(t, rest, []string{"/n", "-5", "-6"})
}
