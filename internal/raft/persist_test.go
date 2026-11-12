package raft

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// Everything crashes at once, then comes back from its files. Committed
// entries must survive and get applied again exactly as before (the apply
// checker compares them with what was applied the first time).
func TestPersistRestartAll(t *testing.T) {
	c := newSimClusterOnDisk(t, 3, true)
	var first uint64
	for i := range 10 {
		index := c.One(cmd("p%d", i), 3)
		if i == 0 {
			first = index
		}
	}
	for id := 1; id <= 3; id++ {
		c.Crash(id)
	}
	for id := 1; id <= 3; id++ {
		c.Restart(id)
	}
	c.One(cmd("after"), 3)
	n, data := c.NCommitted(first)
	tu.Eq(t, n, 3)
	tu.Eq(t, string(data), "p0")
}

// The leader takes an entry and crashes before it commits. Whatever the
// others decide, everyone has to end up agreeing.
func TestPersistLeaderCrash(t *testing.T) {
	c := newSimClusterOnDisk(t, 3, true)
	c.One(cmd("a"), 3)

	leader := c.CheckOneLeader()
	c.node(leader).Propose(cmd("maybe"))
	c.Crash(leader)
	c.One(cmd("b"), 2)

	c.Restart(leader)
	c.One(cmd("c"), 3)
}

// Restarting a follower many times in a row, each time from its file, must
// not lose its vote or its log.
func TestPersistFollowerRestarts(t *testing.T) {
	c := newSimClusterOnDisk(t, 3, true)
	for i := range 5 {
		c.One(cmd("r%d", i), 3)
		leader := c.CheckOneLeader()
		follower := leader%3 + 1
		c.Restart(follower)
	}
	c.One(cmd("end"), 3)
}

// Figure 8 in the Raft paper: leaders keep changing on a network that drops,
// delays and reorders messages, while nodes crash and restart from disk.
// An entry from an old term must never be committed and then overwritten,
// which the apply checker would catch.
func TestFigure8Unreliable(t *testing.T) {
	const servers = 5
	c := newSimClusterOnDisk(t, servers, false)
	c.net.SetLongReordering(true)
	c.One(cmd("start"), 1)

	up := map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true}
	for round := range figure8Rounds {
		for _, node := range c.connected() {
			node.Propose(cmd("f%d", round))
		}

		pause := time.Duration(rand.IntN(13)) * time.Millisecond
		if rand.IntN(20) == 0 {
			pause = time.Duration(rand.IntN(200)) * time.Millisecond
		}
		time.Sleep(pause)

		// Take a leader out, by crashing it or cutting it off.
		if rand.IntN(2) == 0 {
			for id, node := range c.connected() {
				if node.Status().Role == Leader {
					if rand.IntN(2) == 0 {
						c.Crash(id)
					} else {
						c.Disconnect(id)
					}
					up[id] = false
					break
				}
			}
		}
		// Keep at least three nodes working, or nothing can commit.
		for countUp(up) < 3 {
			id := rand.IntN(servers) + 1
			if up[id] {
				continue
			}
			if c.node(id) == nil {
				c.Restart(id)
			}
			c.Connect(id)
			up[id] = true
		}
	}

	for id := 1; id <= servers; id++ {
		if c.node(id) == nil {
			c.Restart(id)
		}
		c.Connect(id)
	}
	c.net.SetLongReordering(false)
	c.One(cmd("end"), servers)
}

func countUp(up map[int]bool) int {
	n := 0
	for _, ok := range up {
		if ok {
			n++
		}
	}
	return n
}

// Clients keep proposing while nodes crash, restart and drop off the
// network. When it all calms down every node must agree on everything that
// was committed, and something must have been committed along the way.
func TestChurn(t *testing.T) {
	const servers = 5
	c := newSimClusterOnDisk(t, servers, false)

	var stop atomic.Bool
	var wg sync.WaitGroup
	for client := range 3 {
		wg.Go(func() {
			for i := 0; !stop.Load(); i++ {
				for _, node := range c.connected() {
					node.Propose(cmd("c%d-%d", client, i))
				}
				time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
			}
		})
	}

	// At most two nodes are broken (crashed or cut off) at a time, so three of
	// the five can still make progress between elections. With no limit, most
	// nodes end up broken and nothing can commit at all.
	broken := map[int]bool{}
	for end := time.Now().Add(churnFor); time.Now().Before(end); {
		id := rand.IntN(servers) + 1
		switch {
		case broken[id]:
			if c.node(id) == nil {
				c.Restart(id)
			}
			c.Connect(id)
			delete(broken, id)
		case len(broken) < 2:
			if rand.IntN(2) == 0 {
				c.Crash(id)
			} else {
				c.Disconnect(id)
			}
			broken[id] = true
		}
		time.Sleep(time.Duration(rand.IntN(100)) * time.Millisecond)
	}
	stop.Store(true)
	wg.Wait()

	c.net.SetReliable(true)
	for id := 1; id <= servers; id++ {
		if c.node(id) == nil {
			c.Restart(id)
		}
		c.Connect(id)
	}
	last := c.One(cmd("end"), servers)
	if last < 5 {
		t.Fatalf("only reached index %d: almost nothing was committed during the churn", last)
	}
}

// How long the stress tests run. make stress runs them 50 times.
const (
	figure8Rounds = 1000
	churnFor      = 5 * time.Second
)
