package raft

import (
	"math/rand/v2"
	"runtime"
	"testing"
	"time"

	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func TestInitialElection3(t *testing.T) {
	c := newSimCluster(t, 3, true)
	c.CheckOneLeader()
	term := c.CheckTerms()
	if term < 1 {
		t.Fatalf("term is %d after an election", term)
	}

	// With nothing failing, nobody should start another election.
	time.Sleep(2 * simElectionMax)
	tu.Eq(t, c.CheckTerms(), term)
	c.CheckOneLeader()
}

func TestReElection(t *testing.T) {
	c := newSimCluster(t, 3, true)
	first := c.CheckOneLeader()

	// The other two elect a new leader.
	c.Disconnect(first)
	c.CheckOneLeader()

	// The old leader coming back must not leave two leaders around.
	c.Connect(first)
	leader := c.CheckOneLeader()

	// With only one node left connected there can't be a leader.
	other := leader%3 + 1
	c.Disconnect(leader)
	c.Disconnect(other)
	time.Sleep(2 * simElectionMax)
	c.CheckNoLeader()

	// A majority again, so a leader again.
	c.Connect(other)
	c.CheckOneLeader()
	c.Connect(leader)
	c.CheckOneLeader()
}

func TestManyElections5(t *testing.T) {
	c := newSimCluster(t, 5, true)
	c.CheckOneLeader()
	for range 10 {
		ids := rand.Perm(5)[:2]
		a, b := ids[0]+1, ids[1]+1
		c.Disconnect(a)
		c.Disconnect(b)
		c.CheckOneLeader() // three nodes are still a majority
		c.Connect(a)
		c.Connect(b)
	}
	c.CheckOneLeader()
	// The background monitor fails the test if any term had two leaders.
}

func TestLeaderStepsDownWithoutQuorum(t *testing.T) {
	c := newSimCluster(t, 3, true)
	leader := c.CheckOneLeader()
	node := c.node(leader)

	c.Disconnect(leader)
	tu.Eventually(t, time.Second, func() bool {
		st := node.Status()
		return st.Role != Leader && !st.QuorumActive
	}, "the cut-off leader never stepped down")
}

// Stop has to wait for everything the nodes started, including RPCs still
// in flight, or a long test run slowly fills up with leaked goroutines.
func TestStopLeavesNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	c := newSimCluster(t, 3, false)
	c.CheckOneLeader()
	c.shutdown()
	tu.Eventually(t, time.Second, func() bool { return runtime.NumGoroutine() <= before+2 },
		"goroutines are still running after every node was stopped")
}

func TestEvenSplit4(t *testing.T) {
	c := newSimCluster(t, 4, true)
	c.CheckOneLeader()

	// Two against two: neither side has the 3 votes a majority of 4 needs.
	c.Partition([]int{1, 2}, []int{3, 4})
	time.Sleep(2*simElectionMax + 200*time.Millisecond)
	c.CheckNoLeader()

	c.Heal()
	c.CheckOneLeader()
}
