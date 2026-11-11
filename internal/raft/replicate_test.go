package raft

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func cmd(format string, args ...any) []byte { return fmt.Appendf(nil, format, args...) }

func TestBasicAgree(t *testing.T) {
	c := newSimCluster(t, 3, true)
	var prev uint64
	for i := range 3 {
		index := c.One(cmd("cmd %d", i), 3)
		if index <= prev {
			t.Fatalf("command %d went to index %d, after index %d", i, index, prev)
		}
		prev = index
	}
	// The apply checker in simCluster has already compared every node's
	// entries, leader no-ops included, as they were applied.
}

func TestFollowerFailure(t *testing.T) {
	c := newSimCluster(t, 3, true)
	c.One(cmd("a"), 3)

	leader := c.CheckOneLeader()
	c.Disconnect(leader%3 + 1)
	c.One(cmd("b"), 2) // two of three is still a majority
	c.One(cmd("c"), 2)

	// Cut off the last follower too: nothing can commit now.
	leader = c.CheckOneLeader()
	for id := 1; id <= 3; id++ {
		if id != leader {
			c.Disconnect(id)
		}
	}
	index, _, err := c.node(leader).Propose(cmd("d"))
	tu.NoErr(t, err)
	time.Sleep(2 * simElectionMax)
	n, _ := c.NCommitted(index)
	tu.Eq(t, n, 0)
}

func TestLeaderFailure(t *testing.T) {
	c := newSimCluster(t, 3, true)
	c.One(cmd("a"), 3)

	old := c.CheckOneLeader()
	c.Disconnect(old)
	// The cut-off leader still takes this, but can never commit it.
	_, _, err := c.node(old).Propose(cmd("lost"))
	tu.NoErr(t, err)

	c.One(cmd("b"), 2)
	c.Connect(old)
	c.One(cmd("c"), 3)
	if c.everApplied(cmd("lost")) {
		t.Fatal("an entry the old leader never committed was applied")
	}
}

func TestRejoin(t *testing.T) {
	c := newSimCluster(t, 3, true)
	c.One(cmd("101"), 3)

	// The leader is cut off and takes some entries it can't commit.
	l1 := c.CheckOneLeader()
	c.Disconnect(l1)
	for _, s := range []string{"102", "103", "104"} {
		c.node(l1).Propose(cmd("%s", s))
	}

	// The others elect a leader and commit something else.
	c.One(cmd("103b"), 2)

	// That leader goes away and the old one comes back.
	l2 := c.CheckOneLeader()
	c.Disconnect(l2)
	c.Connect(l1)
	c.One(cmd("104b"), 2)

	c.Connect(l2)
	c.One(cmd("105"), 3)
	for _, s := range []string{"102", "103", "104"} {
		if c.everApplied(cmd("%s", s)) {
			t.Fatalf("the old leader's uncommitted %q was applied", s)
		}
	}
}

// A follower that's far behind and has a lot of wrong entries must catch
// up quickly, which needs the leader to skip back a term at a time.
func TestBackup(t *testing.T) {
	c := newSimCluster(t, 5, true)
	c.One(cmd("start"), 5)

	// The leader and one follower get cut off together and pile up entries
	// that will never commit.
	l1 := c.CheckOneLeader()
	partner := l1%5 + 1
	others := []int{}
	for id := 1; id <= 5; id++ {
		if id != l1 && id != partner {
			others = append(others, id)
			c.Disconnect(id)
		}
	}
	for i := range 50 {
		c.node(l1).Propose(cmd("lost1 %d", i))
	}
	time.Sleep(simElectionMax / 2)

	// The other three take over and commit 50 entries.
	c.Disconnect(l1)
	c.Disconnect(partner)
	for _, id := range others {
		c.Connect(id)
	}
	for i := range 50 {
		c.One(cmd("good1 %d", i), 3)
	}

	// Their leader gets cut off with one more follower gone, and also piles up
	// entries that won't commit.
	l2 := c.CheckOneLeader()
	gone := others[0]
	if gone == l2 {
		gone = others[1]
	}
	c.Disconnect(gone)
	for i := range 50 {
		c.node(l2).Propose(cmd("lost2 %d", i))
	}
	time.Sleep(simElectionMax / 2)

	// The first leader, its partner and the follower that left come back.
	for id := 1; id <= 5; id++ {
		c.Disconnect(id)
	}
	c.Connect(l1)
	c.Connect(partner)
	c.Connect(gone)
	for i := range 50 {
		c.One(cmd("good2 %d", i), 3)
	}

	for id := 1; id <= 5; id++ {
		c.Connect(id)
	}
	c.One(cmd("end"), 5)
}

func TestConcurrentProposals(t *testing.T) {
	c := newSimCluster(t, 3, true)
	c.One(cmd("start"), 3)
	leader := c.node(c.CheckOneLeader())

	var mu sync.Mutex
	indices := map[uint64]string{}
	var wg sync.WaitGroup
	for g := range 5 {
		wg.Go(func() {
			for i := range 10 {
				data := fmt.Sprintf("g%d-%d", g, i)
				index, _, err := leader.Propose([]byte(data))
				if err != nil {
					t.Errorf("Propose(%s): %v", data, err)
					return
				}
				mu.Lock()
				indices[index] = data
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	tu.Eq(t, len(indices), 50) // 50 different indices

	for index, data := range indices {
		tu.Eventually(t, 3*time.Second, func() bool {
			n, d := c.NCommitted(index)
			return n == 3 && string(d) == data
		}, fmt.Sprintf("%s at index %d never committed on all 3 nodes", data, index))
	}
}

// Committing 10 entries one after another shouldn't take a flood of RPCs.
func TestRPCCount(t *testing.T) {
	c := newSimCluster(t, 3, true)
	c.One(cmd("warm up"), 3)

	before := c.net.AppendCount()
	for i := range 10 {
		c.One(cmd("cmd %d", i), 3)
	}
	used := c.net.AppendCount() - before
	if limit := int64(3 * (10 + 1) * (3 - 1)); used > limit {
		t.Fatalf("10 commits took %d AppendEntries, limit %d", used, limit)
	}
}

// Raft paper 5.4.2: a leader must not commit an entry from an earlier term
// just because a majority has it. It commits one of its own entries, and
// the older ones come along with it.
func TestNoCommitByCountForOldTerm(t *testing.T) {
	st := NewMemStorage()
	tu.NoErr(t, st.Append([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2, Data: []byte("x")}}))
	tu.NoErr(t, st.SaveHardState(HardState{Term: 3, VotedFor: 1}))
	n := newTestNode(t, 1, []int{1, 2, 3}, st)

	n.mu.Lock()
	defer n.mu.Unlock()
	n.role = Leader
	n.matchIndex = map[int]uint64{2: 2, 3: 0} // node 2 has index 2 (term 2)
	n.maybeCommitLocked()
	tu.Eq(t, n.commitIndex, uint64(0))

	n.log.append(Entry{Index: 3, Term: 3}) // our no-op for term 3
	n.matchIndex[2] = 3
	n.maybeCommitLocked()
	tu.Eq(t, n.commitIndex, uint64(3))
}

func followerWithLog(t *testing.T, terms ...uint64) *Node {
	t.Helper()
	st := NewMemStorage()
	for i, term := range terms {
		tu.NoErr(t, st.Append([]Entry{{Index: uint64(i + 1), Term: term, Data: cmd("e%d", i+1)}}))
	}
	tu.NoErr(t, st.SaveHardState(HardState{Term: terms[len(terms)-1]}))
	return newTestNode(t, 2, []int{1, 2, 3}, st)
}

func logTerms(n *Node) []uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []uint64
	for _, e := range n.log.entries[1:] {
		out = append(out, e.Term)
	}
	return out
}

// A delayed or duplicated AppendEntries that matches what we have must not
// cut off entries that came after it.
func TestAppendTruncatesOnlyOnConflict(t *testing.T) {
	n := followerWithLog(t, 1, 1, 1)
	var r AppendEntriesReply
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: 1, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Index: 2, Term: 1, Data: cmd("e2")}}}, &r)
	tu.Eq(t, r.Success, true)
	tu.Eq(t, logTerms(n), []uint64{1, 1, 1})

	r = AppendEntriesReply{}
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: 1, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Index: 2, Term: 2}}}, &r)
	tu.Eq(t, r.Success, true)
	tu.Eq(t, logTerms(n), []uint64{1, 2})
}

func TestAppendConflictHints(t *testing.T) {
	n := followerWithLog(t, 1, 2, 2)
	var r AppendEntriesReply
	// We have term 2 at index 3, the leader has term 3 there: point it at the
	// first index of our term 2.
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: 1, PrevLogIndex: 3, PrevLogTerm: 3}, &r)
	tu.Eq(t, r, AppendEntriesReply{Term: 3, Success: false, ConflictIndex: 2, ConflictTerm: 2})

	// Our log is too short: tell the leader where it ends.
	r = AppendEntriesReply{}
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: 1, PrevLogIndex: 7, PrevLogTerm: 3}, &r)
	tu.Eq(t, r, AppendEntriesReply{Term: 3, Success: false, ConflictIndex: 4, ConflictTerm: 0})
}

// A follower can only commit entries it has checked against the leader's
// log, even if the leader's commit index is further along.
func TestFollowerCommitCappedByNewEntries(t *testing.T) {
	n := followerWithLog(t, 1, 1, 1, 1, 1)
	var r AppendEntriesReply
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: 1, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 10}, &r)
	tu.Eq(t, r.Success, true)
	tu.Eq(t, n.Status().CommitIndex, uint64(2))
}

func TestUnreliableAgree(t *testing.T) {
	c := newSimCluster(t, 5, false)
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() { c.One(cmd("u%d", i), 1) })
		if i%5 == 0 {
			time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
		}
	}
	wg.Wait()
	c.One(cmd("end"), 5)
}
