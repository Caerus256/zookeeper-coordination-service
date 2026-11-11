package raft

import (
	"context"
	"errors"
	"testing"
	"time"

	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// deadTransport can't reach anyone. It's enough for tests that call the RPC
// handlers directly.
type deadTransport struct{}

func (deadTransport) RequestVote(context.Context, int, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errSimUnreachable
}
func (deadTransport) AppendEntries(context.Context, int, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errSimUnreachable
}

func testConfig(id int, peers []int, st Storage) Config {
	return Config{
		ID: id, Peers: peers, Transport: deadTransport{}, Storage: st,
		HeartbeatInterval: simHeartbeat, ElectionTimeoutMin: simElectionMin, ElectionTimeoutMax: simElectionMax,
		Logger: testLogger(),
	}
}

func newTestNode(t *testing.T, id int, peers []int, st Storage) *Node {
	t.Helper()
	n, err := New(testConfig(id, peers, st))
	tu.NoErr(t, err)
	t.Cleanup(n.Stop)
	return n
}

func TestNewRejectsBadConfig(t *testing.T) {
	good := testConfig(1, []int{1, 2, 3}, NewMemStorage())
	_, err := New(good)
	tu.NoErr(t, err)

	bad := map[string]func(*Config){
		"no transport":    func(c *Config) { c.Transport = nil },
		"no storage":      func(c *Config) { c.Storage = nil },
		"self not a peer": func(c *Config) { c.Peers = []int{2, 3} },
		"duplicate peer":  func(c *Config) { c.Peers = []int{1, 2, 2} },
		"id zero":         func(c *Config) { c.ID, c.Peers = 0, []int{0, 1} },
		"min above max":   func(c *Config) { c.ElectionTimeoutMin = time.Second },
		"no heartbeat":    func(c *Config) { c.HeartbeatInterval = 0 },
	}
	for name, change := range bad {
		cfg := good
		change(&cfg)
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: New accepted the config", name)
		}
	}
}

func TestRoleString(t *testing.T) {
	tu.Eq(t, Follower.String(), "follower")
	tu.Eq(t, Candidate.String(), "candidate")
	tu.Eq(t, Leader.String(), "leader")
}

// The vote has to be on disk before we answer. Otherwise a node that
// crashes and restarts could vote twice in one term and elect two leaders.
func TestVotePersistsAcrossRestart(t *testing.T) {
	st := NewMemStorage()
	n := newTestNode(t, 1, []int{1, 2, 3}, st)
	var r RequestVoteReply
	n.HandleRequestVote(&RequestVoteArgs{Term: 5, CandidateID: 2}, &r)
	tu.Eq(t, r.VoteGranted, true)
	n.Stop()

	restarted := newTestNode(t, 1, []int{1, 2, 3}, st)
	r = RequestVoteReply{}
	restarted.HandleRequestVote(&RequestVoteArgs{Term: 5, CandidateID: 3}, &r)
	tu.Eq(t, r.VoteGranted, false)
	tu.Eq(t, r.Term, uint64(5))

	// asking again for the same candidate is fine (the first reply may have been lost)
	r = RequestVoteReply{}
	restarted.HandleRequestVote(&RequestVoteArgs{Term: 5, CandidateID: 2}, &r)
	tu.Eq(t, r.VoteGranted, true)
}

// Raft paper 5.4.1: a candidate with an older log can't get our vote.
func TestVoteRefusedForStaleLog(t *testing.T) {
	st := NewMemStorage()
	tu.NoErr(t, st.Append([]Entry{{Index: 1, Term: 2}, {Index: 2, Term: 3}}))
	tu.NoErr(t, st.SaveHardState(HardState{Term: 3}))
	n := newTestNode(t, 1, []int{1, 2, 3}, st)

	vote := func(a RequestVoteArgs) bool {
		var r RequestVoteReply
		n.HandleRequestVote(&a, &r)
		return r.VoteGranted
	}
	tu.Eq(t, vote(RequestVoteArgs{Term: 4, CandidateID: 2, LastLogIndex: 5, LastLogTerm: 2}), false) // older last term
	tu.Eq(t, vote(RequestVoteArgs{Term: 5, CandidateID: 2, LastLogIndex: 1, LastLogTerm: 3}), false) // same term, shorter
	tu.Eq(t, vote(RequestVoteArgs{Term: 6, CandidateID: 2, LastLogIndex: 2, LastLogTerm: 3}), true)  // as up to date
}

func TestStaleRequestsRejected(t *testing.T) {
	st := NewMemStorage()
	tu.NoErr(t, st.SaveHardState(HardState{Term: 5}))
	n := newTestNode(t, 1, []int{1, 2, 3}, st)

	var vr RequestVoteReply
	n.HandleRequestVote(&RequestVoteArgs{Term: 4, CandidateID: 2}, &vr)
	tu.Eq(t, vr, RequestVoteReply{Term: 5, VoteGranted: false})

	var ar AppendEntriesReply
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: 2}, &ar)
	tu.Eq(t, ar.Success, false)
	tu.Eq(t, ar.Term, uint64(5))
	tu.Eq(t, n.Status().LeaderID, 0)
}

func TestHigherTermMakesUsFollow(t *testing.T) {
	n := newTestNode(t, 1, []int{1, 2, 3}, NewMemStorage())
	var ar AppendEntriesReply
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 7, LeaderID: 3, LeaderCommit: 4}, &ar)
	tu.Eq(t, ar, AppendEntriesReply{Term: 7, Success: true})

	st := n.Status()
	tu.Eq(t, st.Term, uint64(7))
	tu.Eq(t, st.Role, Follower)
	tu.Eq(t, st.LeaderID, 3)
	tu.Eq(t, st.LeaderCommit, uint64(4))
}

func TestProposeOnlyOnLeader(t *testing.T) {
	// A single-node cluster elects itself.
	solo := newTestNode(t, 1, []int{1}, NewMemStorage())
	solo.Start()
	tu.Eventually(t, 2*time.Second, func() bool { return solo.Status().Role == Leader }, "single node never became leader")

	before := solo.Status()
	index, term, err := solo.Propose([]byte("x"))
	tu.NoErr(t, err)
	tu.Eq(t, index, before.LastIndex+1) // after the leader's no-op
	tu.Eq(t, term, before.Term)
	tu.Eventually(t, time.Second, func() bool { return solo.Status().CommitIndex >= index },
		"a one-node cluster should commit straight away")

	follower := newTestNode(t, 1, []int{1, 2, 3}, NewMemStorage())
	_, _, err = follower.Propose([]byte("x"))
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Propose on a follower returned %v, want ErrNotLeader", err)
	}
}

func TestMemStorage(t *testing.T) {
	st := NewMemStorage()
	tu.NoErr(t, st.SaveHardState(HardState{Term: 3, VotedFor: 2}))
	tu.NoErr(t, st.Append([]Entry{{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 1}, {Index: 3, Term: 2}}))
	tu.NoErr(t, st.TruncateFrom(2))
	tu.NoErr(t, st.Append([]Entry{{Index: 2, Term: 3, Data: []byte("b")}}))

	hs, entries, err := st.LoadState()
	tu.NoErr(t, err)
	tu.Eq(t, hs, HardState{Term: 3, VotedFor: 2})
	tu.Eq(t, entries, []Entry{{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 3, Data: []byte("b")}})

	// What LoadState returns is a copy, so changing it doesn't change storage.
	entries[0].Data[0] = 'z'
	_, again, _ := st.LoadState()
	tu.Eq(t, string(again[0].Data), "a")
}
