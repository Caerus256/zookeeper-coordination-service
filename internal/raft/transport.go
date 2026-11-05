package raft

import "context"

// Transport sends RPCs to other nodes. The server uses net/rpc over TCP; the
// tests use an in-memory network that can drop and delay messages.
type Transport interface {
	RequestVote(ctx context.Context, to int, a *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, to int, a *AppendEntriesArgs) (*AppendEntriesReply, error)
}

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     int
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry // empty for a heartbeat
	LeaderCommit uint64
}

type AppendEntriesReply struct {
	Term    uint64
	Success bool
	// On a mismatch these let the leader skip back a whole term at a time
	// instead of one entry per round trip.
	ConflictIndex uint64
	ConflictTerm  uint64
}
