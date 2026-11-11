package raft

import (
	"context"
	"time"
)

// startElectionLocked makes us a candidate for the next term and asks
// everyone for a vote (Raft paper 5.2).
func (n *Node) startElectionLocked(now time.Time) {
	n.term++
	n.role = Candidate
	n.votedFor = n.cfg.ID
	n.leaderID = 0
	n.persistLocked()
	n.resetElectionTimerLocked(now) // if this election goes nowhere, try again later
	n.logger.Info("starting an election", "term", n.term)

	term := n.term
	votes := 1 // our own
	if votes >= n.majority() {
		n.becomeLeaderLocked() // a one-node cluster
		return
	}
	args := RequestVoteArgs{
		Term: term, CandidateID: n.cfg.ID,
		LastLogIndex: n.log.lastIndex(), LastLogTerm: n.log.lastTerm(),
	}
	for _, p := range n.others {
		n.goRPCLocked(func(ctx context.Context) {
			reply, err := n.cfg.Transport.RequestVote(ctx, p, &args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.term {
				n.becomeFollowerLocked(reply.Term) // Raft paper 5.1
				return
			}
			// Ignore late votes from an election we're no longer running.
			if n.role != Candidate || n.term != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes >= n.majority() {
				n.becomeLeaderLocked()
			}
		})
	}
}

func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.cfg.ID
	now := time.Now()
	// Give every peer a full timeout before CheckQuorum can count it as gone.
	n.lastAck = make(map[int]time.Time, len(n.others))
	for _, p := range n.others {
		n.lastAck[p] = now
	}
	n.quorumActive = true

	n.nextIndex = make(map[int]uint64, len(n.others))
	n.matchIndex = make(map[int]uint64, len(n.others))
	n.lastSent = make(map[int]time.Time, len(n.others))
	for _, p := range n.others {
		n.nextIndex[p] = n.log.lastIndex() + 1
	}
	// A no-op from our own term lets us commit everything earlier leaders
	// left behind (Raft paper 5.4.2 and 8), and Sync relies on it.
	noop := Entry{Index: n.log.lastIndex() + 1, Term: n.term}
	n.mustStorage(n.cfg.Storage.Append([]Entry{noop}))
	n.log.append(noop)

	n.logger.Info("became leader", "term", n.term)
	n.startReplicatorsLocked(n.term)
	n.wakeAllLocked() // tell everyone straight away
	n.maybeCommitLocked()
}

// HandleRequestVote answers a candidate.
func (n *Node) HandleRequestVote(a *RequestVoteArgs, r *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		r.Term = n.term
		return
	}
	if a.Term > n.term {
		n.becomeFollowerLocked(a.Term) // Raft paper 5.1
	}
	r.Term = n.term
	if a.Term < n.term {
		return
	}

	// Raft paper 5.4.1: only vote for a candidate whose log is at least as
	// up to date as ours, so a leader always has every committed entry.
	upToDate := a.LastLogTerm > n.log.lastTerm() ||
		(a.LastLogTerm == n.log.lastTerm() && a.LastLogIndex >= n.log.lastIndex())
	if (n.votedFor == 0 || n.votedFor == a.CandidateID) && upToDate {
		n.votedFor = a.CandidateID
		n.persistLocked() // the vote has to be on disk before we answer
		n.resetElectionTimerLocked(time.Now())
		r.VoteGranted = true
	}
}
