package server

import (
	"errors"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
)

// PeerService is what servers ask each other for besides Raft: followers
// forward writes to the leader and tell it which sessions are alive. It's
// exported because net/rpc needs exported types and methods.
type PeerService struct{ s *Server }

// ForwardArgs carries a command from a follower to the leader. The
// follower has already set its ProposalID; the leader stamps TimeMs.
type ForwardArgs struct{ Cmd proto.Command }

// ForwardReply says where the entry went, or that we aren't the leader
// (any more), in which case the follower returns ErrNotReady and the
// client retries.
type ForwardReply struct {
	Index, Term uint64
	NotLeader   bool
}

// TouchArgs lists sessions a follower's clients were heard from.
type TouchArgs struct{ IDs []int64 }

type TouchReply struct{}

func (p *PeerService) Forward(a *ForwardArgs, r *ForwardReply) error {
	st := p.s.cons.Status()
	if st.Role != raft.Leader {
		r.NotLeader = true
		return nil
	}
	cmd := a.Cmd
	cmd.TimeMs = time.Now().UnixMilli()
	data, err := proto.EncodeCommand(&cmd)
	if err != nil {
		return err
	}
	index, term, err := p.s.cons.Propose(data)
	if errors.Is(err, raft.ErrNotLeader) {
		r.NotLeader = true
		return nil
	}
	if err != nil {
		return err
	}
	r.Index, r.Term = index, term
	return nil
}

func (p *PeerService) Touch(a *TouchArgs, r *TouchReply) error {
	p.s.tracker.touchedRemote(a.IDs)
	return nil
}
