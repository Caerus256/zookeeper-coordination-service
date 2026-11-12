package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
	"github.com/Caerus256/zookeeper-coordination-service/internal/state"
)

// errNotReady means the write couldn't be put through the log right now:
// no leader, the leader is unreachable, or the entry didn't get applied in
// time. The client retries with the same seq, which the duplicate table
// makes safe (G2).
var errNotReady = errors.New("server: not ready")

// errCode maps an internal error to what goes on the wire.
func errCode(err error) proto.ErrCode {
	switch {
	case err == nil:
		return proto.OK
	default:
		return proto.ErrNotReady
	}
}

// propose puts cmd through the log and waits for this server to apply it.
// The result comes from our own apply loop, which is fine because applying
// is deterministic. Waiters are keyed by ProposalID, not log index, so a
// leader change that overwrites an index can't hand us someone else's
// result (design note 1).
func (s *Server) propose(ctx context.Context, cmd *proto.Command) (state.Result, error) {
	pid := proto.ProposalID{Server: int32(s.cfg.ID), Boot: s.bootNonce, N: s.pidN.Add(1)}
	cmd.PID = pid
	ch := make(chan state.Result, 1)
	s.addWaiter(pid, ch)
	defer s.removeWaiter(pid)

	st := s.cons.Status()
	if st.Role == raft.Leader {
		cmd.TimeMs = time.Now().UnixMilli()
		data, err := proto.EncodeCommand(cmd)
		if err != nil {
			return state.Result{}, fmt.Errorf("server: encoding command: %w", err)
		}
		_, term, err := s.cons.Propose(data)
		if err != nil {
			return state.Result{}, errNotReady
		}
		st.Term = term
	} else {
		if err := s.forward(ctx, st.LeaderID, cmd); err != nil {
			return state.Result{}, errNotReady
		}
	}

	// If the term moves on, the leader we gave the entry to has lost its
	// job, and the entry may have died with it. We stop waiting then rather
	// than sitting out the whole ProposeTimeout. Giving up early is safe:
	// if the entry did survive, the client's retry has the same seq and
	// gets the first result back.
	timer := time.NewTimer(s.cfg.ProposeTimeout)
	defer timer.Stop()
	poll := time.NewTicker(termPoll)
	defer poll.Stop()
	for {
		select {
		case res := <-ch:
			return res, nil
		case <-poll.C:
			if s.cons.Status().Term != st.Term {
				// One last look, in case it was applied just now.
				select {
				case res := <-ch:
					return res, nil
				default:
					return state.Result{}, errNotReady
				}
			}
		case <-timer.C:
			return state.Result{}, errNotReady
		case <-ctx.Done():
			return state.Result{}, errNotReady
		case <-s.ctx.Done():
			return state.Result{}, errNotReady
		}
	}
}

// termPoll is how often a waiting write checks whether the term changed.
const termPoll = 20 * time.Millisecond

// forward sends a command to the leader. Only the leader stamps TimeMs.
func (s *Server) forward(ctx context.Context, leader int, cmd *proto.Command) error {
	if leader == 0 || s.peerCli == nil {
		return errNotReady
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.ProposeTimeout)
	defer cancel()
	var reply ForwardReply
	if err := s.peerCli.call(ctx, leader, "Peer.Forward", &ForwardArgs{Cmd: *cmd}, &reply); err != nil {
		return err
	}
	if reply.NotLeader {
		return errNotReady
	}
	return nil
}

func (s *Server) addWaiter(pid proto.ProposalID, ch chan state.Result) {
	s.waitMu.Lock()
	s.waiters[pid] = ch
	s.waitMu.Unlock()
}

func (s *Server) removeWaiter(pid proto.ProposalID) {
	s.waitMu.Lock()
	delete(s.waiters, pid)
	s.waitMu.Unlock()
}

// complete hands an applied command's result to whoever proposed it here.
// Entries proposed by other servers, or before our last restart, have no
// waiter and are ignored.
func (s *Server) complete(pid proto.ProposalID, res state.Result) {
	s.waitMu.Lock()
	ch := s.waiters[pid]
	s.waitMu.Unlock()
	if ch != nil {
		ch <- res
	}
}
