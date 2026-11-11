package server

import (
	"sync"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
)

// servingState backs the serving rule:
//
//	serving = caughtUp && ((leader && quorumActive) || (follower && heard from the leader within ElectionMax))
//
// caughtUp is a latch. Raft doesn't persist the commit index, so a restarted
// server only learns how far the log was committed when it hears from the
// leader, and until it has applied up to there it would serve an empty
// tree (RF-5, design note 3). Once set it never resets; G4's handshake
// check covers everything after that.
type servingState struct {
	mu              sync.Mutex
	caughtUp        bool
	notServingSince time.Time
}

// isServing says whether this server may answer clients right now.
func (s *Server) isServing() bool {
	st := s.cons.Status()
	applied := s.fsm.LastApplied()

	s.serve.mu.Lock()
	if !s.serve.caughtUp {
		switch st.Role {
		case raft.Leader:
			// A leader with an empty log has nothing to catch up on. One
			// with entries waits until its first commit of the term has
			// been applied, because before that CommitIndex is meaningless.
			if (st.CommitIndex == 0 && st.LastIndex == 0) || (st.CommitIndex > 0 && applied >= st.CommitIndex) {
				s.serve.caughtUp = true
			}
		default:
			if !st.LastLeaderContact.IsZero() && applied >= st.LeaderCommit {
				s.serve.caughtUp = true
			}
		}
	}
	caughtUp := s.serve.caughtUp
	s.serve.mu.Unlock()
	if !caughtUp {
		return false
	}

	switch st.Role {
	case raft.Leader:
		return st.QuorumActive
	case raft.Follower:
		return time.Since(st.LastLeaderContact) <= s.cfg.ElectionMax
	}
	return false
}

// servingLoop watches the serving rule. A server that hasn't been able to
// serve for a whole ElectionMax drops its clients, so they move to a server
// that can, instead of reading state that may be stale (G5, RF-5).
func (s *Server) servingLoop() {
	defer s.wg.Done()
	t := time.NewTicker(s.cfg.Heartbeat)
	defer t.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case now := <-t.C:
			if s.isServing() {
				s.serve.mu.Lock()
				s.serve.notServingSince = time.Time{}
				s.serve.mu.Unlock()
				continue
			}
			s.serve.mu.Lock()
			if s.serve.notServingSince.IsZero() {
				s.serve.notServingSince = now
			}
			stale := now.Sub(s.serve.notServingSince) > s.cfg.ElectionMax
			s.serve.mu.Unlock()
			if !stale {
				continue
			}
			var dropped int
			for _, c := range s.snapshotConns() {
				if !c.admin {
					c.close()
					dropped++
				}
			}
			if dropped > 0 {
				s.logger.Warn("not serving, dropped client connections", "count", dropped)
			}
		}
	}
}
