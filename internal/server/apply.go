package server

import (
	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
)

// applyLoop is the only goroutine that changes the state machine. It takes
// committed entries in log order, applies them, wakes the request waiting
// for each one and handles the session side effects.
func (s *Server) applyLoop() {
	defer s.wg.Done()
	ch := s.cons.ApplyCh()
	for {
		select {
		case <-s.ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			s.applyOne(msg)
		}
	}
}

func (s *Server) applyOne(msg raft.ApplyMsg) {
	var cmd *proto.Command
	if len(msg.Data) > 0 {
		c, err := proto.DecodeCommand(msg.Data)
		if err != nil {
			// Every replica sees the same bytes, so they all skip it the
			// same way; logging is all we can do.
			s.logger.Error("undecodable log entry, applying as no-op", "index", msg.Index, "err", err)
		} else {
			cmd = c
		}
	}
	res := s.fsm.Apply(msg.Index, cmd)
	if cmd == nil {
		return
	}

	switch cmd.Type {
	case proto.CmdCreateSession:
		if res.Err == proto.OK {
			s.tracker.sessionCreated(res.SessionID)
		}
	case proto.CmdCloseSession:
		// The session is gone on every server now (G8). If its client is
		// connected here and didn't ask for this, tell it and hang up.
		if c := s.tracker.sessionClosed(cmd.SessionID); c != nil && !c.clientClosing.Load() {
			c.Notify(proto.WatchEvent{Type: proto.EventSessionExpired, Zxid: int64(msg.Index)})
			c.closeGracefully()
		}
	}
	s.complete(cmd.PID, res)
}
