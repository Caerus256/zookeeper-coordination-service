package server

import (
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// handshakeWait bounds how long a connection may sit without sending its
// ConnectRequest.
const handshakeWait = 10 * time.Second

// testHookBeforeAttach runs when a resumed session has been found but its
// connection isn't attached yet. A test uses it to land an expiry there.
var testHookBeforeAttach func()

// handshake reads the ConnectRequest and answers it. It returns false if the
// connection should be dropped. New sessions go through the log; resumed
// ones must exist, and the server must have caught up with everything the
// client has already seen (G4).
func (c *conn) handshake() bool {
	s := c.s
	c.nc.SetReadDeadline(time.Now().Add(handshakeWait))
	req, err := proto.Recv[proto.ConnectRequest](c.codec)
	if err != nil {
		return false
	}
	c.nc.SetReadDeadline(time.Time{})

	reply := func(resp proto.ConnectResponse) bool {
		resp.ServerID = s.cfg.ID
		return c.codec.Send(&resp) == nil && resp.Err == proto.OK
	}

	if req.Admin {
		c.admin = true
		return reply(proto.ConnectResponse{})
	}
	if !s.isServing() {
		return reply(proto.ConnectResponse{Err: proto.ErrNotReady})
	}

	var sessionID int64
	var timeout time.Duration
	if req.SessionID == 0 {
		timeout = s.clampTimeout(time.Duration(req.TimeoutMs) * time.Millisecond)
		cmd := &proto.Command{Type: proto.CmdCreateSession, TimeoutMs: int32(timeout / time.Millisecond)}
		res, err := s.propose(s.ctx, cmd)
		if err != nil {
			return reply(proto.ConnectResponse{Err: errCode(err)})
		}
		if res.Err != proto.OK {
			return reply(proto.ConnectResponse{Err: res.Err})
		}
		sessionID = res.SessionID
	} else {
		// The session id is the index of its CreateSession, so a server that
		// hasn't applied that far can't know the session yet. It must say "not
		// ready" (try another server), not "expired", which is final (G4, G8).
		if !s.waitCaughtUp(max(req.LastZxid, req.SessionID)) {
			return reply(proto.ConnectResponse{Err: proto.ErrNotReady})
		}
		var ok bool
		if timeout, ok = s.sessionTimeout(req.SessionID); !ok {
			return reply(proto.ConnectResponse{Err: proto.ErrSessionExpired})
		}
		sessionID = req.SessionID
		if testHookBeforeAttach != nil {
			testHookBeforeAttach()
		}
	}

	c.sessionID.Store(sessionID)
	s.tracker.attach(sessionID, c)
	// The session may have been closed between the check above and attach.
	// Then the apply loop found no connection to tell, so we check again.
	// This catches it because the apply loop removes the session from the
	// FSM before it looks for the session's connection (G8).
	if req.SessionID != 0 && !s.fsm.HasSession(sessionID) {
		s.tracker.detach(c)
		return reply(proto.ConnectResponse{Err: proto.ErrSessionExpired})
	}
	return reply(proto.ConnectResponse{
		SessionID: sessionID,
		TimeoutMs: int32(timeout / time.Millisecond),
	})
}

// clampTimeout keeps a requested session timeout inside the configured range.
func (s *Server) clampTimeout(d time.Duration) time.Duration {
	return min(max(d, s.cfg.SessionTimeoutMin), s.cfg.SessionTimeoutMax)
}

// waitCaughtUp waits up to CatchUpWait for this server to apply at least
// zxid, so a reconnecting client never sees older state than it already
// has (G4).
func (s *Server) waitCaughtUp(zxid int64) bool {
	if zxid <= 0 {
		return true
	}
	deadline := time.Now().Add(s.cfg.CatchUpWait)
	for {
		if int64(s.fsm.LastApplied()) >= zxid {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		select {
		case <-time.After(5 * time.Millisecond):
		case <-s.ctx.Done():
			return false
		}
	}
}
