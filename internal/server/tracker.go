package server

import (
	"context"
	"sync"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
)

// tracker is the part of session handling that isn't replicated: when each
// session was last heard from. Every server records touches from its own
// clients and forwards them to the leader, and only the leader decides
// that a session has expired, by proposing CloseSession (G8, D5).
type tracker struct {
	s  *Server
	mu sync.Mutex
	// localTouch: sessions our own clients touched since the last tick.
	localTouch map[int64]time.Time
	// lastSeen: the leader's view of every session. Meaningless elsewhere.
	lastSeen map[int64]time.Time
	// expiring: sessions we've proposed CloseSession for, and when.
	expiring map[int64]time.Time
	// conns: the connection each session is attached to on this server.
	conns     map[int64]*conn
	wasLeader bool
}

func newTracker(s *Server) *tracker {
	return &tracker{
		s:          s,
		localTouch: map[int64]time.Time{},
		lastSeen:   map[int64]time.Time{},
		expiring:   map[int64]time.Time{},
		conns:      map[int64]*conn{},
	}
}

// touch records that a client of this server was heard from.
func (t *tracker) touch(id int64) {
	t.mu.Lock()
	t.localTouch[id] = time.Now()
	t.mu.Unlock()
}

// touchedRemote records touches forwarded by another server (leader only).
func (t *tracker) touchedRemote(ids []int64) {
	now := time.Now()
	t.mu.Lock()
	for _, id := range ids {
		t.lastSeen[id] = now
	}
	t.mu.Unlock()
}

// attach binds a session to a connection. A session has one connection at
// a time, so an older one is closed.
func (t *tracker) attach(id int64, c *conn) {
	t.mu.Lock()
	old := t.conns[id]
	t.conns[id] = c
	t.localTouch[id] = time.Now()
	t.mu.Unlock()
	if old != nil && old != c {
		old.close()
	}
}

// detach forgets a connection, if it's still the one for its session.
func (t *tracker) detach(c *conn) {
	id := c.sessionID.Load()
	if id == 0 {
		return
	}
	t.mu.Lock()
	if t.conns[id] == c {
		delete(t.conns, id)
	}
	t.mu.Unlock()
}

// sessionCreated gives a brand new session a full timeout.
func (t *tracker) sessionCreated(id int64) {
	now := time.Now()
	t.mu.Lock()
	t.lastSeen[id] = now
	t.localTouch[id] = now
	t.mu.Unlock()
}

// sessionClosed forgets a session and returns its connection, if any.
func (t *tracker) sessionClosed(id int64) *conn {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.lastSeen, id)
	delete(t.localTouch, id)
	delete(t.expiring, id)
	c := t.conns[id]
	delete(t.conns, id)
	return c
}

func (t *tracker) loop() {
	defer t.s.wg.Done()
	touch := time.NewTicker(t.s.cfg.TouchInterval)
	expiry := time.NewTicker(t.s.cfg.ExpiryTick)
	defer touch.Stop()
	defer expiry.Stop()
	for {
		select {
		case <-t.s.ctx.Done():
			return
		case <-touch.C:
			t.onTouchTick()
		case <-expiry.C:
			t.onExpiryTick()
		}
	}
}

// takeLocal hands out the touches since the last tick.
func (t *tracker) takeLocal() map[int64]time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := t.localTouch
	t.localTouch = map[int64]time.Time{}
	return out
}

// mergeLocal folds this server's own touches into the leader's table.
func (t *tracker) mergeLocal() {
	touched := t.takeLocal()
	t.mu.Lock()
	for id, at := range touched {
		if at.After(t.lastSeen[id]) {
			t.lastSeen[id] = at
		}
	}
	t.mu.Unlock()
}

// onTouchTick moves local touches to wherever they're needed: into our own
// table if we lead, or over the wire to the leader.
func (t *tracker) onTouchTick() {
	st := t.s.cons.Status()
	if st.Role == raft.Leader {
		t.mergeLocal()
		return
	}
	if st.LeaderID == 0 || t.s.peerCli == nil {
		return
	}
	touched := t.takeLocal()
	if len(touched) == 0 {
		return
	}
	ids := make([]int64, 0, len(touched))
	for id := range touched {
		ids = append(ids, id)
	}
	ctx, cancel := context.WithTimeout(t.s.ctx, t.s.cfg.TouchInterval)
	defer cancel()
	if err := t.s.peerCli.call(ctx, st.LeaderID, "Peer.Touch", &TouchArgs{IDs: ids}, &TouchReply{}); err != nil {
		// Keep them for the next tick rather than let sessions expire
		// because of one lost RPC.
		t.mu.Lock()
		for id, at := range touched {
			if at.After(t.localTouch[id]) {
				t.localTouch[id] = at
			}
		}
		t.mu.Unlock()
	}
}

// onExpiryTick is the leader's job: propose CloseSession for every session
// that's been quiet for longer than its timeout. A new leader first gives
// everyone a fresh timeout, since the old leader's table died with it
// (G8, design note 6).
func (t *tracker) onExpiryTick() {
	st := t.s.cons.Status()
	if st.Role != raft.Leader {
		t.mu.Lock()
		t.wasLeader = false
		t.mu.Unlock()
		return
	}
	now := time.Now()
	sessions := t.s.fsm.Sessions()

	t.mu.Lock()
	if !t.wasLeader {
		t.wasLeader = true
		t.lastSeen = map[int64]time.Time{}
		t.expiring = map[int64]time.Time{}
		for _, si := range sessions {
			t.lastSeen[si.ID] = now
		}
	}
	t.mu.Unlock()
	t.mergeLocal()
	if !st.QuorumActive {
		return
	}

	var expired []int64
	t.mu.Lock()
	for _, si := range sessions {
		seen, ok := t.lastSeen[si.ID]
		if !ok {
			t.lastSeen[si.ID] = now
			continue
		}
		if now.Sub(seen) <= time.Duration(si.TimeoutMs)*time.Millisecond {
			continue
		}
		if at, pending := t.expiring[si.ID]; pending && now.Sub(at) < t.s.cfg.ProposeTimeout {
			continue
		}
		t.expiring[si.ID] = now
		expired = append(expired, si.ID)
	}
	t.mu.Unlock()

	for _, id := range expired {
		t.s.wg.Add(1)
		go func() {
			defer t.s.wg.Done()
			t.s.logger.Info("session expired", "session", id)
			cmd := &proto.Command{Type: proto.CmdCloseSession, SessionID: id}
			if _, err := t.s.propose(t.s.ctx, cmd); err != nil {
				t.s.logger.Warn("expiry proposal failed, will retry", "session", id, "err", err)
			}
		}()
	}
}
