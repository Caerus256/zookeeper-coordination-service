package state

import (
	"maps"
	"slices"
)

// session is the replicated part of a client session. When the client was
// last heard from is not in here; that only lives in the leader's memory.
type session struct {
	id         int64
	timeoutMs  int32
	lastSeq    int64  // highest write seq applied for this session
	lastResult Result // its result, handed back to retries
	ephemerals map[string]struct{}
}

// SessionInfo is what the leader needs to track expiry.
type SessionInfo struct {
	ID        int64
	TimeoutMs int32
}

// The session id is the log index of the CreateSession entry, so it's
// unique and every replica picks the same one.
func (f *FSM) createSession(id int64, timeoutMs int32) Result {
	f.sessions[id] = &session{id: id, timeoutMs: timeoutMs, ephemerals: map[string]struct{}{}}
	return Result{SessionID: id}
}

// closeSession ends a session and deletes its ephemeral nodes. They go in
// sorted order so every replica fires the watch events in the same order.
// Closing a session that's already gone does nothing.
func (f *FSM) closeSession(id, zxid int64) Result {
	s := f.sessions[id]
	if s == nil {
		return Result{}
	}
	for _, p := range slices.Sorted(maps.Keys(s.ephemerals)) {
		f.delete(zxid, p, -1)
	}
	delete(f.sessions, id)
	return Result{SessionID: id}
}

// HasSession reports whether a session is still open.
func (f *FSM) HasSession(id int64) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	_, ok := f.sessions[id]
	return ok
}

// Sessions lists the open sessions, sorted by id.
func (f *FSM) Sessions() []SessionInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]SessionInfo, 0, len(f.sessions))
	for _, id := range slices.Sorted(maps.Keys(f.sessions)) {
		out = append(out, SessionInfo{ID: id, TimeoutMs: f.sessions[id].timeoutMs})
	}
	return out
}
