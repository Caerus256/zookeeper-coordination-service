package state

import (
	"encoding/binary"
	"hash/fnv"
	"maps"
	"slices"
	"sync"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// FSM is the replicated state machine. Every server applies the same log
// entries in the same order, so every server ends up with the same FSM.
// Nothing in here may read the clock or depend on map order.
type FSM struct {
	mu          sync.RWMutex
	tree        *Tree
	watches     *WatchManager
	sessions    map[int64]*session
	lastApplied uint64
}

// Result is what applying one command produced. The server that proposed the
// command sends it back to the client.
type Result struct {
	Err       proto.ErrCode
	Path      string // created path (sequential nodes get a suffix)
	Stat      proto.Stat
	SessionID int64 // set by CreateSession and CloseSession
}

// testHookAfterRead runs inside Get, between the read and the watch
// registration. A test uses it to try to land a write right at that point.
var testHookAfterRead func()

func NewFSM(wm *WatchManager) *FSM {
	return &FSM{tree: NewTree(), watches: wm, sessions: map[int64]*session{}}
}

// Apply runs one committed log entry. A nil cmd is a Raft no-op. Watches fire
// while we still hold the lock, so no reader can see the new state without
// its watch having fired first.
func (f *FSM) Apply(index uint64, cmd *proto.Command) Result {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastApplied = index
	if cmd == nil {
		return Result{}
	}

	zxid := int64(index)
	switch cmd.Type {
	case proto.CmdCreateSession:
		return f.createSession(zxid, cmd.TimeoutMs)
	case proto.CmdCloseSession:
		return f.closeSession(cmd.SessionID, zxid)
	case proto.CmdSync:
		return Result{}
	case proto.CmdCreate, proto.CmdDelete, proto.CmdSetData:
		return f.applyWrite(zxid, cmd)
	}
	return Result{Err: proto.ErrBadArguments}
}

func (f *FSM) applyWrite(zxid int64, cmd *proto.Command) Result {
	s := f.sessions[cmd.SessionID]
	if s == nil {
		return Result{Err: proto.ErrSessionExpired}
	}
	// A seq we've already applied is a retry, so we hand back the first
	// answer instead of running it again. Seq 0 means "no sequence number".
	if cmd.Seq > 0 && cmd.Seq <= s.lastSeq {
		return s.lastResult
	}

	var res Result
	switch cmd.Type {
	case proto.CmdCreate:
		res = f.create(s, zxid, cmd)
	case proto.CmdDelete:
		res = f.delete(zxid, cmd.Path, cmd.Version)
	case proto.CmdSetData:
		res = f.setData(zxid, cmd)
	}
	if cmd.Seq > 0 {
		s.lastSeq, s.lastResult = cmd.Seq, res
	}
	return res
}

func (f *FSM) create(s *session, zxid int64, cmd *proto.Command) Result {
	path, code := f.tree.Create(cmd.Path, cmd.Data, cmd.Mode, s.id, zxid, cmd.TimeMs)
	if code != proto.OK {
		return Result{Err: code}
	}
	if cmd.Mode.Ephemeral() {
		s.ephemerals[path] = struct{}{}
	}
	st, _ := f.tree.Stat(path)
	parent, _ := proto.Split(path)
	f.watches.Trigger(path, proto.EventNodeCreated, zxid)
	f.watches.Trigger(parent, proto.EventNodeChildrenChanged, zxid)
	return Result{Path: path, Stat: st}
}

func (f *FSM) delete(zxid int64, path string, version int32) Result {
	st, _ := f.tree.Stat(path)
	if code := f.tree.Delete(path, version, zxid); code != proto.OK {
		return Result{Err: code}
	}
	// Any session may delete someone else's ephemeral node, so tell the
	// owner it no longer has it.
	if owner := f.sessions[st.EphemeralOwner]; owner != nil {
		delete(owner.ephemerals, path)
	}
	parent, _ := proto.Split(path)
	f.watches.Trigger(path, proto.EventNodeDeleted, zxid)
	f.watches.Trigger(parent, proto.EventNodeChildrenChanged, zxid)
	return Result{}
}

func (f *FSM) setData(zxid int64, cmd *proto.Command) Result {
	st, code := f.tree.SetData(cmd.Path, cmd.Data, cmd.Version, zxid, cmd.TimeMs)
	if code != proto.OK {
		return Result{Err: code}
	}
	f.watches.Trigger(cmd.Path, proto.EventNodeDataChanged, zxid)
	return Result{Stat: st}
}

// Get reads a node and, if w is set, leaves a data watch on it. The watch is
// registered under the same lock as the read, so a write can't fall in
// between. Callers must not modify the returned data.
func (f *FSM) Get(path string, w Watcher) ([]byte, proto.Stat, proto.ErrCode) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	data, st, code := f.tree.Get(path)
	if testHookAfterRead != nil {
		testHookAfterRead()
	}
	if code == proto.OK && w != nil {
		f.watches.Add(path, KindData, w)
	}
	return data, st, code
}

// Exists checks a node and, if w is set, watches it. Unlike Get, the watch is
// set even when the node is missing, so the client hears when it's created.
func (f *FSM) Exists(path string, w Watcher) (proto.Stat, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	st, ok := f.tree.Stat(path)
	if w != nil && proto.ValidatePath(path) == proto.OK {
		f.watches.Add(path, KindData, w)
	}
	return st, ok
}

// Children lists a node's children and, if w is set, leaves a child watch.
func (f *FSM) Children(path string, w Watcher) ([]string, proto.Stat, proto.ErrCode) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	names, st, code := f.tree.Children(path)
	if code == proto.OK && w != nil {
		f.watches.Add(path, KindChild, w)
	}
	return names, st, code
}

// SetWatches puts back the watches a client had before it reconnected.
// RelZxid is the last zxid the client saw: anything that changed after it
// fires straight away, and the rest is registered again.
func (f *FSM) SetWatches(sw *proto.SetWatches, w Watcher) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	zxid := int64(f.lastApplied)
	fire := func(path string, ev proto.EventType) {
		w.Notify(proto.WatchEvent{Type: ev, Path: path, Zxid: zxid})
	}

	for _, p := range sw.Data {
		st, ok := f.tree.Stat(p)
		switch {
		case !ok:
			fire(p, proto.EventNodeDeleted)
		case st.Mzxid > sw.RelZxid:
			fire(p, proto.EventNodeDataChanged)
		default:
			f.watches.Add(p, KindData, w)
		}
	}
	for _, p := range sw.Exist {
		if _, ok := f.tree.Stat(p); ok {
			fire(p, proto.EventNodeCreated)
		} else {
			f.watches.Add(p, KindData, w)
		}
	}
	for _, p := range sw.Child {
		st, ok := f.tree.Stat(p)
		switch {
		case !ok:
			fire(p, proto.EventNodeDeleted)
		case st.Pzxid > sw.RelZxid:
			fire(p, proto.EventNodeChildrenChanged)
		default:
			f.watches.Add(p, KindChild, w)
		}
	}
}

// LastApplied is the index of the last log entry applied.
func (f *FSM) LastApplied() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.lastApplied
}

// Digest hashes the tree, the sessions and the duplicate-detection state.
// lastApplied is left out on purpose so that no-ops don't change it.
func (f *FSM) Digest() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	h := fnv.New64a()
	binary.Write(h, binary.BigEndian, f.tree.Digest())
	for _, id := range slices.Sorted(maps.Keys(f.sessions)) {
		s := f.sessions[id]
		for _, v := range []any{s.id, s.timeoutMs, s.lastSeq, s.lastResult.Err, s.lastResult.SessionID, s.lastResult.Stat} {
			binary.Write(h, binary.BigEndian, v)
		}
		writeString(h, s.lastResult.Path)
		for _, p := range slices.Sorted(maps.Keys(s.ephemerals)) {
			writeString(h, p)
		}
	}
	return h.Sum64()
}
