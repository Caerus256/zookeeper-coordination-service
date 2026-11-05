package state

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func newFSM() *FSM { return NewFSM(NewWatchManager()) }

// openSession applies a CreateSession at index and returns the new session id.
func openSession(f *FSM, index uint64) int64 {
	return f.Apply(index, &proto.Command{Type: proto.CmdCreateSession, TimeoutMs: 5000}).SessionID
}

func createCmd(sid, seq int64, path string, mode proto.CreateMode) *proto.Command {
	return &proto.Command{Type: proto.CmdCreate, SessionID: sid, Seq: seq, Path: path, Mode: mode}
}

func setCmd(sid, seq int64, path, data string, version int32) *proto.Command {
	return &proto.Command{Type: proto.CmdSetData, SessionID: sid, Seq: seq, Path: path, Data: []byte(data), Version: version}
}

func deleteCmd(sid, seq int64, path string, version int32) *proto.Command {
	return &proto.Command{Type: proto.CmdDelete, SessionID: sid, Seq: seq, Path: path, Version: version}
}

func closeCmd(sid int64) *proto.Command {
	return &proto.Command{Type: proto.CmdCloseSession, SessionID: sid}
}

func exists(f *FSM, path string) bool {
	_, ok := f.Exists(path, nil)
	return ok
}

func TestCreateSessionIDIsIndex(t *testing.T) {
	f := newFSM()
	r := f.Apply(5, &proto.Command{Type: proto.CmdCreateSession, TimeoutMs: 5000})
	tu.Eq(t, r.Err, proto.OK)
	tu.Eq(t, r.SessionID, int64(5))
	tu.Eq(t, f.HasSession(5), true)

	f.Apply(9, &proto.Command{Type: proto.CmdCreateSession, TimeoutMs: 2000})
	tu.Eq(t, f.Sessions(), []SessionInfo{{ID: 5, TimeoutMs: 5000}, {ID: 9, TimeoutMs: 2000}})
}

func TestEphemeralNeedsLiveSession(t *testing.T) {
	f := newFSM()
	r := f.Apply(1, createCmd(99, 1, "/e", proto.ModeEphemeral))
	tu.Eq(t, r.Err, proto.ErrSessionExpired)
	tu.Eq(t, exists(f, "/e"), false)
}

func TestCloseSessionDeletesEphemerals(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	f.Apply(2, createCmd(sid, 1, "/a", proto.ModePersistent))
	f.Apply(3, createCmd(sid, 2, "/a/e2", proto.ModeEphemeral))
	f.Apply(4, createCmd(sid, 3, "/a/e1", proto.ModeEphemeral))

	child, d1, d2 := &recorder{}, &recorder{}, &recorder{}
	f.Children("/a", child)
	f.Get("/a/e1", d1)
	f.Get("/a/e2", d2)
	before, _ := f.Exists("/a", nil)

	r := f.Apply(9, closeCmd(sid))
	tu.Eq(t, r.SessionID, sid)

	tu.Eq(t, exists(f, "/a/e1"), false)
	tu.Eq(t, exists(f, "/a/e2"), false)
	tu.Eq(t, exists(f, "/a"), true) // persistent nodes stay
	after, _ := f.Exists("/a", nil)
	tu.Eq(t, after.Pzxid, int64(9))
	tu.Eq(t, after.Cversion, before.Cversion+2)
	tu.Eq(t, f.HasSession(sid), false)

	// the child watch is one-shot, so only the first deletion reaches it
	tu.Eq(t, child.got(), []proto.WatchEvent{{Type: proto.EventNodeChildrenChanged, Path: "/a", Zxid: 9}})
	tu.Eq(t, d1.got(), []proto.WatchEvent{{Type: proto.EventNodeDeleted, Path: "/a/e1", Zxid: 9}})
	tu.Eq(t, d2.got(), []proto.WatchEvent{{Type: proto.EventNodeDeleted, Path: "/a/e2", Zxid: 9}})
}

func TestDuplicateSeqReturnsCachedResult(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	f.Apply(2, createCmd(sid, 1, "/q", proto.ModePersistent))

	cmd := createCmd(sid, 2, "/q/n-", proto.ModeSequential)
	first := f.Apply(3, cmd)
	tu.Eq(t, first.Err, proto.OK)
	tu.Eq(t, first.Path, "/q/n-0000000000")
	digest := f.Digest()

	// the same request arriving again, e.g. a client retry after failover
	again := f.Apply(4, cmd)
	tu.Eq(t, again, first)
	names, _, _ := f.Children("/q", nil)
	tu.Eq(t, len(names), 1)
	tu.Eq(t, f.Digest(), digest)
}

func TestDuplicateOfFailedWrite(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	f.Apply(2, createCmd(sid, 1, "/a", proto.ModePersistent))

	r := f.Apply(3, setCmd(sid, 2, "/a", "x", 5))
	tu.Eq(t, r.Err, proto.ErrBadVersion)

	// Same seq with a version that would now succeed: it must not run again.
	r = f.Apply(4, setCmd(sid, 2, "/a", "x", 0))
	tu.Eq(t, r.Err, proto.ErrBadVersion)
	_, st, _ := f.Get("/a", nil)
	tu.Eq(t, st.Version, int32(0))
}

func TestSeqZeroIsNotDeduplicated(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	tu.Eq(t, f.Apply(2, createCmd(sid, 0, "/x", proto.ModePersistent)).Err, proto.OK)
	tu.Eq(t, f.Apply(3, createCmd(sid, 0, "/y", proto.ModePersistent)).Err, proto.OK)
	tu.Eq(t, exists(f, "/x") && exists(f, "/y"), true)
}

func TestWriteAfterCloseFails(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	f.Apply(2, createCmd(sid, 1, "/a", proto.ModePersistent))
	f.Apply(3, closeCmd(sid))

	r := f.Apply(4, setCmd(sid, 2, "/a", "late", -1))
	tu.Eq(t, r.Err, proto.ErrSessionExpired)
	data, _, _ := f.Get("/a", nil)
	tu.Eq(t, len(data), 0)
}

// Another session deletes our ephemeral and a third party recreates the
// path as a normal node. Closing our session must leave that node alone.
func TestCloseSessionSkipsNodesDeletedByOthers(t *testing.T) {
	f := newFSM()
	owner, other := openSession(f, 1), openSession(f, 2)
	f.Apply(3, createCmd(owner, 1, "/e", proto.ModeEphemeral))
	tu.Eq(t, f.Apply(4, deleteCmd(other, 1, "/e", -1)).Err, proto.OK)
	tu.Eq(t, f.Apply(5, createCmd(other, 2, "/e", proto.ModePersistent)).Err, proto.OK)

	f.Apply(6, closeCmd(owner))
	tu.Eq(t, exists(f, "/e"), true)
}

func TestNoopAndSync(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	f.Apply(2, createCmd(sid, 1, "/a", proto.ModePersistent))
	digest := f.Digest()

	f.Apply(10, nil) // Raft no-op
	f.Apply(11, &proto.Command{Type: proto.CmdSync, SessionID: sid})
	tu.Eq(t, f.LastApplied(), uint64(11))
	tu.Eq(t, f.Digest(), digest)
}

func TestLeaderTimestampUsed(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	cmd := createCmd(sid, 1, "/a", proto.ModePersistent)
	cmd.TimeMs = 1234
	r := f.Apply(2, cmd)
	tu.Eq(t, r.Stat.Ctime, int64(1234))
	tu.Eq(t, r.Stat.Mtime, int64(1234))
	tu.Eq(t, r.Stat.Czxid, int64(2)) // zxid is the log index
}

func TestSetWatchesRules(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	f.Apply(2, createCmd(sid, 1, "/d", proto.ModePersistent))
	f.Apply(3, createCmd(sid, 2, "/c", proto.ModePersistent))
	f.Apply(4, createCmd(sid, 3, "/c/x", proto.ModePersistent)) // /c pzxid = 4
	f.Apply(5, setCmd(sid, 4, "/d", "v", -1))                   // /d mzxid = 5

	types := func(r *recorder) []proto.EventType {
		var out []proto.EventType
		for _, ev := range r.got() {
			out = append(out, ev.Type)
		}
		return out
	}
	set := func(sw proto.SetWatches) *recorder {
		r := &recorder{}
		f.SetWatches(&sw, r)
		return r
	}

	// Things that changed while the client was away fire straight away.
	tu.Eq(t, types(set(proto.SetWatches{RelZxid: 5, Data: []string{"/gone"}})), []proto.EventType{proto.EventNodeDeleted})
	tu.Eq(t, types(set(proto.SetWatches{RelZxid: 4, Data: []string{"/d"}})), []proto.EventType{proto.EventNodeDataChanged})
	tu.Eq(t, types(set(proto.SetWatches{RelZxid: 5, Exist: []string{"/d"}})), []proto.EventType{proto.EventNodeCreated})
	tu.Eq(t, types(set(proto.SetWatches{RelZxid: 5, Child: []string{"/gone"}})), []proto.EventType{proto.EventNodeDeleted})
	tu.Eq(t, types(set(proto.SetWatches{RelZxid: 3, Child: []string{"/c"}})), []proto.EventType{proto.EventNodeChildrenChanged})

	// Things that didn't change get registered and fire on the next change.
	data := set(proto.SetWatches{RelZxid: 5, Data: []string{"/d"}})
	exist := set(proto.SetWatches{RelZxid: 5, Exist: []string{"/new"}})
	child := set(proto.SetWatches{RelZxid: 5, Child: []string{"/c"}})
	tu.Eq(t, len(data.got())+len(exist.got())+len(child.got()), 0)

	f.Apply(6, setCmd(sid, 5, "/d", "w", -1))
	f.Apply(7, createCmd(sid, 6, "/new", proto.ModePersistent))
	f.Apply(8, createCmd(sid, 7, "/c/y", proto.ModePersistent))
	tu.Eq(t, types(data), []proto.EventType{proto.EventNodeDataChanged})
	tu.Eq(t, types(exist), []proto.EventType{proto.EventNodeCreated})
	tu.Eq(t, types(child), []proto.EventType{proto.EventNodeChildrenChanged})
}

// Two replicas fed the same commands must give the same results and end up
// with the same state. A hidden clock read or random choice would break it.
func TestDeterminism(t *testing.T) {
	a, b := newFSM(), newFSM()
	rng := rand.New(rand.NewPCG(1, 2))
	var sessions []int64
	seqs := map[int64]int64{}
	paths := []string{"/p", "/p/a", "/p/b", "/q", "/q/n-", "/r"}

	for i := uint64(1); i <= 2000; i++ {
		cmd := &proto.Command{TimeMs: int64(rng.IntN(1_000_000))}
		switch n := rng.IntN(100); {
		case n < 5 || len(sessions) == 0:
			cmd.Type, cmd.TimeoutMs = proto.CmdCreateSession, 5000
		case n < 9:
			k := rng.IntN(len(sessions))
			cmd.Type, cmd.SessionID = proto.CmdCloseSession, sessions[k]
			sessions = append(sessions[:k], sessions[k+1:]...)
		default:
			sid := sessions[rng.IntN(len(sessions))]
			seqs[sid]++
			cmd.SessionID, cmd.Seq, cmd.Path = sid, seqs[sid], paths[rng.IntN(len(paths))]
			switch m := rng.IntN(10); {
			case m < 5:
				cmd.Type, cmd.Mode = proto.CmdCreate, proto.CreateMode(rng.IntN(4))
			case m < 8:
				cmd.Type, cmd.Data, cmd.Version = proto.CmdSetData, []byte(fmt.Sprint(i)), int32(rng.IntN(3))-1
			default:
				cmd.Type, cmd.Version = proto.CmdDelete, -1
			}
		}
		ra, rb := a.Apply(i, cmd), b.Apply(i, cmd)
		if ra != rb {
			t.Fatalf("index %d: replicas disagree: %+v vs %+v", i, ra, rb)
		}
		if cmd.Type == proto.CmdCreateSession {
			sessions = append(sessions, ra.SessionID)
		}
	}
	tu.Eq(t, a.Digest(), b.Digest())
	tu.Eq(t, a.LastApplied(), uint64(2000))
}

// RF-1: a read that sets a watch races a write to the same node. The reader
// must either see the new version or get the event; seeing neither means the
// write slipped in between the read and the watch registration.
func TestNoLostWatchUnderConcurrentWrites(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	f.Apply(2, createCmd(sid, 1, "/a", proto.ModePersistent))

	for round := range 1000 {
		w := &recorder{}
		var seen int32
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, st, _ := f.Get("/a", w)
			seen = st.Version
		}()
		go func() {
			defer wg.Done()
			f.Apply(uint64(round+3), setCmd(sid, int64(round+2), "/a", "v", -1))
		}()
		wg.Wait()

		_, final, _ := f.Get("/a", nil)
		if seen != final.Version && len(w.got()) == 0 {
			t.Fatalf("round %d: read version %d, final %d, and no watch event", round, seen, final.Version)
		}
	}
}

// The random version above rarely hits the gap, so this one aims a write
// straight at it. If Get let go of the lock before registering the watch,
// the write would land in between and the event would be lost.
func TestWriteCannotLandBetweenReadAndWatch(t *testing.T) {
	f := newFSM()
	sid := openSession(f, 1)
	f.Apply(2, createCmd(sid, 1, "/a", proto.ModePersistent))

	applied := make(chan struct{})
	testHookAfterRead = func() {
		testHookAfterRead = nil // only the first Get
		go func() {
			f.Apply(3, setCmd(sid, 2, "/a", "v", -1))
			close(applied)
		}()
		// With correct locking the write is stuck until Get returns.
		select {
		case <-applied:
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Cleanup(func() { testHookAfterRead = nil })

	w := &recorder{}
	_, seen, _ := f.Get("/a", w)
	<-applied
	_, final, _ := f.Get("/a", nil)
	if seen.Version != final.Version && len(w.got()) == 0 {
		t.Fatalf("write landed between the read (version %d) and the watch registration: no event", seen.Version)
	}
}
