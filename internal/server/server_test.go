package server

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func TestCRUDOverWire(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), 5000)
	if c.SessionID == 0 {
		t.Fatal("no session id")
	}

	tu.Eq(t, c.mustCreate("/a", []byte("x"), proto.ModePersistent), "/a")

	got := c.get("/a", false)
	tu.Eq(t, got.Err, proto.OK)
	tu.Eq(t, string(got.Data), "x")
	tu.Eq(t, got.Stat.Version, int32(0))
	if got.Zxid <= 0 {
		t.Fatalf("response zxid %d, want > 0", got.Zxid)
	}

	set := c.set("/a", []byte("y"), 0)
	tu.Eq(t, set.Err, proto.OK)
	tu.Eq(t, set.Stat.Version, int32(1))

	ls := c.children("/", false)
	tu.Eq(t, ls.Err, proto.OK)
	tu.Eq(t, ls.Children, []string{"a"})

	tu.Eq(t, c.del("/a", 1).Err, proto.OK)

	ex := c.exists("/a", false)
	tu.Eq(t, ex.Err, proto.OK)
	tu.Eq(t, ex.Exists, false)

	// Error codes come through unchanged.
	tu.Eq(t, c.get("/a", false).Err, proto.ErrNoNode)
	tu.Eq(t, c.create("/a/b", nil, proto.ModePersistent).Err, proto.ErrNoNode)
	tu.Eq(t, c.create("bad", nil, proto.ModePersistent).Err, proto.ErrBadArguments)
}

func TestFIFOPerConnection(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), 5000)

	// Send both without waiting. The get is queued behind the create.
	x1 := c.send(proto.Request{Op: proto.OpCreate, Seq: c.nextSeq(), Path: "/a", Data: []byte("v")})
	x2 := c.send(proto.Request{Op: proto.OpGetData, Path: "/a"})
	tu.Eq(t, c.recvResp(x1).Err, proto.OK)
	r2 := c.recvResp(x2)
	tu.Eq(t, r2.Err, proto.OK)
	tu.Eq(t, string(r2.Data), "v")
}

func TestWatchEventPrecedesNewData(t *testing.T) {
	s := startServer(t, nil)
	a := newSession(t, s.ClientAddr(), 5000)
	b := newSession(t, s.ClientAddr(), 5000)

	b.mustCreate("/a", []byte("old"), proto.ModePersistent)
	tu.Eq(t, a.get("/a", true).Stat.Version, int32(0))

	tu.Eq(t, b.set("/a", []byte("new"), 0).Stat.Version, int32(1))

	// Whatever A reads next, the event comes first on A's stream (G7).
	a.send(proto.Request{Op: proto.OpGetData, Path: "/a"})
	f, err := a.recvFrame(5 * time.Second)
	tu.NoErr(t, err)
	if f.Event == nil {
		t.Fatalf("first frame was a response (version %d), want the watch event", f.Resp.Stat.Version)
	}
	tu.Eq(t, f.Event.Type, proto.EventNodeDataChanged)
	tu.Eq(t, f.Event.Path, "/a")
	evZxid := f.Event.Zxid
	f, err = a.recvFrame(5 * time.Second)
	tu.NoErr(t, err)
	if f.Resp == nil {
		t.Fatal("second frame was not the response")
	}
	tu.Eq(t, f.Resp.Stat.Version, int32(1))
	if f.Resp.Zxid < evZxid {
		t.Fatalf("response zxid %d behind event zxid %d", f.Resp.Zxid, evZxid)
	}
}

func TestDuplicateSeqOverWire(t *testing.T) {
	s := startServer(t, nil)
	newSession(t, s.ClientAddr(), 5000).mustCreate("/q", nil, proto.ModePersistent)
	c := newSession(t, s.ClientAddr(), 5000)

	req := proto.Request{Op: proto.OpCreate, Seq: 1, Path: "/q/n-", Mode: proto.ModeSequential}
	r1 := c.call(req)
	r2 := c.call(req)
	tu.Eq(t, r1.Err, proto.OK)
	tu.Eq(t, r1.Path, "/q/n-0000000000")
	tu.Eq(t, r2.Err, proto.OK)
	tu.Eq(t, r2.Path, "/q/n-0000000000")
	tu.Eq(t, c.children("/q", false).Children, []string{"n-0000000000"})
}

// RF-2: a client that stops reading must not hold up the apply loop.
func TestSlowConsumerDoesNotStallApply(t *testing.T) {
	var stalled atomic.Int64 // session id whose writer is stuck, 0 for none
	s := startServer(t, func(cfg *Config) {
		cfg.Hooks = &TestHooks{StallWriter: func(id int64) bool { return id != 0 && id == stalled.Load() }}
	})
	slow := newSession(t, s.ClientAddr(), 5000)
	fast := newSession(t, s.ClientAddr(), 5000)

	const n = 2000
	fast.mustCreate("/w", nil, proto.ModePersistent)
	for i := range n {
		fast.mustCreate(fmt.Sprintf("/w/%d", i), nil, proto.ModePersistent)
	}
	for i := range n {
		tu.Eq(t, slow.get(fmt.Sprintf("/w/%d", i), true).Err, proto.OK)
	}
	tu.Eq(t, s.wm.Count(), n)

	// Now the slow client's socket "sticks", and every set fires an event
	// at it. The queue (1024) overflows, the server drops it, and the fast
	// client never notices.
	stalled.Store(slow.SessionID)
	start := time.Now()
	for i := range n {
		tu.Eq(t, fast.set(fmt.Sprintf("/w/%d", i), []byte("x"), -1).Err, proto.OK)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("2000 sets took %v with a stuck watcher", d)
	}
	slow.expectEOF(5 * time.Second)
	tu.Eventually(t, 2*time.Second, func() bool { return s.wm.Count() == 0 }, "slow client's watches removed")
}

func TestServerInfoAdmin(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), 5000)
	c.mustCreate("/a", nil, proto.ModePersistent)

	admin := dialRaw(t, s.ClientAddr())
	tu.Eq(t, admin.connect(proto.ConnectRequest{Admin: true}).Err, proto.OK)
	info := admin.info()
	tu.Eq(t, info.Role, "leader")
	tu.Eq(t, info.Serving, true)
	tu.Eq(t, info.ID, 1)
	tu.Eq(t, info.Sessions, 1)
	if info.LastApplied < 1 {
		t.Fatalf("LastApplied %d, want >= 1", info.LastApplied)
	}
	// Admin connections can't do anything else.
	tu.Eq(t, admin.call(proto.Request{Op: proto.OpGetData, Path: "/a"}).Err, proto.ErrBadArguments)
}

func TestDevLogOrder(t *testing.T) {
	d := NewDevLog()
	defer d.Stop()
	for i := 1; i <= 300; i++ {
		idx, _, err := d.Propose([]byte{byte(i)})
		tu.NoErr(t, err)
		tu.Eq(t, idx, uint64(i))
	}
	for i := 1; i <= 300; i++ {
		msg := <-d.ApplyCh()
		tu.Eq(t, msg.Index, uint64(i))
		tu.Eq(t, msg.Data, []byte{byte(i)})
	}
	tu.Eq(t, d.Status().CommitIndex, uint64(300))
}
