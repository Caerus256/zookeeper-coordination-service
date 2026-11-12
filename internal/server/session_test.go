package server

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

const testTimeoutMs = 2000 // SessionTimeoutMin, so sessions expire quickly

func TestTimeoutClamped(t *testing.T) {
	s := startServer(t, nil)
	tu.Eq(t, newSession(t, s.ClientAddr(), 100).TimeoutMs, int32(2000))
	tu.Eq(t, newSession(t, s.ClientAddr(), 10*60*1000).TimeoutMs, int32(60000))
	tu.Eq(t, newSession(t, s.ClientAddr(), 5000).TimeoutMs, int32(5000))
}

func TestSessionExpiresWithoutPings(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), testTimeoutMs)
	w := newSession(t, s.ClientAddr(), 60000)

	c.mustCreate("/e", nil, proto.ModeEphemeral)
	tu.Eq(t, w.exists("/e", true).Exists, true)
	t0 := time.Now()

	time.Sleep(time.Second)
	tu.Eq(t, w.exists("/e", false).Exists, true) // still inside the timeout

	tu.Eventually(t, 3*time.Second-time.Since(t0), func() bool {
		return !w.exists("/e", false).Exists
	}, "ephemeral removed after the session expired")
	ev, ok := w.waitEvent(time.Second)
	tu.Eq(t, ok, true)
	tu.Eq(t, ev.Type, proto.EventNodeDeleted)
	tu.Eq(t, ev.Path, "/e")
	tu.Eq(t, s.fsm.HasSession(c.SessionID), false)
}

func TestPingsKeepSessionAlive(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), testTimeoutMs)
	w := newSession(t, s.ClientAddr(), 60000)
	c.mustCreate("/e", nil, proto.ModeEphemeral)

	for range 10 {
		time.Sleep(600 * time.Millisecond)
		tu.Eq(t, c.ping().Err, proto.OK)
	}
	tu.Eq(t, w.exists("/e", false).Exists, true)
}

func TestCloseSessionDeletesEphemeralsNow(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), testTimeoutMs)
	w := newSession(t, s.ClientAddr(), 60000)
	c.mustCreate("/e", nil, proto.ModeEphemeral)

	tu.Eq(t, c.closeSession().Err, proto.OK)
	tu.Eventually(t, 200*time.Millisecond, func() bool { return !w.exists("/e", false).Exists }, "ephemeral gone")
	c.expectEOF(time.Second)
}

func TestExpiredSessionNotified(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), testTimeoutMs)
	c.mustCreate("/e", nil, proto.ModeEphemeral)

	// No pings: the first thing we hear is the expiry, then the server
	// hangs up.
	f, err := c.recvFrame(4 * time.Second)
	tu.NoErr(t, err)
	if f.Event == nil {
		t.Fatalf("got a response, want the expiry event")
	}
	tu.Eq(t, f.Event.Type, proto.EventSessionExpired)
	c.expectEOF(time.Second)
}

func TestReconnectUnknownSession(t *testing.T) {
	s := startServer(t, nil)
	owner := newSession(t, s.ClientAddr(), 5000)
	r := owner.create("/x", nil, proto.ModePersistent)
	tu.Eq(t, r.Err, proto.OK)
	// An index this server has applied, but not a CreateSession: no such session.
	c := dialRaw(t, s.ClientAddr())
	tu.Eq(t, c.connect(proto.ConnectRequest{SessionID: r.Zxid, TimeoutMs: 5000}).Err, proto.ErrSessionExpired)
}

// A session id is the log index of its CreateSession. A server that hasn't
// applied that far can't know the session yet, so it must say "not ready"
// (try another server) rather than "expired", which would end the session
// for good even though the majority still has it.
func TestResumeWaitsUntilSessionCreated(t *testing.T) {
	const wait = 300 * time.Millisecond
	s := startServer(t, func(cfg *Config) { cfg.CatchUpWait = wait })
	ahead := int64(s.Info().LastApplied) + 1000
	c := dialRaw(t, s.ClientAddr())
	tu.Eq(t, c.connect(proto.ConnectRequest{SessionID: ahead, TimeoutMs: 5000}).Err, proto.ErrNotReady)
}

func TestReconnectBehindClientZxid(t *testing.T) {
	const wait = 300 * time.Millisecond
	s := startServer(t, func(cfg *Config) { cfg.CatchUpWait = wait })
	c := newSession(t, s.ClientAddr(), 5000)

	ahead := int64(s.fsm.LastApplied()) + 1000
	r := dialRaw(t, s.ClientAddr())
	start := time.Now()
	tu.Eq(t, r.connect(proto.ConnectRequest{SessionID: c.SessionID, TimeoutMs: 5000, LastZxid: ahead}).Err, proto.ErrNotReady)
	if d := time.Since(start); d < wait || d > 3*wait {
		t.Fatalf("refused after %v, want about %v", d, wait)
	}
}

func TestReconnectKeepsEphemerals(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), testTimeoutMs)
	c.mustCreate("/e", nil, proto.ModeEphemeral)
	zxid := c.get("/e", false).Zxid

	c.close() // TCP drops, the session lives on
	time.Sleep(300 * time.Millisecond)
	r := c.reconnect(s.ClientAddr(), zxid)
	tu.Eq(t, r.SessionID, c.SessionID)
	tu.Eq(t, r.exists("/e", false).Exists, true)
	// And the session is still owned by us: a write from it works.
	tu.Eq(t, r.set("/e", []byte("x"), -1).Err, proto.OK)
}

func TestDroppedResponseRetrySafe(t *testing.T) {
	var armed atomic.Bool // drop the next create's response, once
	s := startServer(t, func(cfg *Config) {
		cfg.Hooks = &TestHooks{DropResponseAfterApply: func(op proto.OpCode) bool {
			return op == proto.OpCreate && armed.CompareAndSwap(true, false)
		}}
	})
	newSession(t, s.ClientAddr(), 5000).mustCreate("/q", nil, proto.ModePersistent)
	c := newSession(t, s.ClientAddr(), 5000)

	// The create is applied, but the connection dies instead of answering.
	req := proto.Request{Op: proto.OpCreate, Seq: c.nextSeq(), Path: "/q/n-", Mode: proto.ModeSequential}
	armed.Store(true)
	c.send(req)
	c.expectEOF(5 * time.Second)

	r := c.reconnect(s.ClientAddr(), 0)
	resp := r.call(req) // same seq: the duplicate table answers
	tu.Eq(t, resp.Err, proto.OK)
	tu.Eq(t, resp.Path, "/q/n-0000000000")
	tu.Eq(t, r.children("/q", false).Children, []string{"n-0000000000"})
}

// RF-4: if the session expires after the handshake has found it but before
// the connection is attached, the apply loop has no connection to tell.
// The resume must still answer "expired" instead of leaving the client
// connected to a session that's gone.
func TestResumeRacingExpiryAnswersExpired(t *testing.T) {
	s := startServer(t, nil)
	c := newSession(t, s.ClientAddr(), testTimeoutMs)
	c.mustCreate("/e", nil, proto.ModeEphemeral)
	id := c.SessionID
	c.close() // the client goes away without closing its session

	entered, release := make(chan struct{}), make(chan struct{})
	testHookBeforeAttach = func() { close(entered); <-release }
	t.Cleanup(func() { testHookBeforeAttach = nil })

	r := dialRaw(t, s.ClientAddr())
	answer := make(chan proto.ErrCode, 1)
	go func() {
		if err := r.codec.Send(&proto.ConnectRequest{SessionID: id, TimeoutMs: testTimeoutMs}); err != nil {
			answer <- proto.ErrNotReady
			return
		}
		resp, err := proto.Recv[proto.ConnectResponse](r.codec)
		if err != nil {
			answer <- proto.ErrNotReady
			return
		}
		answer <- resp.Err
	}()

	<-entered
	tu.Eventually(t, 5*time.Second, func() bool { return !s.fsm.HasSession(id) }, "session expired")
	close(release)
	tu.Eq(t, <-answer, proto.ErrSessionExpired)
}
