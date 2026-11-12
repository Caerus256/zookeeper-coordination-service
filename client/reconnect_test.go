package client_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/server"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// pinned connects to the servers in exactly this order, so the first one is
// where the session lives until it fails.
func pinned(t testing.TB, cl *cluster.InProcess, ids []int, opts ...client.Option) *client.Client {
	t.Helper()
	addrs := make([]string, len(ids))
	for i, id := range ids {
		addrs[i] = cl.Addr(id)
	}
	return connectTo(t, addrs, append(opts, client.WithFixedOrder())...)
}

func connectTo(t testing.TB, addrs []string, opts ...client.Option) *client.Client {
	t.Helper()
	c, err := client.Connect(ctxT(t), addrs, opts...)
	tu.NoErr(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

func others(n int, not ...int) []int {
	var out []int
	for id := 1; id <= n; id++ {
		if !slices.Contains(not, id) {
			out = append(out, id)
		}
	}
	return out
}

func exists(t testing.TB, c *client.Client, path string) bool {
	t.Helper()
	ok, _, err := c.Exists(ctxT(t), path)
	tu.NoErr(t, err)
	return ok
}

func TestReconnectToAnotherServer(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	c := pinned(t, cl, []int{2, 1, 3})
	tu.Eq(t, c.ConnectedServer(), cl.Addr(2))
	_, err := c.Create(ctxT(t), "/e", nil, client.Ephemeral)
	tu.NoErr(t, err)
	session := c.SessionID()

	cl.Kill(2)
	_, err = c.Create(ctxT(t), "/after", nil, client.Persistent)
	tu.NoErr(t, err)
	tu.Eq(t, c.SessionID(), session)
	if c.ConnectedServer() == cl.Addr(2) {
		t.Fatal("still says it's connected to the dead server")
	}
	tu.Eq(t, exists(t, c, "/e"), true)
}

func TestWatchSurvivesReconnect(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	other := pinned(t, cl, []int{1, 3})
	_, err := other.Create(ctxT(t), "/a", []byte("v0"), client.Persistent)
	tu.NoErr(t, err)

	c := pinned(t, cl, []int{2, 1, 3})
	_, _, ch, err := c.GetW(ctxT(t), "/a")
	tu.NoErr(t, err)

	cl.Kill(2)
	_, err = other.SetData(ctxT(t), "/a", []byte("v1"), -1)
	tu.NoErr(t, err)
	ev := recvEvent(t, ch, 10*time.Second)
	tu.Eq(t, ev.Type, proto.EventNodeDataChanged)
	tu.Eq(t, ev.Path, "/a")
}

// The change happens while the client can't hear about it. When it
// reconnects, SetWatches has to fire the watch straight away.
func TestMissedChangeFiresOnSetWatches(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	leader := cl.Leader(t)
	away := leader%3 + 1 // a follower we'll cut off
	rest := others(3, away)

	other := pinned(t, cl, rest)
	_, err := other.Create(ctxT(t), "/a", nil, client.Persistent)
	tu.NoErr(t, err)
	_, err = other.Create(ctxT(t), "/kids", nil, client.Persistent)
	tu.NoErr(t, err)

	c := pinned(t, cl, append([]int{away}, rest...))
	_, _, dataCh, err := c.GetW(ctxT(t), "/a")
	tu.NoErr(t, err)
	_, _, childCh, err := c.ChildrenW(ctxT(t), "/kids")
	tu.NoErr(t, err)
	_, _, existCh, err := c.ExistsW(ctxT(t), "/later")
	tu.NoErr(t, err)

	cl.Partition(rest, []int{away})
	_, err = other.SetData(ctxT(t), "/a", []byte("changed"), -1)
	tu.NoErr(t, err)
	_, err = other.Create(ctxT(t), "/kids/k", nil, client.Persistent)
	tu.NoErr(t, err)
	_, err = other.Create(ctxT(t), "/later", nil, client.Persistent)
	tu.NoErr(t, err)

	// The cut-off server stops serving and drops the client, which moves on.
	tu.Eq(t, recvEvent(t, dataCh, 10*time.Second).Type, proto.EventNodeDataChanged)
	tu.Eq(t, recvEvent(t, childCh, 10*time.Second).Type, proto.EventNodeChildrenChanged)
	tu.Eq(t, recvEvent(t, existCh, 10*time.Second).Type, proto.EventNodeCreated)
	if c.ConnectedServer() == cl.Addr(away) {
		t.Fatal("still connected to the cut-off server")
	}
	cl.Heal()
}

// RF-3: the leader dies while a write is on its way. The library retries
// with the same seq, so every create happens exactly once.
func TestInFlightWriteDuringLeaderKill(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	leader := cl.Leader(t)
	c := pinned(t, cl, append([]int{leader}, others(3, leader)...))
	_, err := c.Create(ctxT(t), "/seq", nil, client.Persistent)
	tu.NoErr(t, err)

	var done atomic.Int32
	killed := make(chan struct{})
	go func() {
		defer close(killed)
		for done.Load() < 100 {
			time.Sleep(time.Millisecond)
		}
		cl.Kill(leader)
	}()

	paths := map[string]bool{}
	for i := range 200 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		p, err := c.Create(ctx, "/seq/n-", nil, client.Sequential)
		cancel()
		if err != nil {
			t.Fatalf("create %d: %v", i, err)
		}
		if paths[p] {
			t.Fatalf("create %d returned %s again", i, p)
		}
		paths[p] = true
		done.Add(1)
	}
	<-killed

	kids, _, err := c.Children(ctxT(t), "/seq")
	tu.NoErr(t, err)
	tu.Eq(t, len(kids), 200)
	for _, k := range kids {
		if !paths["/seq/"+k] {
			t.Fatalf("/seq/%s exists but no create returned it (a duplicate)", k)
		}
	}
}

// RF-4: a client that pauses for about as long as its timeout ends up
// either alive with its ephemeral node, or expired with it gone. Never
// "connected" with its ephemeral gone.
func TestReconnectRacingExpiry(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	watcher := connect(t, cl)
	tu.NoErr(t, watcher.EnsurePath(ctxT(t), "/r"))

	var wg sync.WaitGroup
	for trial := range 30 {
		wg.Go(func() {
			c, err := client.Connect(ctxT(t), cl.Addrs(), client.WithSessionTimeout(2*time.Second))
			if err != nil {
				t.Errorf("trial %d: connect: %v", trial, err)
				return
			}
			defer c.Close()
			path := fmt.Sprintf("/r/%d", trial)
			if _, err := c.Create(ctxT(t), path, nil, client.Ephemeral); err != nil {
				t.Errorf("trial %d: create: %v", trial, err)
				return
			}

			c.Freeze(2*time.Second + time.Duration(rand.IntN(600)-300)*time.Millisecond)
			time.Sleep(3 * time.Second) // let expiry or recovery finish

			switch st := c.State(); st {
			case client.StateConnected:
				if !exists(t, watcher, path) {
					t.Errorf("trial %d: client is connected but its ephemeral is gone", trial)
				}
			case client.StateExpired:
				tu.Eventually(t, 3*time.Second, func() bool { return !exists(t, watcher, path) },
					fmt.Sprintf("trial %d: session expired but %s is still there", trial, path))
			default:
				t.Errorf("trial %d: ended in state %v", trial, st)
			}
		})
	}
	wg.Wait()
}

// G4: a server that's behind can't show a client older data than it has
// already seen, even when the client has to move to it.
func TestMonotonicReadsAcrossServers(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	cl.Partition([]int{1, 2}, []int{3}) // server 3 falls behind
	c := pinned(t, cl, []int{1, 3})
	_, err := c.Create(ctxT(t), "/v", nil, client.Persistent)
	tu.NoErr(t, err)
	for range 5 {
		_, err = c.SetData(ctxT(t), "/v", []byte("x"), -1)
		tu.NoErr(t, err)
	}

	// Server 1 goes away, so the client's only option is the stale server 3.
	cl.Kill(1)
	cl.Heal()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, st, err := c.Get(ctx, "/v")
	tu.NoErr(t, err)
	tu.Eq(t, c.ConnectedServer(), cl.Addr(3))
	if st.Version < 5 {
		t.Fatalf("read version %d after having written version 5", st.Version)
	}
}

// G6: Sync followed by Get sees everything committed before the Sync, even
// on a different server than the writer's.
func TestSyncThenGetIsFresh(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	a := pinned(t, cl, []int{1})
	b := pinned(t, cl, []int{3})
	_, err := a.Create(ctxT(t), "/a", nil, client.Persistent)
	tu.NoErr(t, err)
	for i := range 20 {
		st, err := a.SetData(ctxT(t), "/a", fmt.Appendf(nil, "%d", i), -1)
		tu.NoErr(t, err)
		tu.NoErr(t, b.Sync(ctxT(t), "/a"))
		_, got, err := b.Get(ctxT(t), "/a")
		tu.NoErr(t, err)
		if got.Version < st.Version {
			t.Fatalf("after Sync, read version %d but version %d was already committed", got.Version, st.Version)
		}
	}
}

func TestExpiredSurfaced(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	c := connect(t, cl, client.WithSessionTimeout(2*time.Second))
	_, err := c.Create(ctxT(t), "/x", nil, client.Persistent)
	tu.NoErr(t, err)
	_, _, ch, err := c.GetW(ctxT(t), "/x")
	tu.NoErr(t, err)

	c.Freeze(3 * time.Second)
	select {
	case <-c.Expired():
	case <-time.After(5 * time.Second):
		t.Fatal("Expired() was never closed")
	}
	tu.Eq(t, recvEvent(t, ch, time.Second).Type, proto.EventSessionExpired)
	tu.Eq(t, c.State(), client.StateExpired)
	_, _, err = c.Get(ctxT(t), "/x")
	if !errors.Is(err, client.ErrSessionExpired) {
		t.Fatalf("Get after expiry returned %v, want ErrSessionExpired", err)
	}
}

// RF-3 without luck: a server applies a create and then drops the reply,
// so the client has to retry a write that already happened. With the same
// seq the server hands back the first result instead of creating again.
func TestRetryAfterDroppedReplyCreatesOnce(t *testing.T) {
	var dropped atomic.Bool
	cl := cluster.NewInProcess(t, 3, cluster.WithConfig(func(cfg *server.Config) {
		cfg.Hooks = &server.TestHooks{DropResponseAfterApply: func(op proto.OpCode) bool {
			return op == proto.OpCreate && dropped.CompareAndSwap(false, true)
		}}
	}))
	c := connect(t, cl)
	tu.NoErr(t, c.EnsurePath(ctxT(t), "/q"))
	dropped.Store(false) // EnsurePath's creates used it up; arm it for the next one

	p, err := c.Create(ctxT(t), "/q/n-", nil, client.Sequential)
	tu.NoErr(t, err)
	if !dropped.Load() {
		t.Fatal("the reply was never dropped, so this tested nothing")
	}
	kids, _, err := c.Children(ctxT(t), "/q")
	tu.NoErr(t, err)
	tu.Eq(t, kids, []string{p[len("/q/"):]})
}

// G4 needs the client to tell the next server how far it has read. A fake
// server records what the reconnecting client sends.
func TestReconnectSendsLastZxid(t *testing.T) {
	cl := cluster.NewInProcess(t, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	tu.NoErr(t, err)
	defer ln.Close()
	got := make(chan proto.ConnectRequest, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		defer nc.Close()
		codec := proto.NewCodec(nc)
		req, err := proto.Recv[proto.ConnectRequest](codec)
		if err != nil {
			return
		}
		got <- *req
		codec.Send(&proto.ConnectResponse{Err: proto.ErrSessionExpired})
	}()

	c := connectTo(t, []string{cl.Addr(1), ln.Addr().String()}, client.WithFixedOrder())
	_, err = c.Create(ctxT(t), "/v", nil, client.Persistent)
	tu.NoErr(t, err)
	st, err := c.SetData(ctxT(t), "/v", []byte("x"), -1)
	tu.NoErr(t, err)

	cl.Kill(1)
	select {
	case req := <-got:
		tu.Eq(t, req.SessionID, c.SessionID())
		if req.LastZxid < st.Mzxid {
			t.Fatalf("reconnect sent LastZxid %d, but the client had already seen zxid %d", req.LastZxid, st.Mzxid)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the client never tried the second server")
	}
	select {
	case <-c.Expired():
	case <-time.After(5 * time.Second):
		t.Fatal("ErrSessionExpired from the server didn't expire the client")
	}
}

// fakeServer accepts one connection and runs script on it.
func fakeServer(t *testing.T, script func(codec *proto.Codec)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	tu.NoErr(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		defer nc.Close()
		script(proto.NewCodec(nc))
	}()
	return ln.Addr().String()
}

// The session id is the index of its CreateSession, so a client that has
// done nothing else since connecting has still "seen" that index. Its
// reconnect has to say so, or a lagging server would call the session
// expired.
func TestConnectRemembersSessionIndex(t *testing.T) {
	cl := cluster.NewInProcess(t, 1)
	got := make(chan proto.ConnectRequest, 1)
	fake := fakeServer(t, func(codec *proto.Codec) {
		req, err := proto.Recv[proto.ConnectRequest](codec)
		if err == nil {
			got <- *req
			codec.Send(&proto.ConnectResponse{Err: proto.ErrSessionExpired})
		}
	})
	c := connectTo(t, []string{cl.Addr(1), fake}, client.WithFixedOrder())
	cl.Kill(1) // before the client has done anything
	select {
	case req := <-got:
		if req.LastZxid < c.SessionID() {
			t.Fatalf("reconnect sent LastZxid %d, below the session's own creation index %d", req.LastZxid, c.SessionID())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the client never tried the second server")
	}
}

// The connection drops after the first of two events from one log entry.
// Two different things follow from what the client has seen:
//   - SetWatches must not count that entry as fully seen, or the next server
//     would skip the watch whose event never arrived.
//   - The reconnect must still ask for a server that has applied the entry:
//     the app already knows something changed there, so a server behind it
//     would show it the old value (G4).
func TestEventCountsForReconnectButNotForSetWatches(t *testing.T) {
	const changeZxid = 50
	setWatches := make(chan proto.SetWatches, 1)
	resumed := make(chan proto.ConnectRequest, 1)
	first := fakeServer(t, func(codec *proto.Codec) {
		if _, err := proto.Recv[proto.ConnectRequest](codec); err != nil {
			return
		}
		codec.Send(&proto.ConnectResponse{SessionID: 7, TimeoutMs: 5000})
		for range 2 { // ChildrenW /a and ChildrenW /b
			req, err := proto.Recv[proto.Request](codec)
			if err != nil {
				return
			}
			codec.Send(&proto.ServerFrame{Resp: &proto.Response{Xid: req.Xid, Zxid: 10}})
		}
		// The entry at 50 changed both; the connection dies after the first event.
		codec.Send(&proto.ServerFrame{Event: &proto.WatchEvent{Type: proto.EventNodeChildrenChanged, Path: "/a", Zxid: changeZxid}})
	})
	second := fakeServer(t, func(codec *proto.Codec) {
		req, err := proto.Recv[proto.ConnectRequest](codec)
		if err != nil {
			return
		}
		resumed <- *req
		codec.Send(&proto.ConnectResponse{SessionID: 7, TimeoutMs: 5000})
		for {
			req, err := proto.Recv[proto.Request](codec)
			if err != nil {
				return
			}
			if req.Op == proto.OpSetWatches && req.SetWatches != nil {
				setWatches <- *req.SetWatches
				return
			}
		}
	})

	c := connectTo(t, []string{first, second}, client.WithFixedOrder())
	_, _, chA, err := c.ChildrenW(ctxT(t), "/a")
	tu.NoErr(t, err)
	_, _, _, err = c.ChildrenW(ctxT(t), "/b")
	tu.NoErr(t, err)
	tu.Eq(t, recvEvent(t, chA, 5*time.Second).Path, "/a")

	select {
	case req := <-resumed:
		if req.LastZxid < changeZxid {
			t.Fatalf("reconnect asked for LastZxid %d, but the client already saw a change at %d", req.LastZxid, changeZxid)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the client never reconnected")
	}
	select {
	case sw := <-setWatches:
		tu.Eq(t, sw.Child, []string{"/b"})
		if sw.RelZxid >= changeZxid {
			t.Fatalf("SetWatches sent RelZxid %d, so the server would skip /b's change at %d", sw.RelZxid, changeZxid)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the client never re-registered its watches")
	}
}

// fakeServers accepts one connection per script, in order, and then stops
// listening so later dials fail straight away.
func fakeServers(t *testing.T, scripts ...func(codec *proto.Codec)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	tu.NoErr(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		defer ln.Close()
		for _, script := range scripts {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer nc.Close()
				script(proto.NewCodec(nc))
			}()
		}
	}()
	return ln.Addr().String()
}

// A server takes the session back but then can't register the watches (it
// lost the leader for a moment and says ErrNotReady). The reconnect isn't
// done until SetWatches succeeds: the client has to try again, and the
// watch must fire before a read can show it the new value (G7).
func TestReconnectNeedsSetWatchesAck(t *testing.T) {
	first := fakeServers(t, func(codec *proto.Codec) {
		if _, err := proto.Recv[proto.ConnectRequest](codec); err != nil {
			return
		}
		codec.Send(&proto.ConnectResponse{SessionID: 7, TimeoutMs: 5000})
		req, err := proto.Recv[proto.Request](codec) // GetW /x
		if err != nil {
			return
		}
		codec.Send(&proto.ServerFrame{Resp: &proto.Response{Xid: req.Xid, Zxid: 10, Data: []byte("old")}})
	})
	// serve answers reads with the new value, and SetWatches with fail, or
	// with the missed event and OK.
	serve := func(fail bool) func(codec *proto.Codec) {
		return func(codec *proto.Codec) {
			if _, err := proto.Recv[proto.ConnectRequest](codec); err != nil {
				return
			}
			codec.Send(&proto.ConnectResponse{SessionID: 7, TimeoutMs: 5000})
			for {
				req, err := proto.Recv[proto.Request](codec)
				if err != nil {
					return
				}
				resp := &proto.Response{Xid: req.Xid, Zxid: 20}
				switch {
				case req.Op == proto.OpSetWatches && fail:
					resp.Err = proto.ErrNotReady
				case req.Op == proto.OpSetWatches:
					codec.Send(&proto.ServerFrame{Event: &proto.WatchEvent{Type: proto.EventNodeDataChanged, Path: "/x", Zxid: 20}})
				case req.Op == proto.OpGetData:
					resp.Data = []byte("new")
				}
				codec.Send(&proto.ServerFrame{Resp: resp})
			}
		}
	}
	second := fakeServers(t, serve(true), serve(false))

	c := connectTo(t, []string{first, second}, client.WithFixedOrder())
	_, _, ch, err := c.GetW(ctxT(t), "/x")
	tu.NoErr(t, err)

	ctx, cancel := context.WithTimeout(ctxT(t), 10*time.Second)
	defer cancel()
	for {
		data, _, err := c.Get(ctx, "/x")
		if err == nil && string(data) == "new" {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("the client never got the new value")
		}
	}
	select {
	case ev := <-ch:
		tu.Eq(t, ev.Type, proto.EventNodeDataChanged)
	default:
		t.Fatal("the client read the new value, but its watch never fired: SetWatches failed and the client carried on")
	}
}
