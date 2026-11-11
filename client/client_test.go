package client_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func ctxT(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// connect opens a client to the cluster and closes it when the test ends.
func connect(t testing.TB, cl *cluster.InProcess, opts ...client.Option) *client.Client {
	t.Helper()
	c, err := client.Connect(ctxT(t), cl.Addrs(), opts...)
	tu.NoErr(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

// forSizes runs f once per cluster size in clusterSizes.
func forSizes(t *testing.T, f func(t *testing.T, cl *cluster.InProcess)) {
	for _, n := range clusterSizes {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			f(t, cluster.NewInProcess(t, n))
		})
	}
}

// recvEvent waits for exactly one event and then for the channel to close.
func recvEvent(t testing.TB, ch <-chan client.Event, timeout time.Duration) client.Event {
	t.Helper()
	var ev client.Event
	select {
	case got, ok := <-ch:
		if !ok {
			t.Fatal("watch channel closed without an event")
		}
		ev = got
	case <-time.After(timeout):
		t.Fatalf("no watch event within %v", timeout)
	}
	select {
	case got, ok := <-ch:
		if ok {
			t.Fatalf("watch fired twice: second event %+v", got)
		}
	case <-time.After(timeout):
		t.Fatal("watch channel not closed after its event")
	}
	return ev
}

func TestClientCRUD(t *testing.T) {
	forSizes(t, func(t *testing.T, cl *cluster.InProcess) {
		c := connect(t, cl)
		if c.SessionID() == 0 {
			t.Fatal("no session id")
		}
		tu.Eq(t, c.State(), client.StateConnected)

		path, err := c.Create(ctxT(t), "/a", []byte("one"), client.Persistent)
		tu.NoErr(t, err)
		tu.Eq(t, path, "/a")

		data, st, err := c.Get(ctxT(t), "/a")
		tu.NoErr(t, err)
		tu.Eq(t, string(data), "one")
		tu.Eq(t, st.Version, int32(0))

		st, err = c.SetData(ctxT(t), "/a", []byte("two"), 0)
		tu.NoErr(t, err)
		tu.Eq(t, st.Version, int32(1))

		_, err = c.SetData(ctxT(t), "/a", []byte("three"), 0)
		if !errors.Is(err, client.ErrBadVersion) {
			t.Fatalf("stale version: got %v, want ErrBadVersion", err)
		}

		seq, err := c.Create(ctxT(t), "/a/s-", nil, client.Sequential)
		tu.NoErr(t, err)
		tu.Eq(t, seq, "/a/s-0000000000")

		kids, _, err := c.Children(ctxT(t), "/a")
		tu.NoErr(t, err)
		tu.Eq(t, kids, []string{"s-0000000000"})

		if err := c.Delete(ctxT(t), "/a", -1); !errors.Is(err, client.ErrNotEmpty) {
			t.Fatalf("delete non-empty: got %v, want ErrNotEmpty", err)
		}
		tu.NoErr(t, c.Delete(ctxT(t), seq, -1))
		tu.NoErr(t, c.Delete(ctxT(t), "/a", 1))

		ok, _, err := c.Exists(ctxT(t), "/a")
		tu.NoErr(t, err)
		tu.Eq(t, ok, false)
		if _, _, err := c.Get(ctxT(t), "/a"); !errors.Is(err, client.ErrNoNode) {
			t.Fatalf("get missing: got %v, want ErrNoNode", err)
		}
		if _, err := c.Create(ctxT(t), "nope", nil, client.Persistent); !errors.Is(err, client.ErrBadArguments) {
			t.Fatalf("bad path: got %v, want ErrBadArguments", err)
		}

		tu.NoErr(t, c.EnsurePath(ctxT(t), "/x/y/z"))
		tu.NoErr(t, c.EnsurePath(ctxT(t), "/x/y/z"))
		ok, _, err = c.Exists(ctxT(t), "/x/y/z")
		tu.NoErr(t, err)
		tu.Eq(t, ok, true)
		tu.NoErr(t, c.Sync(ctxT(t), "/"))

		info, err := client.ServerInfo(ctxT(t), cl.Addr(1))
		tu.NoErr(t, err)
		tu.Eq(t, info.ID, 1)
	})
}

func TestClientWatchOneShot(t *testing.T) {
	forSizes(t, func(t *testing.T, cl *cluster.InProcess) {
		c := connect(t, cl)
		_, err := c.Create(ctxT(t), "/a", []byte("0"), client.Persistent)
		tu.NoErr(t, err)

		_, _, ch, err := c.GetW(ctxT(t), "/a")
		tu.NoErr(t, err)
		_, err = c.SetData(ctxT(t), "/a", []byte("1"), -1)
		tu.NoErr(t, err)
		_, err = c.SetData(ctxT(t), "/a", []byte("2"), -1)
		tu.NoErr(t, err)

		ev := recvEvent(t, ch, 5*time.Second)
		tu.Eq(t, ev.Type, proto.EventNodeDataChanged)
		tu.Eq(t, ev.Path, "/a")

		// A watch on a missing node isn't set, and the error comes through.
		_, _, _, err = c.GetW(ctxT(t), "/missing")
		if !errors.Is(err, client.ErrNoNode) {
			t.Fatalf("GetW missing: got %v, want ErrNoNode", err)
		}
	})
}

func TestClientChildWatch(t *testing.T) {
	forSizes(t, func(t *testing.T, cl *cluster.InProcess) {
		c := connect(t, cl)
		_, err := c.Create(ctxT(t), "/p", nil, client.Persistent)
		tu.NoErr(t, err)
		kids, _, ch, err := c.ChildrenW(ctxT(t), "/p")
		tu.NoErr(t, err)
		tu.Eq(t, len(kids), 0)

		_, err = c.Create(ctxT(t), "/p/c", nil, client.Persistent)
		tu.NoErr(t, err)
		ev := recvEvent(t, ch, 5*time.Second)
		tu.Eq(t, ev.Type, proto.EventNodeChildrenChanged)
		tu.Eq(t, ev.Path, "/p")
	})
}

func TestClientExistsWatch(t *testing.T) {
	forSizes(t, func(t *testing.T, cl *cluster.InProcess) {
		c := connect(t, cl)
		other := connect(t, cl)
		ok, _, ch, err := c.ExistsW(ctxT(t), "/x")
		tu.NoErr(t, err)
		tu.Eq(t, ok, false)

		_, err = other.Create(ctxT(t), "/x", nil, client.Persistent)
		tu.NoErr(t, err)
		ev := recvEvent(t, ch, 5*time.Second)
		tu.Eq(t, ev.Type, proto.EventNodeCreated)
		tu.Eq(t, ev.Path, "/x")
	})
}

func TestIdleClientStaysAlive(t *testing.T) {
	forSizes(t, func(t *testing.T, cl *cluster.InProcess) {
		c := connect(t, cl, client.WithSessionTimeout(2*time.Second))
		other := connect(t, cl)
		_, err := c.Create(ctxT(t), "/e", nil, client.Ephemeral)
		tu.NoErr(t, err)

		time.Sleep(6 * time.Second)
		ok, _, err := other.Exists(ctxT(t), "/e")
		tu.NoErr(t, err)
		tu.Eq(t, ok, true)
		tu.Eq(t, c.State(), client.StateConnected)
	})
}

func TestCloseRemovesEphemerals(t *testing.T) {
	forSizes(t, func(t *testing.T, cl *cluster.InProcess) {
		c := connect(t, cl, client.WithSessionTimeout(2*time.Second))
		other := connect(t, cl)
		_, err := c.Create(ctxT(t), "/e", nil, client.Ephemeral)
		tu.NoErr(t, err)
		_, _, ch, err := other.ExistsW(ctxT(t), "/e")
		tu.NoErr(t, err)

		states := c.WatchState()
		tu.NoErr(t, c.Close())
		tu.Eq(t, c.State(), client.StateClosed)
		select {
		case st := <-states:
			tu.Eq(t, st, client.StateClosed)
		default:
			t.Fatal("no state change delivered")
		}
		if _, _, err := c.Get(ctxT(t), "/"); !errors.Is(err, client.ErrClosed) {
			t.Fatalf("op after close: got %v, want ErrClosed", err)
		}

		tu.Eventually(t, 500*time.Millisecond, func() bool {
			ok, _, err := other.Exists(ctxT(t), "/e")
			return err == nil && !ok
		}, "ephemeral removed after Close")
		tu.Eq(t, recvEvent(t, ch, time.Second).Type, proto.EventNodeDeleted)
	})
}

func TestAbandonExpires(t *testing.T) {
	forSizes(t, func(t *testing.T, cl *cluster.InProcess) {
		const timeout = 2 * time.Second
		c := connect(t, cl, client.WithSessionTimeout(timeout))
		other := connect(t, cl)
		_, err := c.Create(ctxT(t), "/e", nil, client.Ephemeral)
		tu.NoErr(t, err)

		c.Abandon()
		tu.Eq(t, c.State(), client.StateDisconnected)
		start := time.Now()
		// It takes the whole timeout: the server can't tell a paused
		// client from a dead one.
		time.Sleep(timeout / 2)
		ok, _, err := other.Exists(ctxT(t), "/e")
		tu.NoErr(t, err)
		tu.Eq(t, ok, true)
		tu.Eventually(t, timeout+time.Second-time.Since(start), func() bool {
			ok, _, err := other.Exists(ctxT(t), "/e")
			return err == nil && !ok
		}, "ephemeral removed after the abandoned session expired")
	})
}

func TestExpiredSessionSurfaced(t *testing.T) {
	forSizes(t, func(t *testing.T, cl *cluster.InProcess) {
		const timeout = 2 * time.Second
		c := connect(t, cl, client.WithSessionTimeout(timeout))
		_, err := c.Create(ctxT(t), "/p", nil, client.Persistent)
		tu.NoErr(t, err)
		_, _, ch, err := c.GetW(ctxT(t), "/p")
		tu.NoErr(t, err)

		// A pause longer than the timeout: the server expires us and the
		// first thing we hear afterwards is the expiry.
		c.Freeze(timeout + time.Second)
		select {
		case <-c.Expired():
		case <-time.After(5 * time.Second):
			t.Fatal("Expired() not closed")
		}
		tu.Eq(t, c.State(), client.StateExpired)
		tu.Eq(t, recvEvent(t, ch, time.Second).Type, proto.EventSessionExpired)
		if _, _, err := c.Get(ctxT(t), "/"); !errors.Is(err, client.ErrSessionExpired) {
			t.Fatalf("op after expiry: got %v, want ErrSessionExpired", err)
		}
	})
}
