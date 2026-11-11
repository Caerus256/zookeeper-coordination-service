//go:build multiserver

// Task 11 tests. They need Raft log replication (Task 6) to pass, so until
// it lands they only run with `go test -tags multiserver ./internal/server/`.
// Once Task 6 is merged, delete the build tag line above.

package server_test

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

const opTimeout = 10 * time.Second

func ctxT(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	t.Cleanup(cancel)
	return ctx
}

// connectTo opens a client pinned to one server.
func connectTo(t testing.TB, addr string, opts ...client.Option) *client.Client {
	t.Helper()
	opts = append(opts, client.WithFixedOrder())
	c, err := client.Connect(ctxT(t), []string{addr}, opts...)
	tu.NoErr(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

// follower returns the id of a server that isn't the leader.
func follower(t testing.TB, c *cluster.InProcess, n int) (leader, follower int) {
	t.Helper()
	leader = c.Leader(t)
	for id := 1; id <= n; id++ {
		if id != leader {
			return leader, id
		}
	}
	t.Fatal("no follower")
	return 0, 0
}

func TestWriteViaFollower(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	_, f := follower(t, cl, 3)
	c := connectTo(t, cl.Addr(f))
	_, err := c.Create(ctxT(t), "/a", []byte("via-follower"), client.Persistent)
	tu.NoErr(t, err)

	cl.WaitConverged(t)
	for id := 1; id <= 3; id++ {
		rc := connectTo(t, cl.Addr(id))
		data, _, err := rc.Get(ctxT(t), "/a")
		tu.NoErr(t, err)
		tu.Eq(t, string(data), "via-follower")
	}
}

// G4: a write's response carries a zxid the same connection then reads at.
func TestReadYourWritesOnFollower(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	_, f := follower(t, cl, 3)
	c := connectTo(t, cl.Addr(f))
	_, err := c.Create(ctxT(t), "/a", nil, client.Persistent)
	tu.NoErr(t, err)
	for v := int32(0); v < 50; v++ {
		st, err := c.SetData(ctxT(t), "/a", []byte(fmt.Sprint(v)), v)
		tu.NoErr(t, err)
		tu.Eq(t, st.Version, v+1)
		_, got, err := c.Get(ctxT(t), "/a")
		tu.NoErr(t, err)
		tu.Eq(t, got.Version, v+1)
	}
}

func TestReplicasConverge(t *testing.T) {
	for _, n := range []int{3, 4, 5} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			cl := cluster.NewInProcess(t, n)
			cl.Leader(t)
			clients := make([]*client.Client, n)
			for i := range clients {
				clients[i] = connectTo(t, cl.Addr(i+1))
			}
			tu.NoErr(t, clients[0].EnsurePath(ctxT(t), "/mix"))
			for i := range 500 {
				c := clients[i%n]
				ctx := ctxT(t)
				path := fmt.Sprintf("/mix/n%d", i%40)
				var err error
				switch i % 4 {
				case 0:
					_, err = c.Create(ctx, path, []byte("c"), client.Persistent)
				case 1:
					_, err = c.SetData(ctx, path, []byte(fmt.Sprint(i)), -1)
				case 2:
					_, err = c.Create(ctx, "/mix/seq-", nil, client.EphemeralSequential)
				case 3:
					err = c.Delete(ctx, path, -1)
				}
				if err != nil && !errors.Is(err, client.ErrNoNode) && !errors.Is(err, client.ErrNodeExists) {
					t.Fatalf("op %d: %v", i, err)
				}
			}
			cl.WaitConverged(t)
			d := cl.Info(1).Digest
			for id := 2; id <= n; id++ {
				tu.Eq(t, cl.Info(id).Digest, d)
			}
		})
	}
}

// G8: a new leader gives every session a fresh timeout, so a failover on
// its own never expires anyone.
func TestSessionSurvivesLeaderFailover(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	leader, f := follower(t, cl, 3)
	c := connectTo(t, cl.Addr(f), client.WithSessionTimeout(2*time.Second))
	_, err := c.Create(ctxT(t), "/e", nil, client.Ephemeral)
	tu.NoErr(t, err)

	cl.Kill(leader)
	time.Sleep(4 * time.Second)
	ok, _, err := c.Exists(ctxT(t), "/e")
	tu.NoErr(t, err)
	tu.Eq(t, ok, true)
	tu.Eq(t, c.State(), client.StateConnected)
}

func TestExpiryDecidedOnceAcrossServers(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	cl.Leader(t)
	c := connectTo(t, cl.Addr(2), client.WithSessionTimeout(2*time.Second))
	_, err := c.Create(ctxT(t), "/e", nil, client.Ephemeral)
	tu.NoErr(t, err)
	watchers := make([]*client.Client, 3)
	for id := 1; id <= 3; id++ {
		watchers[id-1] = connectTo(t, cl.Addr(id), client.WithSessionTimeout(30*time.Second))
	}
	c.Abandon() // the session's heartbeats stop; the leader must expire it

	for _, w := range watchers {
		w := w
		tu.Eventually(t, 5*time.Second, func() bool {
			ok, _, err := w.Exists(ctxT(t), "/e")
			return err == nil && !ok
		}, "ephemeral removed on every server")
	}
	cl.WaitConverged(t)
	la := cl.Info(1).LastApplied
	for id := 2; id <= 3; id++ {
		tu.Eq(t, cl.Info(id).LastApplied, la)
		tu.Eq(t, cl.Info(id).Sessions, cl.Info(1).Sessions)
	}
}

// RF-5: a leader cut off from the others must stop serving.
func TestPartitionedServerStopsServing(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	old := cl.Leader(t)
	c := connectTo(t, cl.Addr(old))
	_, err := c.Create(ctxT(t), "/a", nil, client.Persistent)
	tu.NoErr(t, err)

	var others []int
	for id := 1; id <= 3; id++ {
		if id != old {
			others = append(others, id)
		}
	}
	cl.Partition([]int{old}, others)

	tu.Eventually(t, time.Second, func() bool { return !cl.Info(old).Serving }, "old leader stops serving")
	tu.Eventually(t, 2*time.Second, func() bool { return c.State() != client.StateConnected }, "old leader drops its clients")

	// The majority side carries on.
	var newLeader int
	tu.Eventually(t, 3*time.Second, func() bool {
		for _, id := range others {
			if info := cl.Info(id); info.Role == "leader" && info.Serving {
				newLeader = id
				return true
			}
		}
		return false
	}, "majority elects a serving leader")
	c2 := connectTo(t, cl.Addr(newLeader))
	_, err = c2.Create(ctxT(t), "/b", nil, client.Persistent)
	tu.NoErr(t, err)
}

// RF-5: a restarted server must not answer reads from its empty tree.
func TestRestartedServerDoesNotServeUntilCaughtUp(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	cl.Leader(t)
	cl.Kill(3)

	var live int
	for id := 1; id <= 2; id++ {
		if info := cl.Info(id); info.Role == "leader" {
			live = id
		}
	}
	if live == 0 {
		live = cl.Leader(t)
	}
	c := connectTo(t, cl.Addr(live))
	tu.NoErr(t, c.EnsurePath(ctxT(t), "/big"))
	for i := range 2000 {
		_, err := c.Create(ctxT(t), fmt.Sprintf("/big/n%04d", i), nil, client.Persistent)
		tu.NoErr(t, err)
	}

	cl.Restart(3)
	// Keep trying to connect to server 3 only. The first connection it
	// accepts must already see everything.
	var c3 *client.Client
	tu.Eventually(t, 15*time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		cc, err := client.Connect(ctx, []string{cl.Addr(3)}, client.WithFixedOrder())
		if err != nil {
			return false
		}
		c3 = cc
		return true
	}, "server 3 accepts a client again")
	t.Cleanup(func() { c3.Close() })
	kids, _, err := c3.Children(ctxT(t), "/big")
	tu.NoErr(t, err)
	tu.Eq(t, len(kids), 2000)
}

// G9: no majority, no writes, and the survivor stops serving.
func TestNoMajorityNoWrites(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	cl.Leader(t)
	cl.Kill(2)
	cl.Kill(3)

	tu.Eventually(t, 2*time.Second, func() bool { return !cl.Info(1).Serving }, "survivor stops serving")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := client.Connect(ctx, []string{cl.Addr(1)}, client.WithFixedOrder())
	if err == nil {
		t.Fatal("connected to a server without a majority")
	}

	cl.Restart(2)
	cl.Leader(t)
	c, err := client.Connect(ctxT(t), []string{cl.Addr(1), cl.Addr(2)})
	tu.NoErr(t, err)
	defer c.Close()
	_, err = c.Create(ctxT(t), "/after", nil, client.Persistent)
	tu.NoErr(t, err)
	_ = proto.OK
}
