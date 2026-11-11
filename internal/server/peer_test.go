package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

type EchoArgs struct{ Msg string }
type EchoReply struct{ Msg string }

// Echo is a tiny RPC service for the transport tests.
type Echo struct{ delay time.Duration }

func (e *Echo) Echo(a *EchoArgs, r *EchoReply) error {
	time.Sleep(e.delay)
	r.Msg = a.Msg
	return nil
}

func listenLoopback(t testing.TB) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	tu.NoErr(t, err)
	return ln
}

// startEcho serves Echo on a free port and returns the server and address.
func startEcho(t testing.TB, delay time.Duration) (*peerServer, string) {
	t.Helper()
	ln := listenLoopback(t)
	s := newPeerServer()
	tu.NoErr(t, s.register("Echo", &Echo{delay: delay}))
	s.serve(ln)
	t.Cleanup(s.close)
	return s, ln.Addr().String()
}

func TestCallRoundTrip(t *testing.T) {
	_, addr := startEcho(t, 0)
	c := newPeerClient(1, map[int]string{2: addr}, nil)
	defer c.close()

	var reply EchoReply
	tu.NoErr(t, c.call(context.Background(), 2, "Echo.Echo", &EchoArgs{Msg: "hi"}, &reply))
	tu.Eq(t, reply.Msg, "hi")
}

func TestFilterBlocksCall(t *testing.T) {
	_, addr := startEcho(t, 0)
	c := newPeerClient(1, map[int]string{2: addr}, func(to int) bool { return to != 2 })
	defer c.close()

	var reply EchoReply
	err := c.call(context.Background(), 2, "Echo.Echo", &EchoArgs{Msg: "hi"}, &reply)
	tu.Eq(t, err, errUnreachable)
	c.mu.Lock()
	dialled := len(c.clients)
	c.mu.Unlock()
	tu.Eq(t, dialled, 0)
}

func TestCallHonorsContext(t *testing.T) {
	_, addr := startEcho(t, time.Second)
	c := newPeerClient(1, map[int]string{2: addr}, nil)
	defer c.close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.call(ctx, 2, "Echo.Echo", &EchoArgs{Msg: "slow"}, &EchoReply{})
	if err == nil {
		t.Fatal("call should have failed")
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("call took %v, want < 200ms", d)
	}
}

func TestRedialAfterPeerRestart(t *testing.T) {
	ln := listenLoopback(t)
	addr := ln.Addr().String()
	s1 := newPeerServer()
	tu.NoErr(t, s1.register("Echo", &Echo{}))
	s1.serve(ln)

	c := newPeerClient(1, map[int]string{2: addr}, nil)
	defer c.close()
	var reply EchoReply
	tu.NoErr(t, c.call(context.Background(), 2, "Echo.Echo", &EchoArgs{Msg: "one"}, &reply))

	s1.close()
	ln2, err := net.Listen("tcp", addr)
	tu.NoErr(t, err)
	s2 := newPeerServer()
	tu.NoErr(t, s2.register("Echo", &Echo{}))
	s2.serve(ln2)
	defer s2.close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	tu.NoErr(t, c.call(ctx, 2, "Echo.Echo", &EchoArgs{Msg: "two"}, &reply))
	tu.Eq(t, reply.Msg, "two")
}

// tcpRaftCluster runs n Raft nodes that talk net/rpc over loopback.
type tcpRaftCluster struct {
	nodes   map[int]*raft.Node
	servers map[int]*peerServer
	clients map[int]*peerClient
}

func newTCPRaftCluster(t testing.TB, n int) *tcpRaftCluster {
	t.Helper()
	c := &tcpRaftCluster{nodes: map[int]*raft.Node{}, servers: map[int]*peerServer{}, clients: map[int]*peerClient{}}
	addrs := map[int]string{}
	lns := map[int]net.Listener{}
	var peers []int
	for id := 1; id <= n; id++ {
		lns[id] = listenLoopback(t)
		addrs[id] = lns[id].Addr().String()
		peers = append(peers, id)
	}
	for id := 1; id <= n; id++ {
		cli := newPeerClient(id, addrs, nil)
		node, err := raft.New(raft.Config{
			ID: id, Peers: peers, Transport: newRaftTransport(cli), Storage: raft.NewMemStorage(),
			HeartbeatInterval: 50 * time.Millisecond, ElectionTimeoutMin: 250 * time.Millisecond, ElectionTimeoutMax: 500 * time.Millisecond,
			Logger: testLogger(),
		})
		tu.NoErr(t, err)
		srv := newPeerServer()
		tu.NoErr(t, srv.register("Raft", &RaftService{Node: node}))
		srv.serve(lns[id])
		c.nodes[id], c.servers[id], c.clients[id] = node, srv, cli
	}
	for _, node := range c.nodes {
		node.Start()
	}
	t.Cleanup(func() {
		for _, node := range c.nodes {
			node.Stop()
		}
		for _, s := range c.servers {
			s.close()
		}
		for _, cl := range c.clients {
			cl.close()
		}
	})
	return c
}

// leader returns the single leader's id once there is one.
func (c *tcpRaftCluster) leader(t testing.TB, within time.Duration) int {
	t.Helper()
	var leader int
	tu.Eventually(t, within, func() bool {
		leader = 0
		for id, node := range c.nodes {
			if node.Status().Role == raft.Leader {
				if leader != 0 {
					return false
				}
				leader = id
			}
		}
		return leader != 0
	}, "exactly one leader over TCP")
	return leader
}

func TestRaftOverTCP(t *testing.T) {
	c := newTCPRaftCluster(t, 3)
	leader := c.leader(t, 2*time.Second)
	// Everyone agrees on who leads.
	tu.Eventually(t, time.Second, func() bool {
		for _, node := range c.nodes {
			if node.Status().LeaderID != leader {
				return false
			}
		}
		return true
	}, "followers learn the leader over TCP")
}
