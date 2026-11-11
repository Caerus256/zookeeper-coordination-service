package server

import (
	"context"
	"errors"
	"net"
	"net/rpc"
	"sync"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
)

// errUnreachable is returned without dialling when PeerFilter says a peer
// is cut off. Tests use that to partition servers.
var errUnreachable = errors.New("peer: unreachable")

// peerServer serves the Raft.* and Peer.* RPCs on one listener.
type peerServer struct {
	rpc    *rpc.Server
	mu     sync.Mutex
	lns    []net.Listener
	conns  map[net.Conn]struct{}
	closed bool
	wg     sync.WaitGroup
}

func newPeerServer() *peerServer {
	return &peerServer{rpc: rpc.NewServer(), conns: map[net.Conn]struct{}{}}
}

// register exposes rcvr's exported methods as name.Method.
func (s *peerServer) register(name string, rcvr any) error {
	return s.rpc.RegisterName(name, rcvr)
}

// serve accepts connections on l in the background until close.
func (s *peerServer) serve(l net.Listener) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		l.Close()
		return
	}
	s.lns = append(s.lns, l)
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		for {
			nc, err := l.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				nc.Close()
				return
			}
			s.conns[nc] = struct{}{}
			s.wg.Add(1)
			s.mu.Unlock()
			go func() {
				defer s.wg.Done()
				s.rpc.ServeConn(nc)
				s.mu.Lock()
				delete(s.conns, nc)
				s.mu.Unlock()
			}()
		}
	}()
}

// close stops accepting, drops every connection and waits for the handlers.
func (s *peerServer) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	for _, l := range s.lns {
		l.Close()
	}
	for nc := range s.conns {
		nc.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// peerClient calls the other servers. It keeps one rpc.Client per peer and
// redials after any failure, so a restarted peer is picked up on the next
// call.
type peerClient struct {
	self    int
	addrs   map[int]string
	filter  func(to int) bool
	mu      sync.Mutex
	clients map[int]*rpc.Client
	closed  bool
}

func newPeerClient(self int, addrs map[int]string, filter func(to int) bool) *peerClient {
	return &peerClient{self: self, addrs: addrs, filter: filter, clients: map[int]*rpc.Client{}}
}

// call runs one RPC against peer to, giving up when ctx ends. A cached
// connection that turns out to be dead (the peer restarted) is replaced
// and the call is made once more, so a restart costs one failed dial at
// most, never a failed RPC.
func (c *peerClient) call(ctx context.Context, to int, method string, args, reply any) error {
	if c.filter != nil && !c.filter(to) {
		return errUnreachable
	}
	for attempt := 0; ; attempt++ {
		cli, fresh, err := c.client(ctx, to)
		if err != nil {
			return err
		}
		err = c.callOn(ctx, cli, method, args, reply)
		if err == nil || ctx.Err() != nil {
			return err
		}
		var se rpc.ServerError
		if errors.As(err, &se) {
			return err // the handler itself failed; the connection is fine
		}
		c.drop(to, cli) // a dead connection: dial again next time
		if fresh || attempt > 0 {
			return err
		}
	}
}

func (c *peerClient) callOn(ctx context.Context, cli *rpc.Client, method string, args, reply any) error {
	call := cli.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		return call.Error
	case <-ctx.Done():
		cli.Close() // the peer is hanging; don't let calls pile up on it
		return ctx.Err()
	}
}

// client returns the connection to a peer, dialling if there's none cached.
// fresh says whether it was just dialled.
func (c *peerClient) client(ctx context.Context, to int) (cli *rpc.Client, fresh bool, err error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, false, rpc.ErrShutdown
	}
	if cli := c.clients[to]; cli != nil {
		c.mu.Unlock()
		return cli, false, nil
	}
	addr, ok := c.addrs[to]
	c.mu.Unlock()
	if !ok {
		return nil, false, errUnreachable
	}

	d := net.Dialer{Timeout: time.Second}
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, false, err
	}
	cli = rpc.NewClient(nc)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		cli.Close()
		return nil, false, rpc.ErrShutdown
	}
	if existing := c.clients[to]; existing != nil {
		cli.Close() // someone else dialled first
		return existing, false, nil
	}
	c.clients[to] = cli
	return cli, true, nil
}

// drop forgets a client if it's still the cached one, so the next call dials.
func (c *peerClient) drop(to int, cli *rpc.Client) {
	c.mu.Lock()
	if c.clients[to] == cli {
		delete(c.clients, to)
	}
	c.mu.Unlock()
	cli.Close()
}

func (c *peerClient) close() {
	c.mu.Lock()
	c.closed = true
	clients := c.clients
	c.clients = map[int]*rpc.Client{}
	c.mu.Unlock()
	for _, cli := range clients {
		cli.Close()
	}
}

// RaftService exposes a Raft node's handlers over net/rpc. It's exported
// because net/rpc only serves exported types and methods.
type RaftService struct{ Node *raft.Node }

func (r *RaftService) RequestVote(a *raft.RequestVoteArgs, reply *raft.RequestVoteReply) error {
	r.Node.HandleRequestVote(a, reply)
	return nil
}

func (r *RaftService) AppendEntries(a *raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) error {
	r.Node.HandleAppendEntries(a, reply)
	return nil
}

// raftTransport is the raft.Transport over the peer client.
type raftTransport struct{ c *peerClient }

func newRaftTransport(c *peerClient) raft.Transport { return &raftTransport{c: c} }

func (t *raftTransport) RequestVote(ctx context.Context, to int, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	r := new(raft.RequestVoteReply)
	if err := t.c.call(ctx, to, "Raft.RequestVote", a, r); err != nil {
		return nil, err
	}
	return r, nil
}

func (t *raftTransport) AppendEntries(ctx context.Context, to int, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	r := new(raft.AppendEntriesReply)
	if err := t.c.call(ctx, to, "Raft.AppendEntries", a, r); err != nil {
		return nil, err
	}
	return r, nil
}
