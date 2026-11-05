package raft

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"
)

// The timings from the plan, so the tests run Raft the way we'll really run it.
const (
	simHeartbeat   = 50 * time.Millisecond
	simElectionMin = 250 * time.Millisecond
	simElectionMax = 500 * time.Millisecond
)

var errSimUnreachable = errors.New("sim: peer unreachable")

// testLogger stays quiet unless RAFT_DEBUG is set, which helps when a test
// fails and you want to see what the nodes were doing.
func testLogger() *slog.Logger {
	if os.Getenv("RAFT_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// simNetwork connects Raft nodes inside one test process. Nodes can be cut
// off on their own or split into groups, and an unreliable network drops and
// delays messages.
type simNetwork struct {
	mu             sync.Mutex
	nodes          map[int]*Node
	disconnected   map[int]bool
	group          map[int]int // nodes only reach others in the same group
	reliable       bool
	longReordering bool
}

func newSimNetwork() *simNetwork {
	return &simNetwork{nodes: map[int]*Node{}, disconnected: map[int]bool{}, group: map[int]int{}, reliable: true}
}

// Register makes node reachable as id. A nil node means it crashed.
func (n *simNetwork) Register(id int, node *Node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if node == nil {
		delete(n.nodes, id)
	} else {
		n.nodes[id] = node
	}
}

func (n *simNetwork) Disconnect(id int) { n.mu.Lock(); n.disconnected[id] = true; n.mu.Unlock() }
func (n *simNetwork) Connect(id int)    { n.mu.Lock(); delete(n.disconnected, id); n.mu.Unlock() }

// Partition splits the nodes into groups that can't talk to each other.
func (n *simNetwork) Partition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[int]int{}
	for g, ids := range groups {
		for _, id := range ids {
			n.group[id] = g + 1
		}
	}
}

func (n *simNetwork) Heal() { n.mu.Lock(); n.group = map[int]int{}; n.mu.Unlock() }

func (n *simNetwork) SetReliable(r bool)       { n.mu.Lock(); n.reliable = r; n.mu.Unlock() }
func (n *simNetwork) SetLongReordering(b bool) { n.mu.Lock(); n.longReordering = b; n.mu.Unlock() }

// reachable must be called with n.mu held.
func (n *simNetwork) reachable(from, to int) bool {
	return !n.disconnected[from] && !n.disconnected[to] && n.group[from] == n.group[to] && n.nodes[to] != nil
}

func (n *simNetwork) isDisconnected(id int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.disconnected[id]
}

// Transport returns the transport that node `from` sends with.
func (n *simNetwork) Transport(from int) Transport { return &simTransport{net: n, from: from} }

type simTransport struct {
	net  *simNetwork
	from int
}

func (s *simTransport) RequestVote(ctx context.Context, to int, a *RequestVoteArgs) (*RequestVoteReply, error) {
	args, reply := *a, &RequestVoteReply{}
	if err := s.net.deliver(ctx, s.from, to, func(n *Node) { n.HandleRequestVote(&args, reply) }); err != nil {
		return nil, err
	}
	return reply, nil
}

func (s *simTransport) AppendEntries(ctx context.Context, to int, a *AppendEntriesArgs) (*AppendEntriesReply, error) {
	// Copy the entries so the two nodes never share memory, like on a real network.
	args, reply := *a, &AppendEntriesReply{}
	args.Entries = cloneEntries(a.Entries)
	if err := s.net.deliver(ctx, s.from, to, func(n *Node) { n.HandleAppendEntries(&args, reply) }); err != nil {
		return nil, err
	}
	return reply, nil
}

// deliver runs handler on the receiving node the way a real network would:
// maybe late, maybe not at all, and never if the two nodes can't reach each
// other. A lost reply still means the receiver may have acted on the request.
func (n *simNetwork) deliver(ctx context.Context, from, to int, handler func(*Node)) error {
	n.mu.Lock()
	ok, reliable, reorder, node := n.reachable(from, to), n.reliable, n.longReordering, n.nodes[to]
	n.mu.Unlock()
	if !ok {
		return errSimUnreachable
	}
	if !reliable {
		if !sleepCtx(ctx, time.Duration(rand.IntN(27))*time.Millisecond) {
			return ctx.Err()
		}
		if rand.IntN(10) == 0 {
			return errSimUnreachable // request lost
		}
	}

	handler(node)

	n.mu.Lock()
	ok = n.reachable(from, to)
	n.mu.Unlock()
	if !ok || (!reliable && rand.IntN(10) == 0) {
		return errSimUnreachable // reply lost
	}
	if reorder && rand.IntN(3) == 0 {
		if !sleepCtx(ctx, 200*time.Millisecond+time.Duration(rand.IntN(2000))*time.Millisecond) {
			return ctx.Err()
		}
	}
	return ctx.Err()
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// simCluster runs n Raft nodes on a simNetwork. In the background it checks
// that no term ever has two leaders.
type simCluster struct {
	t   *testing.T
	net *simNetwork
	n   int

	mu         sync.Mutex
	nodes      map[int]*Node // running nodes
	storage    map[int]*MemStorage
	leaders    map[uint64]int // term -> the leader we saw in it
	violations map[uint64]bool

	stopMonitor  chan struct{}
	monitorDone  chan struct{}
	shutdownOnce sync.Once
}

func newSimCluster(t *testing.T, n int, reliable bool) *simCluster {
	t.Helper()
	c := &simCluster{
		t: t, net: newSimNetwork(), n: n,
		nodes: map[int]*Node{}, storage: map[int]*MemStorage{},
		leaders: map[uint64]int{}, violations: map[uint64]bool{},
		stopMonitor: make(chan struct{}), monitorDone: make(chan struct{}),
	}
	c.net.SetReliable(reliable)
	for id := 1; id <= n; id++ {
		c.storage[id] = NewMemStorage()
		c.start(id)
	}
	go c.monitor()
	t.Cleanup(c.shutdown)
	return c
}

func (c *simCluster) peers() []int {
	ids := make([]int, c.n)
	for i := range ids {
		ids[i] = i + 1
	}
	return ids
}

func (c *simCluster) start(id int) {
	node, err := New(Config{
		ID: id, Peers: c.peers(),
		Transport: c.net.Transport(id), Storage: c.storage[id],
		HeartbeatInterval: simHeartbeat, ElectionTimeoutMin: simElectionMin, ElectionTimeoutMax: simElectionMax,
		Logger: testLogger(),
	})
	if err != nil {
		c.t.Fatalf("starting node %d: %v", id, err)
	}
	c.mu.Lock()
	c.nodes[id] = node
	c.mu.Unlock()
	c.net.Register(id, node)
	node.Start()
}

// Crash stops a node. Its storage is kept, like a disk surviving a crash.
func (c *simCluster) Crash(id int) {
	c.mu.Lock()
	node := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	c.net.Register(id, nil)
	if node != nil {
		node.Stop()
	}
}

// Restart crashes a node if it's running and starts it again from its storage.
func (c *simCluster) Restart(id int) {
	c.Crash(id)
	c.start(id)
}

func (c *simCluster) Disconnect(id int)         { c.net.Disconnect(id) }
func (c *simCluster) Connect(id int)            { c.net.Connect(id) }
func (c *simCluster) Partition(groups ...[]int) { c.net.Partition(groups...) }
func (c *simCluster) Heal()                     { c.net.Heal() }

func (c *simCluster) node(id int) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// connected returns the running nodes that aren't cut off by Disconnect.
func (c *simCluster) connected() map[int]*Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[int]*Node{}
	for id, node := range c.nodes {
		if !c.net.isDisconnected(id) {
			out[id] = node
		}
	}
	return out
}

func (c *simCluster) running() map[int]*Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[int]*Node, len(c.nodes))
	for id, node := range c.nodes {
		out[id] = node
	}
	return out
}

// monitor samples every node often and remembers who led each term. Two
// different leaders in one term breaks Raft's election safety.
func (c *simCluster) monitor() {
	defer close(c.monitorDone)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-c.stopMonitor:
			return
		case <-tick.C:
			for id, node := range c.running() {
				c.recordLeader(id, node.Status())
			}
		}
	}
}

func (c *simCluster) recordLeader(id int, st Status) {
	if st.Role != Leader {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, seen := c.leaders[st.Term]
	if !seen {
		c.leaders[st.Term] = id
	} else if prev != id && !c.violations[st.Term] {
		c.violations[st.Term] = true
		c.t.Errorf("term %d has two leaders: %d and %d", st.Term, prev, id)
	}
}

// shutdown stops the monitor and every node. Tests may call it themselves;
// the cleanup call after that does nothing.
func (c *simCluster) shutdown() {
	c.shutdownOnce.Do(func() {
		close(c.stopMonitor)
		<-c.monitorDone
		for id := range c.running() {
			c.Crash(id)
		}
	})
}

// CheckOneLeader waits for a leader among the connected nodes and returns it.
// It fails if a term has two leaders or nobody wins within 3 seconds.
func (c *simCluster) CheckOneLeader() int {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		byTerm := map[uint64][]int{}
		for id, node := range c.connected() {
			if st := node.Status(); st.Role == Leader {
				byTerm[st.Term] = append(byTerm[st.Term], id)
			}
		}
		var newest uint64
		for term, ids := range byTerm {
			if len(ids) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ids), ids)
			}
			newest = max(newest, term)
		}
		if len(byTerm) > 0 {
			return byTerm[newest][0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no leader was elected")
	return 0
}

// CheckNoLeader fails if any connected node thinks it's the leader.
func (c *simCluster) CheckNoLeader() {
	c.t.Helper()
	for id, node := range c.connected() {
		if st := node.Status(); st.Role == Leader {
			c.t.Fatalf("node %d is leader in term %d, but there should be no leader", id, st.Term)
		}
	}
}

// CheckTerms waits up to a second for every connected node to agree on the
// term and returns it.
func (c *simCluster) CheckTerms() uint64 {
	c.t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		terms := map[uint64]bool{}
		var term uint64
		for _, node := range c.connected() {
			term = node.Status().Term
			terms[term] = true
		}
		if len(terms) == 1 {
			return term
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("nodes don't agree on the term: %v", terms)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
