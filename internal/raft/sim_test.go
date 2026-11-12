package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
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
	appendCalls    atomic.Int64 // every AppendEntries sent, delivered or not
}

// AppendCount is how many AppendEntries RPCs have been sent so far.
func (n *simNetwork) AppendCount() int64 { return n.appendCalls.Load() }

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
	s.net.appendCalls.Add(1)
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
	storage    map[int]Storage
	diskDir    string         // set when nodes keep their log in real files
	leaders    map[uint64]int // term -> the leader we saw in it
	violations map[uint64]bool

	// What each running node has applied, and the first data anyone applied
	// at each index. Every node must apply the same thing at the same index.
	applied     map[int]map[uint64][]byte
	lastApplied map[int]uint64
	committed   map[uint64][]byte
	collectors  map[int]chan struct{} // closing one stops that node's collector
	collected   map[int]chan struct{} // closed when the collector has stopped

	stopMonitor  chan struct{}
	monitorDone  chan struct{}
	shutdownOnce sync.Once
}

func newSimCluster(t *testing.T, n int, reliable bool) *simCluster {
	return newSimClusterStorage(t, n, reliable, "")
}

// newSimClusterOnDisk keeps each node's log in a FileStorage under a temp
// dir. A crash closes the file and a restart reads it back from disk.
func newSimClusterOnDisk(t *testing.T, n int, reliable bool) *simCluster {
	return newSimClusterStorage(t, n, reliable, t.TempDir())
}

func newSimClusterStorage(t *testing.T, n int, reliable bool, diskDir string) *simCluster {
	t.Helper()
	c := &simCluster{
		t: t, net: newSimNetwork(), n: n,
		nodes: map[int]*Node{}, storage: map[int]Storage{}, diskDir: diskDir,
		leaders: map[uint64]int{}, violations: map[uint64]bool{},
		applied: map[int]map[uint64][]byte{}, lastApplied: map[int]uint64{}, committed: map[uint64][]byte{},
		collectors: map[int]chan struct{}{}, collected: map[int]chan struct{}{},
		stopMonitor: make(chan struct{}), monitorDone: make(chan struct{}),
	}
	c.net.SetReliable(reliable)
	for id := 1; id <= n; id++ {
		if diskDir == "" {
			c.storage[id] = NewMemStorage()
		}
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
	if c.diskDir != "" {
		st, err := OpenFileStorage(filepath.Join(c.diskDir, fmt.Sprint(id)), true)
		if err != nil {
			c.t.Fatalf("opening node %d's log: %v", id, err)
		}
		c.storage[id] = st
	}
	node, err := New(Config{
		ID: id, Peers: c.peers(),
		Transport: c.net.Transport(id), Storage: c.storage[id],
		HeartbeatInterval: simHeartbeat, ElectionTimeoutMin: simElectionMin, ElectionTimeoutMax: simElectionMax,
		Logger: testLogger(),
	})
	if err != nil {
		c.t.Fatalf("starting node %d: %v", id, err)
	}
	quit, done := make(chan struct{}), make(chan struct{})
	c.mu.Lock()
	c.nodes[id] = node
	// A restarted node applies its log again from the start.
	c.applied[id], c.lastApplied[id] = map[uint64][]byte{}, 0
	c.collectors[id], c.collected[id] = quit, done
	c.mu.Unlock()
	go c.collect(id, node, quit, done)
	c.net.Register(id, node)
	node.Start()
}

// Crash stops a node. Its storage is kept, like a disk surviving a crash.
func (c *simCluster) Crash(id int) {
	c.mu.Lock()
	node, quit, done := c.nodes[id], c.collectors[id], c.collected[id]
	delete(c.nodes, id)
	delete(c.collectors, id)
	c.mu.Unlock()
	c.net.Register(id, nil)
	if node != nil {
		node.Stop()
		close(quit)
		<-done
		if c.diskDir != "" {
			c.storage[id].Close() // the OS closes the file when a process dies
		}
	}
}

// collect reads one node's ApplyCh and checks what it applies.
func (c *simCluster) collect(id int, node *Node, quit, done chan struct{}) {
	defer close(done)
	for {
		select {
		case <-quit:
			return
		case m := <-node.ApplyCh():
			c.recordApply(id, m)
		}
	}
}

func (c *simCluster) recordApply(id int, m ApplyMsg) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m.Index != c.lastApplied[id]+1 {
		c.t.Errorf("node %d applied index %d right after %d", id, m.Index, c.lastApplied[id])
	}
	c.lastApplied[id] = m.Index
	c.applied[id][m.Index] = m.Data
	if first, ok := c.committed[m.Index]; !ok {
		c.committed[m.Index] = m.Data
	} else if !sameData(first, m.Data) {
		c.t.Errorf("index %d applied as %q somewhere but as %q on node %d", m.Index, first, m.Data, id)
	}
}

// sameData compares entry data, where nil (a leader's no-op) is not the
// same as an empty command.
func sameData(a, b []byte) bool {
	return (a == nil) == (b == nil) && string(a) == string(b)
}

// NCommitted returns how many running nodes have applied index, and what.
func (c *simCluster) NCommitted(index uint64) (int, []byte) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	count, data := 0, []byte(nil)
	for id := range c.nodes {
		d, ok := c.applied[id][index]
		if !ok {
			continue
		}
		if count > 0 && !sameData(d, data) {
			c.t.Fatalf("index %d: nodes applied %q and %q", index, data, d)
		}
		count, data = count+1, d
	}
	return count, data
}

// everApplied reports whether any node ever applied data, at any index.
func (c *simCluster) everApplied(data []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, d := range c.committed {
		if sameData(d, data) {
			return true
		}
	}
	return false
}

// One proposes data on whichever connected node takes it and waits until at
// least expected nodes have applied it. If that doesn't happen within 2s it
// tries again (the node may not really have been the leader), and it gives
// up after 10s.
func (c *simCluster) One(data []byte, expected int) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	next := 0
	for time.Now().Before(deadline) {
		nodes := c.connected()
		ids := slices.Sorted(func(yield func(int) bool) {
			for id := range nodes {
				if !yield(id) {
					return
				}
			}
		})
		var index uint64
		for i := range ids {
			id := ids[(next+i)%len(ids)]
			if idx, _, err := nodes[id].Propose(data); err == nil {
				index, next = idx, (next+i+1)%len(ids)
				break
			}
		}
		if index == 0 {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		for until := time.Now().Add(2 * time.Second); time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
			if n, d := c.NCommitted(index); n >= expected && sameData(d, data) {
				return index
			}
		}
	}
	c.t.Fatalf("One(%q): no agreement within 10s", data)
	return 0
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
