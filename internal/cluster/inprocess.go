package cluster

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
	"github.com/Caerus256/zookeeper-coordination-service/internal/server"
)

// Option changes how NewInProcess builds its servers.
type Option func(*options)

type options struct {
	fsync     bool
	raft      bool
	logger    *slog.Logger
	configure func(*server.Config)
}

// WithFsync turns fsync on (it's off by default to keep tests fast).
func WithFsync() Option { return func(o *options) { o.fsync = true } }

// WithRaft runs real Raft even for a single server, instead of DevLog.
func WithRaft() Option { return func(o *options) { o.raft = true } }

// WithLogger sets the logger every server uses.
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.logger = l } }

// WithConfig lets a test tweak every server's Config (timeouts, hooks).
func WithConfig(f func(*server.Config)) Option { return func(o *options) { o.configure = f } }

// InProcess is a whole ensemble inside one test process, with real TCP
// between servers and clients, so tests can kill, restart and partition
// servers without spawning processes.
type InProcess struct {
	t       testing.TB
	n       int
	baseDir string
	opts    options

	mu          sync.Mutex
	servers     map[int]*server.Server
	storages    map[int]raft.Storage // kept across Restart, like a disk
	peerAddrs   map[int]string
	clientAddrs map[int]string
	groups      map[int]int // partition: a server only reaches its own group
	closed      bool
}

// NewInProcess starts n servers (ids 1..n) and registers their shutdown with
// t.Cleanup, which also checks that no goroutines were leaked.
func NewInProcess(t testing.TB, n int, opts ...Option) *InProcess {
	t.Helper()
	if n < 1 {
		t.Fatalf("cluster: n must be >= 1, got %d", n)
	}
	c := &InProcess{
		t:           t,
		n:           n,
		baseDir:     t.TempDir(),
		servers:     map[int]*server.Server{},
		storages:    map[int]raft.Storage{},
		peerAddrs:   map[int]string{},
		clientAddrs: map[int]string{},
	}
	for _, o := range opts {
		o(&c.opts)
	}
	if c.opts.logger == nil {
		c.opts.logger = quietLogger()
	}

	before := runtime.NumGoroutine()
	t.Cleanup(func() {
		c.Close()
		// Give goroutines that are already on their way out a moment.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && runtime.NumGoroutine() > before+5 {
			time.Sleep(20 * time.Millisecond)
		}
		if after := runtime.NumGoroutine(); after > before+5 {
			t.Errorf("cluster: goroutine leak: %d before, %d after", before, after)
		}
	})

	peerLns := map[int]net.Listener{}
	clientLns := map[int]net.Listener{}
	for id := 1; id <= n; id++ {
		peerLns[id] = listen(t)
		clientLns[id] = listen(t)
		c.peerAddrs[id] = peerLns[id].Addr().String()
		c.clientAddrs[id] = clientLns[id].Addr().String()
	}
	for id := 1; id <= n; id++ {
		c.start(id, peerLns[id], clientLns[id])
	}
	return c
}

func quietLogger() *slog.Logger {
	if os.Getenv("CLUSTER_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func listen(t testing.TB) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

// listenAt rebinds a server's old address. Right after a close the port can
// still be busy for a moment, so it retries briefly.
func listenAt(t testing.TB, addr string) net.Listener {
	t.Helper()
	var err error
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		var ln net.Listener
		if ln, err = net.Listen("tcp", addr); err == nil {
			return ln
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("cluster: can't listen on %s again: %v", addr, err)
	return nil
}

func (c *InProcess) start(id int, peerLn, clientLn net.Listener) {
	c.t.Helper()
	cfg := server.DefaultConfig()
	cfg.ID = id
	cfg.PeerAddrs = c.peerAddrs
	cfg.ClientAddr = c.clientAddrs[id]
	cfg.DataDir = filepath.Join(c.baseDir, fmt.Sprint(id))
	cfg.Fsync = c.opts.fsync
	cfg.PeerListener = peerLn
	cfg.ClientListener = clientLn
	cfg.PeerFilter = func(to int) bool { return c.reachable(id, to) }
	cfg.Logger = c.opts.logger
	if c.n == 1 && !c.opts.raft {
		cfg.Consensus = server.NewDevLog()
	} else {
		c.mu.Lock()
		if c.storages[id] == nil {
			c.storages[id] = raft.NewMemStorage()
		}
		cfg.Storage = c.storages[id]
		c.mu.Unlock()
	}
	if c.opts.configure != nil {
		c.opts.configure(&cfg)
	}
	srv, err := server.New(cfg)
	if err != nil {
		c.t.Fatalf("cluster: server %d: %v", id, err)
	}
	if err := srv.Start(); err != nil {
		c.t.Fatalf("cluster: starting server %d: %v", id, err)
	}
	c.mu.Lock()
	c.servers[id] = srv
	c.mu.Unlock()
}

// reachable is the peer filter: with no partition everyone reaches everyone.
func (c *InProcess) reachable(from, to int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.groups == nil {
		return true
	}
	return c.groups[from] == c.groups[to]
}

// Addrs lists every server's client address, in id order.
func (c *InProcess) Addrs() []string {
	out := make([]string, 0, c.n)
	for id := 1; id <= c.n; id++ {
		out = append(out, c.clientAddrs[id])
	}
	return out
}

// Addr is one server's client address (valid even while it's down).
func (c *InProcess) Addr(id int) string { return c.clientAddrs[id] }

// Server returns a running server, or nil if it's been killed.
func (c *InProcess) Server(id int) *server.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[id]
}

// Info is a running server's status.
func (c *InProcess) Info(id int) proto.ServerInfo {
	s := c.Server(id)
	if s == nil {
		c.t.Fatalf("cluster: server %d is not running", id)
	}
	return s.Info()
}

// live returns the running servers' ids in order.
func (c *InProcess) live() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []int
	for id := 1; id <= c.n; id++ {
		if c.servers[id] != nil {
			ids = append(ids, id)
		}
	}
	return ids
}

// Leader waits for a running server that is leading and serving.
func (c *InProcess) Leader(t testing.TB) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, id := range c.live() {
			if s := c.Server(id); s != nil {
				if info := s.Info(); info.Role == "leader" && info.Serving {
					return id
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("cluster: no leader within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Kill stops a server at once. Its addresses and data stay reserved so it
// can be restarted.
func (c *InProcess) Kill(id int) {
	c.mu.Lock()
	s := c.servers[id]
	delete(c.servers, id)
	c.mu.Unlock()
	if s != nil {
		s.Close()
	}
}

// Restart brings a killed server back on the same addresses with the same
// storage.
func (c *InProcess) Restart(id int) {
	c.t.Helper()
	if c.Server(id) != nil {
		c.t.Fatalf("cluster: server %d is already running", id)
	}
	c.start(id, listenAt(c.t, c.peerAddrs[id]), listenAt(c.t, c.clientAddrs[id]))
}

// Partition splits the servers into groups that can't reach each other.
// A server not named in any group is cut off from everyone.
func (c *InProcess) Partition(groups ...[]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups = map[int]int{}
	for i, g := range groups {
		for _, id := range g {
			c.groups[id] = i + 1
		}
	}
	for id := 1; id <= c.n; id++ {
		if _, ok := c.groups[id]; !ok {
			c.groups[id] = -id
		}
	}
}

// Heal removes the partition.
func (c *InProcess) Heal() {
	c.mu.Lock()
	c.groups = nil
	c.mu.Unlock()
}

// WaitConverged waits until every running server has applied the same log
// prefix, with nothing committed but unapplied, and their digests match.
func (c *InProcess) WaitConverged(t testing.TB) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var last []proto.ServerInfo
	for {
		last = last[:0]
		ok := true
		for _, id := range c.live() {
			s := c.Server(id)
			if s == nil {
				continue
			}
			info := s.Info()
			last = append(last, info)
			if info.LastApplied != info.CommitIndex {
				ok = false
			}
			if info.LastApplied != last[0].LastApplied || info.Digest != last[0].Digest {
				ok = false
			}
		}
		if ok && len(last) > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("cluster: servers did not converge within 10s: %+v", last)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Close stops every server. Cleanup calls it; calling it twice is fine.
func (c *InProcess) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	servers := c.servers
	c.servers = map[int]*server.Server{}
	c.mu.Unlock()
	for _, s := range servers {
		s.Close()
	}
}
