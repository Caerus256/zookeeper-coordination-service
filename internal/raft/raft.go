package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// ErrNotLeader is returned by Propose on any node that isn't the leader.
var ErrNotLeader = errors.New("raft: not the leader")

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

// String gives lowercase names because ServerInfo.Role is compared to "leader".
func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", uint8(r))
}

type Config struct {
	ID    int
	Peers []int // every node in the cluster, including this one
	// Transport and Storage are owned by the caller. Stop doesn't close them.
	Transport          Transport
	Storage            Storage
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	Logger             *slog.Logger
}

func (c Config) validate() error {
	switch {
	case c.Transport == nil:
		return errors.New("raft: Config.Transport is nil")
	case c.Storage == nil:
		return errors.New("raft: Config.Storage is nil")
	case c.HeartbeatInterval <= 0 || c.ElectionTimeoutMin <= 0 || c.ElectionTimeoutMax < c.ElectionTimeoutMin:
		return errors.New("raft: timings must be positive, with ElectionTimeoutMin <= ElectionTimeoutMax")
	}
	seen := map[int]bool{}
	for _, p := range c.Peers {
		if p <= 0 || seen[p] {
			return fmt.Errorf("raft: bad peer list %v (ids start at 1 and can't repeat)", c.Peers)
		}
		seen[p] = true
	}
	if !seen[c.ID] {
		return fmt.Errorf("raft: Peers %v must include our own id %d", c.Peers, c.ID)
	}
	return nil
}

// Status is a snapshot of what the node knows, for the server and for tests.
type Status struct {
	ID                int
	Role              Role
	Term              uint64
	LeaderID          int // 0 if we don't know who leads this term
	CommitIndex       uint64
	LastIndex         uint64
	LeaderCommit      uint64 // the commit index the leader last told us about
	LastLeaderContact time.Time
	QuorumActive      bool // only on the leader: a majority answered recently
}

// ApplyMsg is a committed entry, handed to the server in log order.
type ApplyMsg struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Node is one Raft peer.
type Node struct {
	cfg    Config
	others []int // Peers without us
	logger *slog.Logger
	tick   time.Duration

	mu sync.Mutex
	// These three are saved to storage before we act on them.
	term     uint64
	votedFor int
	log      raftLog
	// Everything else is lost on a crash, which is fine.
	role              Role
	leaderID          int
	commitIndex       uint64
	leaderCommit      uint64
	lastLeaderContact time.Time
	electionDeadline  time.Time
	lastAck           map[int]time.Time // leader only: last reply from each peer
	quorumActive      bool
	stopped           bool

	// Leader only, reset every time we win an election.
	nextIndex  map[int]uint64        // next entry to send each peer
	matchIndex map[int]uint64        // highest entry known to be on each peer
	lastSent   map[int]time.Time     // when we last sent each peer anything
	wake       map[int]chan struct{} // nudges each peer's replicator
	leaderQuit chan struct{}         // closed when we stop being leader

	applyCh   chan ApplyMsg
	applyWake chan struct{} // nudges the applier when commitIndex moves
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	startOnce sync.Once
}

// New loads the saved state and returns a follower. Call Start to run it.
func New(cfg Config) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	hs, entries, err := cfg.Storage.LoadState()
	if err != nil {
		return nil, fmt.Errorf("raft: loading saved state: %w", err)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	// The run loop checks timers this often. A fifth of the heartbeat keeps
	// heartbeats on time without spinning.
	tick := min(max(cfg.HeartbeatInterval/5, time.Millisecond), 10*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:       cfg,
		others:    slices.DeleteFunc(slices.Clone(cfg.Peers), func(p int) bool { return p == cfg.ID }),
		logger:    logger.With("node", cfg.ID),
		tick:      tick,
		term:      hs.Term,
		votedFor:  hs.VotedFor,
		log:       newRaftLog(entries),
		role:      Follower,
		applyCh:   make(chan ApplyMsg, 256),
		applyWake: make(chan struct{}, 1),
		ctx:       ctx,
		cancel:    cancel,
	}
	n.resetElectionTimerLocked(time.Now())
	return n, nil
}

// Start runs the node in the background. Calling it again does nothing.
func (n *Node) Start() {
	n.startOnce.Do(func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.stopped {
			return
		}
		n.resetElectionTimerLocked(time.Now())
		n.wg.Add(2)
		go n.run()
		go n.applier()
	})
}

// Stop shuts the node down and waits for its goroutines. It's safe to call
// more than once.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	n.cancel()
	n.mu.Unlock()
	n.wg.Wait()
}

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:                n.cfg.ID,
		Role:              n.role,
		Term:              n.term,
		LeaderID:          n.leaderID,
		CommitIndex:       n.commitIndex,
		LastIndex:         n.log.lastIndex(),
		LeaderCommit:      n.leaderCommit,
		LastLeaderContact: n.lastLeaderContact,
		QuorumActive:      n.role == Leader && n.quorumActive,
	}
}

// Propose appends data to the log if we're the leader and returns where it
// went. The entry is on disk before it counts towards a majority. Whether it
// commits is reported later, through ApplyCh.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	e := Entry{Index: n.log.lastIndex() + 1, Term: n.term, Data: append([]byte(nil), data...)}
	if err := n.cfg.Storage.Append([]Entry{e}); err != nil {
		return 0, 0, fmt.Errorf("raft: saving entry: %w", err)
	}
	n.log.append(e)
	n.wakeAllLocked()
	n.maybeCommitLocked() // a one-node cluster commits straight away
	return e.Index, e.Term, nil
}

// ApplyCh delivers committed entries in log order.
func (n *Node) ApplyCh() <-chan ApplyMsg { return n.applyCh }

func (n *Node) run() {
	defer n.wg.Done()
	t := time.NewTicker(n.tick)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case now := <-t.C:
			n.onTick(now)
		}
	}
}

func (n *Node) onTick(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role == Leader {
		n.checkQuorumLocked(now)
		if n.role != Leader {
			return
		}
		// Only peers we haven't sent anything to lately need a heartbeat;
		// an AppendEntries with entries counts as one.
		for _, p := range n.others {
			if now.Sub(n.lastSent[p]) >= n.cfg.HeartbeatInterval {
				n.wakeLocked(p)
			}
		}
		return
	}
	if now.After(n.electionDeadline) {
		n.startElectionLocked(now)
	}
}

// HandleAppendEntries answers a leader's AppendEntries: heartbeats, new
// entries, and news about what's committed.
func (n *Node) HandleAppendEntries(a *AppendEntriesArgs, r *AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	r.Term = n.term
	if n.stopped || a.Term < n.term {
		return // a leader from an old term: it'll see our term and step down
	}
	// Raft paper 5.1: a higher term means we're behind. And whoever sends
	// AppendEntries in our own term is the leader, so a candidate gives up.
	if a.Term > n.term || n.role != Follower {
		n.becomeFollowerLocked(a.Term)
	}
	now := time.Now()
	n.leaderID = a.LeaderID
	n.lastLeaderContact = now
	n.leaderCommit = a.LeaderCommit
	// Raft paper 5.2: hearing from the current leader resets the timer.
	n.resetElectionTimerLocked(now)
	r.Term = n.term
	r.Success = n.handleEntriesLocked(a, r)
}

// checkQuorumLocked steps the leader down if a majority hasn't answered for
// a whole election timeout. Without it, a leader cut off from everyone would
// keep serving stale reads forever (CheckQuorum, Raft thesis 6.2).
func (n *Node) checkQuorumLocked(now time.Time) {
	acks := 1 // ourselves
	for _, p := range n.others {
		if now.Sub(n.lastAck[p]) <= n.cfg.ElectionTimeoutMax {
			acks++
		}
	}
	n.quorumActive = acks >= n.majority()
	if !n.quorumActive {
		n.logger.Warn("lost contact with a majority, stepping down", "term", n.term)
		n.becomeFollowerLocked(n.term)
	}
}

// becomeFollowerLocked moves to term (if it's newer) and makes us a follower.
// The election timer is only restarted if we weren't a follower already; a
// follower that just learns of a newer term keeps its timer (Raft paper 5.2).
func (n *Node) becomeFollowerLocked(term uint64) {
	if term > n.term {
		n.term, n.votedFor, n.leaderID = term, 0, 0
		n.persistLocked()
	}
	if n.role != Follower {
		n.logger.Info("now a follower", "term", n.term, "was", n.role)
		if n.role == Leader {
			n.leaderID = 0
			close(n.leaderQuit) // stops this leadership's replicators
		}
		n.role = Follower
		n.resetElectionTimerLocked(time.Now())
	}
	n.quorumActive = false
}

// persistLocked saves the term and vote. If that fails we can't safely go
// on (we might vote twice in a term after a restart), so we crash instead.
func (n *Node) persistLocked() {
	if err := n.cfg.Storage.SaveHardState(HardState{Term: n.term, VotedFor: n.votedFor}); err != nil {
		panic(fmt.Sprintf("raft: node %d can't save its state: %v", n.cfg.ID, err))
	}
}

func (n *Node) majority() int { return len(n.cfg.Peers)/2 + 1 }

// resetElectionTimerLocked picks a new random timeout, so that nodes don't
// keep timing out together and splitting the vote (Raft paper 5.2).
func (n *Node) resetElectionTimerLocked(now time.Time) {
	timeout := n.cfg.ElectionTimeoutMin
	if spread := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin; spread > 0 {
		timeout += rand.N(spread)
	}
	n.electionDeadline = now.Add(timeout)
}

// goRPCLocked runs f in its own goroutine so the mutex is never held during
// an RPC. Stop cancels the context and waits for these goroutines.
func (n *Node) goRPCLocked(f func(ctx context.Context)) {
	if n.stopped {
		return
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin)
		defer cancel()
		f(ctx)
	}()
}
