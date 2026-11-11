package server

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
)

// Consensus is what the server needs from Raft. *raft.Node satisfies it, and
// so does DevLog, the single-node stand-in used before Raft is ready.
type Consensus interface {
	Propose(data []byte) (index, term uint64, err error)
	ApplyCh() <-chan raft.ApplyMsg
	Status() raft.Status
	Stop()
}

// TestHooks let tests reach things that are otherwise impossible to provoke.
//
// DropResponseAfterApply makes the server close the connection instead of
// answering, after the write has been applied, so the client has to retry a
// write that already happened.
//
// StallWriter makes a connection's writer goroutine stop writing, like a
// client whose socket is stuck. Without it the kernel's socket buffers would
// soak up thousands of frames and the slow-consumer test would test nothing.
type TestHooks struct {
	DropResponseAfterApply func(op proto.OpCode) bool
	StallWriter            func(sessionID int64) bool
}

// Config is everything one server needs. DefaultConfig fills in the values
// from the plan; tests override the listeners, the consensus and the hooks.
type Config struct {
	ID         int
	PeerAddrs  map[int]string // every server's peer address, including ours
	ClientAddr string
	DataDir    string
	Fsync      bool

	Heartbeat, ElectionMin, ElectionMax time.Duration

	SessionTimeoutMin, SessionTimeoutMax time.Duration
	TouchInterval, ExpiryTick            time.Duration
	ProposeTimeout, CatchUpWait          time.Duration

	// Pre-created listeners, so tests can pick free ports. When nil the
	// server listens on PeerAddrs[ID] and ClientAddr.
	PeerListener, ClientListener net.Listener
	// PeerFilter, when set, decides which peers we may talk to. Tests use
	// it to partition servers.
	PeerFilter func(to int) bool
	// Consensus replaces the Raft node the server would otherwise build.
	Consensus Consensus
	// Storage is the Raft storage to use instead of opening DataDir. The
	// in-process cluster passes one so a restarted server keeps its log.
	Storage raft.Storage
	Hooks   *TestHooks
	Logger  *slog.Logger
}

// DefaultConfig returns the numbers from section 2 of the plan for server 1.
func DefaultConfig() Config {
	home, _ := os.UserHomeDir()
	return Config{
		ID:                1,
		PeerAddrs:         map[int]string{1: "127.0.0.1:7001"},
		ClientAddr:        "127.0.0.1:8001",
		DataDir:           filepath.Join(home, ".zkdata", "1"),
		Fsync:             true,
		Heartbeat:         50 * time.Millisecond,
		ElectionMin:       250 * time.Millisecond,
		ElectionMax:       500 * time.Millisecond,
		SessionTimeoutMin: 2 * time.Second,
		SessionTimeoutMax: 60 * time.Second,
		TouchInterval:     250 * time.Millisecond,
		ExpiryTick:        100 * time.Millisecond,
		ProposeTimeout:    3 * time.Second,
		CatchUpWait:       time.Second,
	}
}

func (c *Config) validate() error {
	if c.ID <= 0 {
		return fmt.Errorf("server: bad id %d", c.ID)
	}
	if c.Consensus == nil {
		if _, ok := c.PeerAddrs[c.ID]; !ok && c.PeerListener == nil {
			return fmt.Errorf("server: PeerAddrs %v has no entry for our id %d", c.PeerAddrs, c.ID)
		}
		for id := range c.PeerAddrs {
			if id <= 0 {
				return fmt.Errorf("server: bad peer id %d", id)
			}
		}
	}
	if c.ClientAddr == "" && c.ClientListener == nil {
		return errors.New("server: no ClientAddr and no ClientListener")
	}
	for name, d := range map[string]time.Duration{
		"Heartbeat": c.Heartbeat, "ElectionMin": c.ElectionMin, "ElectionMax": c.ElectionMax,
		"SessionTimeoutMin": c.SessionTimeoutMin, "SessionTimeoutMax": c.SessionTimeoutMax,
		"TouchInterval": c.TouchInterval, "ExpiryTick": c.ExpiryTick,
		"ProposeTimeout": c.ProposeTimeout, "CatchUpWait": c.CatchUpWait,
	} {
		if d <= 0 {
			return fmt.Errorf("server: %s must be positive", name)
		}
	}
	if c.ElectionMax < c.ElectionMin {
		return errors.New("server: ElectionMax must be >= ElectionMin")
	}
	if c.SessionTimeoutMax < c.SessionTimeoutMin {
		return errors.New("server: SessionTimeoutMax must be >= SessionTimeoutMin")
	}
	return nil
}
