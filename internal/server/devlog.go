package server

import (
	"sync"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
)

// DevLog is a one-server stand-in for Raft: every proposal is committed the
// moment it's made. It exists so the server, sessions and client could be
// built and tested before log replication was ready, and the in-process
// cluster still uses it for n=1.
type DevLog struct {
	mu      sync.Mutex
	cond    *sync.Cond
	pending []raft.ApplyMsg
	last    uint64
	stopped bool
	applyCh chan raft.ApplyMsg
	stop    chan struct{}
	done    chan struct{}
}

func NewDevLog() *DevLog {
	d := &DevLog{
		applyCh: make(chan raft.ApplyMsg, 256),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	d.cond = sync.NewCond(&d.mu)
	go d.pump()
	return d
}

// Propose appends data and queues it for the apply loop. Entries reach
// ApplyCh in index order even when Propose is called from many goroutines.
func (d *DevLog) Propose(data []byte) (index, term uint64, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stopped {
		return 0, 0, raft.ErrNotLeader
	}
	d.last++
	d.pending = append(d.pending, raft.ApplyMsg{Index: d.last, Term: 1, Data: append([]byte(nil), data...)})
	d.cond.Signal()
	return d.last, 1, nil
}

// pump hands pending entries to ApplyCh without holding the mutex while it
// sends, so Propose never waits for the apply loop.
func (d *DevLog) pump() {
	defer close(d.done)
	for {
		d.mu.Lock()
		for len(d.pending) == 0 && !d.stopped {
			d.cond.Wait()
		}
		if d.stopped {
			d.mu.Unlock()
			return
		}
		msg := d.pending[0]
		d.pending = d.pending[1:]
		d.mu.Unlock()
		select {
		case d.applyCh <- msg:
		case <-d.stop:
			return
		}
	}
}

func (d *DevLog) ApplyCh() <-chan raft.ApplyMsg { return d.applyCh }

// Status always says we're the leader of a healthy one-node cluster.
func (d *DevLog) Status() raft.Status {
	d.mu.Lock()
	defer d.mu.Unlock()
	return raft.Status{
		Role: raft.Leader, Term: 1,
		CommitIndex: d.last, LastIndex: d.last, LeaderCommit: d.last,
		LastLeaderContact: time.Now(), QuorumActive: true,
	}
}

// Stop ends the pump. It's safe to call more than once.
func (d *DevLog) Stop() {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return
	}
	d.stopped = true
	close(d.stop)
	d.cond.Broadcast()
	d.mu.Unlock()
	<-d.done
}
