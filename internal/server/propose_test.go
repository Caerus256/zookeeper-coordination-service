package server

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// stallLog is a DevLog that can be told to accept proposals and then never
// commit them, like a leader that dies right after taking a write, and whose
// term can be moved on, like a new election.
type stallLog struct {
	*DevLog
	stall atomic.Bool
	bump  atomic.Uint64
}

func (l *stallLog) Propose(data []byte) (uint64, uint64, error) {
	if l.stall.Load() {
		st := l.Status()
		return st.LastIndex + 1, st.Term, nil // accepted, and then lost
	}
	return l.DevLog.Propose(data)
}

func (l *stallLog) Status() raft.Status {
	st := l.DevLog.Status()
	st.Term += l.bump.Load()
	return st
}

// A write that was accepted in one term and then lost with its leader will
// never be applied. Once the term moves on, the server must say "not ready"
// right away so the client retries (with the same seq, so it's still applied
// once), instead of waiting out the whole ProposeTimeout.
func TestLostWriteFailsFastWhenTermChanges(t *testing.T) {
	log := &stallLog{DevLog: NewDevLog()}
	s := startServer(t, func(cfg *Config) { cfg.Consensus = log })
	c := newSession(t, s.ClientAddr(), 5000)

	log.stall.Store(true)
	xid := c.send(proto.Request{Op: proto.OpCreate, Path: "/lost", Seq: c.nextSeq()})
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	log.bump.Add(1) // a new election started

	r := c.recvResp(xid)
	tu.Eq(t, r.Err, proto.ErrNotReady)
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the server waited %v after the term changed (ProposeTimeout is %v)", took, DefaultConfig().ProposeTimeout)
	}
}
