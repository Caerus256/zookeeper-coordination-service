//go:build multiserver

// This file needs Raft log replication (Task 6). Until it lands, the tests
// in here run only with `go test -tags multiserver`; once it does, drop the
// build tag line above and fold TestRaftOverTCPCommits into TestRaftOverTCP.

package server

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func TestRaftOverTCPCommits(t *testing.T) {
	c := newTCPRaftCluster(t, 3)
	leader := c.leader(t, 2*time.Second)

	// Drain the apply channels so a slow reader never holds anything up.
	applied := map[int]chan raft.ApplyMsg{}
	for id, node := range c.nodes {
		applied[id] = make(chan raft.ApplyMsg, 64)
		go func() {
			for msg := range node.ApplyCh() {
				applied[id] <- msg
			}
		}()
	}

	var want [][]byte
	for i := range 5 {
		data := []byte(fmt.Sprintf("entry-%d", i))
		_, _, err := c.nodes[leader].Propose(data)
		tu.NoErr(t, err)
		want = append(want, data)
	}
	for id := range c.nodes {
		var got [][]byte
		deadline := time.After(5 * time.Second)
		for len(got) < len(want) {
			select {
			case msg := <-applied[id]:
				if msg.Data != nil { // skip the leader's no-op
					got = append(got, msg.Data)
				}
			case <-deadline:
				t.Fatalf("node %d applied %d of %d entries", id, len(got), len(want))
			}
		}
		for i := range want {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("node %d entry %d = %q, want %q", id, i, got[i], want[i])
			}
		}
	}
}
