package server

import (
	"net"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// startRaftServer runs a one-node server on real Raft with its log in dir.
func startRaftServer(t *testing.T, dir string) *Server {
	t.Helper()
	peerLn, err := net.Listen("tcp", "127.0.0.1:0")
	tu.NoErr(t, err)
	s := startServer(t, func(c *Config) {
		c.Consensus = nil
		c.DataDir = dir
		c.PeerListener = peerLn
		c.PeerAddrs = map[int]string{1: peerLn.Addr().String()}
	})
	tu.Eventually(t, 3*time.Second, func() bool { return s.Info().Serving }, "the server never started serving")
	return s
}

// A server that restarts must come back with everything it had, read from
// its log on disk.
func TestRestartKeepsDataOnDisk(t *testing.T) {
	dir := t.TempDir()
	s := startRaftServer(t, dir)
	c := newSession(t, s.ClientAddr(), 5000)
	c.mustCreate("/keep", []byte("v"), proto.ModePersistent)
	c.close()
	tu.NoErr(t, s.Close())

	again := startRaftServer(t, dir)
	r := newSession(t, again.ClientAddr(), 5000).get("/keep", false)
	tu.Eq(t, r.Err, proto.OK)
	tu.Eq(t, string(r.Data), "v")
}

func TestNewNeedsDataDirForRaft(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DataDir = ""
	if _, err := New(cfg); err == nil {
		t.Fatal("New accepted a Raft server with no data dir")
	}
}
