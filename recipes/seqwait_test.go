package recipes

import (
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func TestSeqOf(t *testing.T) {
	n, err := seqOf("lock-0000000042")
	tu.NoErr(t, err)
	tu.Eq(t, n, int64(42))
	for _, bad := range []string{"lock-", "short", "lock-00000000x2"} {
		if _, err := seqOf(bad); err == nil {
			t.Errorf("seqOf(%q) accepted a bad name", bad)
		}
	}
}

// The node we'd watch is deleted after we listed the children but before
// ExistsW. ExistsW then says it's gone, and we must look again straight
// away instead of waiting for an event that will never come.
func TestPredecessorVanishesBeforeWatch(t *testing.T) {
	// Both clients on the same server: the delete is applied there before
	// it returns, so ExistsW really finds the node gone. On different
	// servers ExistsW might still see it and get woken by the delete event,
	// which doesn't test the "already gone" path at all.
	cl := cluster.NewInProcess(t, 3)
	first := clientOn(t, cl, 0)
	second := clientOn(t, cl, 0)
	a, err := enqueue(ctxT(t), first, "/q", "n-", nil)
	tu.NoErr(t, err)
	b, err := enqueue(ctxT(t), second, "/q", "n-", nil)
	tu.NoErr(t, err)

	testHookBeforeExists = func() {
		testHookBeforeExists = nil
		tu.NoErr(t, first.Delete(ctxT(t), "/q/"+a, -1))
	}
	t.Cleanup(func() { testHookBeforeExists = nil })

	done := make(chan error, 1)
	go func() { done <- waitTurn(ctxT(t), second, "/q", "n-", b) }()
	select {
	case err := <-done:
		tu.NoErr(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("waitTurn kept waiting for a node that was already gone")
	}
}

func TestWaitTurnOwnNodeGone(t *testing.T) {
	cl := cluster.NewInProcess(t, 1)
	c := clientOn(t, cl, 0)
	name, err := enqueue(ctxT(t), c, "/q", "n-", nil)
	tu.NoErr(t, err)
	tu.NoErr(t, c.Delete(ctxT(t), "/q/"+name, -1))
	if err := waitTurn(ctxT(t), c, "/q", "n-", name); err != client.ErrSessionExpired {
		t.Fatalf("waitTurn without our own node returned %v, want ErrSessionExpired", err)
	}
}
