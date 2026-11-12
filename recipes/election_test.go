package recipes

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

type candidate struct {
	c    *client.Client
	e    *Candidate
	id   string
	lead chan error
}

// campaign starts n candidates, each on its own client, all campaigning.
func campaign(t *testing.T, cl *cluster.InProcess, n int, opts ...client.Option) []*candidate {
	t.Helper()
	var out []*candidate
	for i := range n {
		c := clientOn(t, cl, i, opts...)
		cand := &candidate{c: c, id: fmt.Sprintf("cand-%d", i), lead: make(chan error, 1)}
		cand.e = NewCandidate(c, "/election", cand.id)
		go func() { cand.lead <- cand.e.Campaign(ctxT(t)) }()
		out = append(out, cand)
	}
	return out
}

// waitLeader waits for exactly one of cands to win and returns it.
func waitLeader(t *testing.T, cands []*candidate, within time.Duration) *candidate {
	t.Helper()
	deadline := time.After(within)
	var winner *candidate
	for winner == nil {
		for _, cand := range cands {
			select {
			case err := <-cand.lead:
				tu.NoErr(t, err)
				winner = cand
			default:
			}
		}
		if winner == nil {
			select {
			case <-deadline:
				t.Fatal("nobody became leader")
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	// Nobody else may win alongside it.
	time.Sleep(200 * time.Millisecond)
	for _, cand := range cands {
		if cand == winner {
			continue
		}
		select {
		case <-cand.lead:
			t.Fatalf("%s and %s both became leader", winner.id, cand.id)
		default:
		}
	}
	return winner
}

func TestElectionSingleLeader(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	cands := campaign(t, cl, 3)
	leader := waitLeader(t, cands, 5*time.Second)
	for _, cand := range cands {
		tu.NoErr(t, cand.c.Sync(ctxT(t), "/election"))
		got, err := cand.e.Leader(ctxT(t))
		tu.NoErr(t, err)
		tu.Eq(t, got, leader.id)
	}
}

func TestElectionFailover(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	const timeout = 2 * time.Second
	cands := campaign(t, cl, 3, client.WithSessionTimeout(timeout))
	first := waitLeader(t, cands, 5*time.Second)

	var rest []*candidate
	for _, cand := range cands {
		if cand != first {
			rest = append(rest, cand)
		}
	}
	first.c.Abandon()
	second := waitLeader(t, rest, timeout+time.Second+500*time.Millisecond)

	observer := rest[0]
	if observer == second {
		observer = rest[1]
	}
	got, err := observer.e.Leader(ctxT(t))
	tu.NoErr(t, err)
	tu.Eq(t, got, second.id)
}

func TestResignHandsOver(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	cands := campaign(t, cl, 2)
	first := waitLeader(t, cands, 5*time.Second)
	other := cands[0]
	if other == first {
		other = cands[1]
	}
	start := time.Now()
	tu.NoErr(t, first.e.Resign(ctxT(t)))
	select {
	case err := <-other.lead:
		tu.NoErr(t, err)
		if took := time.Since(start); took > 500*time.Millisecond {
			t.Fatalf("handover took %v", took)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the other candidate never took over after Resign")
	}
}

func TestResignCanBeRetried(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	cands := campaign(t, cl, 2)
	first := waitLeader(t, cands, 5*time.Second)
	other := cands[0]
	if other == first {
		other = cands[1]
	}

	dead, cancel := context.WithCancel(context.Background())
	cancel()
	if err := first.e.Resign(dead); err == nil {
		t.Fatal("Resign with a cancelled ctx said it worked")
	}
	tu.NoErr(t, first.e.Resign(ctxT(t)))
	select {
	case err := <-other.lead:
		tu.NoErr(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("the other candidate never took over after the retried Resign")
	}
}
