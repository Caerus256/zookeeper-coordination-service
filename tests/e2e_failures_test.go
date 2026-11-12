//go:build e2e

package tests

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
	"github.com/Caerus256/zookeeper-coordination-service/recipes"
)

// cliProc is a running zkcli whose output we can wait on.
type cliProc struct {
	cmd   *exec.Cmd
	mu    sync.Mutex
	lines []string
}

// runCLI starts zkcli talking to servers, in exactly that order.
func runCLI(t *testing.T, servers []string, args ...string) *cliProc {
	t.Helper()
	full := append([]string{"-servers", strings.Join(servers, ","), "-fixed", "-timeout", "2s"}, args...)
	p := &cliProc{cmd: exec.Command(cliBin, full...)}
	out, err := p.cmd.StdoutPipe()
	tu.NoErr(t, err)
	p.cmd.Stderr = p.cmd.Stdout
	tu.NoErr(t, p.cmd.Start())
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			p.mu.Lock()
			p.lines = append(p.lines, sc.Text())
			p.mu.Unlock()
		}
	}()
	go p.cmd.Wait()
	t.Cleanup(p.kill)
	return p
}

func (p *cliProc) kill() { p.cmd.Process.Signal(syscall.SIGKILL) }

func (p *cliProc) count(substr string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, l := range p.lines {
		if strings.Contains(l, substr) {
			n++
		}
	}
	return n
}

func (p *cliProc) output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Join(p.lines, "\n")
}

func (p *cliProc) waitFor(t *testing.T, substr string, d time.Duration) {
	t.Helper()
	tu.Eventually(t, d, func() bool { return p.count(substr) > 0 },
		fmt.Sprintf("zkcli never printed %q; output so far:\n%s", substr, p.output()))
}

// orderFrom lists the client addresses starting with server id.
func orderFrom(procs *cluster.Procs, id int) []string {
	addrs := procs.ClientAddrs()
	k := id - 1
	return append(append([]string{}, addrs[k:]...), addrs[:k]...)
}

// pinnedTo connects a client that starts with server id.
func pinnedTo(t *testing.T, procs *cluster.Procs, id int) *client.Client {
	t.Helper()
	c, err := client.Connect(ctxFor(t, 15*time.Second), orderFrom(procs, id), client.WithFixedOrder())
	tu.NoErr(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

func follower(procs *cluster.Procs, leader int) int { return leader%len(procs.Servers) + 1 }

// D1: a client keeps writing through a follower while the leader is
// killed. Writes stall for a moment and carry on under a new leader.
func TestE2ELeaderCrash(t *testing.T) {
	procs := startCluster(t, 3)
	leader, err := procs.WaitLeader(ctxFor(t, 10*time.Second))
	tu.NoErr(t, err)
	before, err := procs.Info(ctxFor(t, 5*time.Second), leader)
	tu.NoErr(t, err)

	c := pinnedTo(t, procs, follower(procs, leader))
	_, err = c.Create(ctxFor(t, 10*time.Second), "/d1", nil, client.Persistent)
	tu.NoErr(t, err)

	stop := make(chan struct{})
	var mu sync.Mutex
	var done []time.Time
	writer := make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				writer <- nil
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := c.SetData(ctx, "/d1", fmt.Appendf(nil, "%d", i), -1)
			cancel()
			if err != nil {
				writer <- err
				return
			}
			mu.Lock()
			done = append(done, time.Now())
			mu.Unlock()
		}
	}()

	time.Sleep(500 * time.Millisecond)
	tu.NoErr(t, procs.Kill(leader))
	time.Sleep(2 * time.Second)
	close(stop)
	tu.NoErr(t, <-writer)

	mu.Lock()
	defer mu.Unlock()
	var gap time.Duration
	for i := 1; i < len(done); i++ {
		gap = max(gap, done[i].Sub(done[i-1]))
	}
	if gap >= 3*time.Second {
		t.Fatalf("writes stopped for %v when the leader died", gap)
	}
	t.Logf("%d writes, longest gap %v", len(done), gap)

	next, err := procs.WaitLeader(ctxFor(t, 10*time.Second))
	tu.NoErr(t, err)
	after, err := procs.Info(ctxFor(t, 5*time.Second), next)
	tu.NoErr(t, err)
	if after.Term <= before.Term {
		t.Fatalf("new leader's term %d isn't above the old one's %d", after.Term, before.Term)
	}
}

// D2: a follower misses 200 writes while it's down and catches up when it
// comes back.
func TestE2EFollowerRestart(t *testing.T) {
	procs := startCluster(t, 3)
	leader, err := procs.WaitLeader(ctxFor(t, 10*time.Second))
	tu.NoErr(t, err)
	down := follower(procs, leader)
	tu.NoErr(t, procs.Kill(down))

	c := pinnedTo(t, procs, leader)
	tu.NoErr(t, c.EnsurePath(ctxFor(t, 10*time.Second), "/d2"))
	for i := range 200 {
		_, err := c.Create(ctxFor(t, 10*time.Second), fmt.Sprintf("/d2/n%03d", i), nil, client.Persistent)
		tu.NoErr(t, err)
	}

	tu.NoErr(t, procs.Restart(down))
	tu.NoErr(t, procs.WaitConverged(ctxFor(t, 15*time.Second)))
	kids, _, err := pinnedTo(t, procs, down).Children(ctxFor(t, 10*time.Second), "/d2")
	tu.NoErr(t, err)
	tu.Eq(t, len(kids), 200)
}

// D3: a client holding an ephemeral node is killed. Once its session
// expires, the node is gone on every server and a watcher hears about it.
func TestE2ESessionExpiry(t *testing.T) {
	procs := startCluster(t, 3)
	c := pinnedTo(t, procs, 2)
	tu.NoErr(t, c.EnsurePath(ctxFor(t, 10*time.Second), "/app"))

	holder := runCLI(t, orderFrom(procs, 1), "hold", "/app/w1", "worker one")
	holder.waitFor(t, "holding /app/w1", 10*time.Second)
	kids, _, ch, err := c.ChildrenW(ctxFor(t, 10*time.Second), "/app")
	tu.NoErr(t, err)
	tu.Eq(t, kids, []string{"w1"})

	holder.kill()
	killed := time.Now()
	select {
	case ev := <-ch:
		t.Logf("watcher got %v %s %v after the kill", ev.Type, ev.Path, time.Since(killed))
	case <-time.After(2*time.Second + 4*time.Second):
		t.Fatal("the watcher never heard that the ephemeral node went away")
	}
	for id := 1; id <= 3; id++ {
		kids, _, err := pinnedTo(t, procs, id).Children(ctxFor(t, 10*time.Second), "/app")
		tu.NoErr(t, err)
		if len(kids) != 0 {
			t.Fatalf("server %d still lists %v under /app", id, kids)
		}
	}
}

// D4: the server a client is connected to dies. The client moves to
// another server with the same session, so its ephemeral node survives.
func TestE2EReconnect(t *testing.T) {
	procs := startCluster(t, 3)
	c := pinnedTo(t, procs, 1)
	tu.NoErr(t, c.EnsurePath(ctxFor(t, 10*time.Second), "/app"))

	holder := runCLI(t, orderFrom(procs, 2), "hold", "/app/w1")
	holder.waitFor(t, "holding /app/w1", 10*time.Second)
	session := strings.Fields(holder.output()[strings.Index(holder.output(), "session"):])[1]

	tu.NoErr(t, procs.Kill(2))
	holder.waitFor(t, "is connected", 10*time.Second)
	if holder.count("session "+session+" is connected") == 0 {
		t.Fatalf("reconnected with a different session than %s:\n%s", session, holder.output())
	}
	time.Sleep(2 * 2 * time.Second) // two session timeouts
	ok, _, err := c.Exists(ctxFor(t, 10*time.Second), "/app/w1")
	tu.NoErr(t, err)
	tu.Eq(t, ok, true)
}

// D5: three processes want a lock; the holder is killed and exactly one of
// the others gets it.
func TestE2ELockHandoff(t *testing.T) {
	procs := startCluster(t, 3)
	var ps []*cliProc
	for i := 1; i <= 3; i++ {
		ps = append(ps, runCLI(t, orderFrom(procs, i), "lock", "-dir", "/locks/d5", "-id", fmt.Sprint("p", i), "-hold", "0"))
	}
	holder := waitOne(t, ps, "ACQUIRED", 10*time.Second)
	holder.kill()
	killed := time.Now()

	var rest []*cliProc
	for _, p := range ps {
		if p != holder {
			rest = append(rest, p)
		}
	}
	waitOne(t, rest, "ACQUIRED", 2*time.Second+2*time.Second)
	t.Logf("handoff took %v", time.Since(killed))
	time.Sleep(time.Second)
	if n := rest[0].count("ACQUIRED") + rest[1].count("ACQUIRED"); n != 1 {
		t.Fatalf("%d processes acquired the lock after the holder died", n)
	}
}

// D6: three candidates; the leader is killed and exactly one other takes over.
func TestE2EElection(t *testing.T) {
	procs := startCluster(t, 3)
	var ps []*cliProc
	for i := 1; i <= 3; i++ {
		ps = append(ps, runCLI(t, orderFrom(procs, i), "elect", "-dir", "/election/d6", "-id", fmt.Sprint("cand", i)))
	}
	first := waitOne(t, ps, "is LEADER", 10*time.Second)
	first.kill()

	var rest []*cliProc
	for _, p := range ps {
		if p != first {
			rest = append(rest, p)
		}
	}
	second := waitOne(t, rest, "is LEADER", 2*time.Second+2*time.Second)
	id := strings.Fields(second.output()[strings.LastIndex(second.output(), "cand"):])[0]

	c := pinnedTo(t, procs, 1)
	tu.NoErr(t, c.Sync(ctxFor(t, 10*time.Second), "/election/d6"))
	got, err := recipes.NewCandidate(c, "/election/d6", "observer").Leader(ctxFor(t, 10*time.Second))
	tu.NoErr(t, err)
	tu.Eq(t, got, id)
}

// D7: with two of three servers down nothing can be written, and the one
// left stops serving. Bringing one back brings the service back.
func TestE2EMajorityLoss(t *testing.T) {
	procs := startCluster(t, 3)
	c, err := client.Connect(ctxFor(t, 10*time.Second), procs.ClientAddrs())
	tu.NoErr(t, err)
	defer c.Close()
	_, err = c.Create(ctxFor(t, 10*time.Second), "/d7", nil, client.Persistent)
	tu.NoErr(t, err)

	tu.NoErr(t, procs.Kill(1))
	tu.NoErr(t, procs.Kill(2))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, err = c.SetData(ctx, "/d7", []byte("lost"), -1)
	cancel()
	if !errors.Is(err, client.ErrConnectionLoss) {
		t.Fatalf("a write with no majority returned %v, want ErrConnectionLoss", err)
	}
	tu.Eventually(t, 2*time.Second, func() bool {
		info, err := procs.Info(ctxFor(t, time.Second), 3)
		return err == nil && !info.Serving
	}, "the last server is still serving without a majority")

	tu.NoErr(t, procs.Restart(1))
	_, err = c.SetData(ctxFor(t, 15*time.Second), "/d7", []byte("back"), -1)
	tu.NoErr(t, err)
}

// waitOne waits until exactly one of ps has printed substr and returns it.
func waitOne(t *testing.T, ps []*cliProc, substr string, d time.Duration) *cliProc {
	t.Helper()
	var hit *cliProc
	tu.Eventually(t, d, func() bool {
		n := 0
		for _, p := range ps {
			if p.count(substr) > 0 {
				hit = p
				n++
			}
		}
		if n > 1 {
			t.Fatalf("%d processes printed %q at once", n, substr)
		}
		return n == 1
	}, fmt.Sprintf("no process printed %q", substr))
	return hit
}
