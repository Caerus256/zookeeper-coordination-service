package recipes

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// Five clients on different servers take turns incrementing a counter that
// lives in the service, with a read and a write per turn. Without mutual
// exclusion, two of them would overwrite each other's increments.
func TestLockMutualExclusion(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	setup := clientOn(t, cl, 0)
	_, err := setup.Create(ctxT(t), "/counter", []byte("0"), client.Persistent)
	tu.NoErr(t, err)

	var holders atomic.Int32
	var wg sync.WaitGroup
	for i := range 5 {
		c := clientOn(t, cl, i)
		m := NewMutex(c, "/locks/counter")
		wg.Go(func() {
			for range 20 {
				if err := m.Lock(ctxT(t)); err != nil {
					t.Errorf("client %d: Lock: %v", i, err)
					return
				}
				if n := holders.Add(1); n != 1 {
					t.Errorf("%d clients hold the lock at once", n)
				}
				data, _, err := c.Get(ctxT(t), "/counter")
				tu.NoErr(t, err)
				n, _ := strconv.Atoi(string(data))
				_, err = c.SetData(ctxT(t), "/counter", []byte(strconv.Itoa(n+1)), -1)
				tu.NoErr(t, err)
				holders.Add(-1)
				if err := m.Unlock(ctxT(t)); err != nil {
					t.Errorf("client %d: Unlock: %v", i, err)
					return
				}
			}
		})
	}
	wg.Wait()

	tu.NoErr(t, setup.Sync(ctxT(t), "/counter"))
	data, _, err := setup.Get(ctxT(t), "/counter")
	tu.NoErr(t, err)
	tu.Eq(t, string(data), "100")
}

// The holder's process dies without unlocking. When its session expires,
// its node goes away and the next waiter gets the lock.
func TestLockHandoffOnHolderExpiry(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	const timeout = 2 * time.Second
	holder := clientOn(t, cl, 0, client.WithSessionTimeout(timeout))
	waiter := clientOn(t, cl, 1, client.WithSessionTimeout(timeout))
	tu.NoErr(t, NewMutex(holder, "/locks/x").Lock(ctxT(t)))

	got := make(chan error, 1)
	go func() { got <- NewMutex(waiter, "/locks/x").Lock(ctxT(t)) }()
	select {
	case err := <-got:
		t.Fatalf("waiter got the lock while the holder still had it (err %v)", err)
	case <-time.After(300 * time.Millisecond):
	}

	died := time.Now()
	holder.Abandon()
	select {
	case err := <-got:
		tu.NoErr(t, err)
		if took := time.Since(died); took > timeout+time.Second {
			t.Fatalf("handoff took %v, more than the session timeout plus 1s", took)
		}
	case <-time.After(timeout + 3*time.Second):
		t.Fatal("the waiter never got the lock after the holder died")
	}
}

// Each waiter watches only the node just before its own, so one Unlock
// wakes exactly one waiter, not all of them.
func TestNoHerdEffect(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	var wakeups atomic.Int32
	testHookWoken = func() { wakeups.Add(1) }
	t.Cleanup(func() { testHookWoken = nil })

	holder := NewMutex(clientOn(t, cl, 0), "/locks/herd")
	tu.NoErr(t, holder.Lock(ctxT(t)))

	acquired := make(chan *Mutex, 10)
	for i := range 10 {
		m := NewMutex(clientOn(t, cl, i+1), "/locks/herd")
		go func() {
			if err := m.Lock(ctxT(t)); err == nil {
				acquired <- m
			}
		}()
	}
	// Wait until all ten are queued behind the holder.
	tu.Eventually(t, 5*time.Second, func() bool {
		kids, _, err := holder.c.Children(ctxT(t), "/locks/herd")
		return err == nil && len(kids) == 11
	}, "the waiters never all queued up")
	time.Sleep(200 * time.Millisecond) // and have set their watches

	for round := range 3 {
		wakeups.Store(0)
		tu.NoErr(t, holder.Unlock(ctxT(t)))
		next := <-acquired
		time.Sleep(300 * time.Millisecond) // anyone else woken would show up by now
		if n := wakeups.Load(); n != 1 {
			t.Fatalf("round %d: one Unlock woke %d waiters", round, n)
		}
		holder = next
	}
}

func TestTokenIncreases(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	var last int64 = -1
	for i := range 5 {
		m := NewMutex(clientOn(t, cl, i), "/locks/token")
		tu.NoErr(t, m.Lock(ctxT(t)))
		if m.Token() <= last {
			t.Fatalf("holder %d got token %d after %d", i, m.Token(), last)
		}
		last = m.Token()
		tu.NoErr(t, m.Unlock(ctxT(t)))
	}
}

func TestLostClosesOnExpiry(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	c := clientOn(t, cl, 0, client.WithSessionTimeout(2*time.Second))
	m := NewMutex(c, "/locks/lost")
	tu.NoErr(t, m.Lock(ctxT(t)))
	select {
	case <-m.Lost():
		t.Fatal("Lost() closed while the lock was fine")
	case <-time.After(100 * time.Millisecond):
	}
	go c.Freeze(3 * time.Second)
	select {
	case <-m.Lost():
	case <-time.After(6 * time.Second):
		t.Fatal("Lost() wasn't closed after the session expired")
	}
}

// If Unlock fails (here its ctx has already run out), we still hold the
// lock, so a later Unlock must work and let the next waiter in.
func TestUnlockCanBeRetried(t *testing.T) {
	cl := cluster.NewInProcess(t, 3)
	m := NewMutex(clientOn(t, cl, 0), "/locks/retry")
	tu.NoErr(t, m.Lock(ctxT(t)))

	dead, cancel := context.WithCancel(context.Background())
	cancel()
	if err := m.Unlock(dead); err == nil {
		t.Fatal("Unlock with a cancelled ctx said it worked")
	}
	tu.NoErr(t, m.Unlock(ctxT(t)))

	next := NewMutex(clientOn(t, cl, 1), "/locks/retry")
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	tu.NoErr(t, next.Lock(ctx))
}
