package recipes

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
)

// Mutex is a distributed lock. Waiters queue up as ephemeral sequential
// nodes in dir, and whoever has the lowest one holds the lock. If the
// holder's session ends, its node goes away and the next one gets the lock.
//
// Mutual exclusion holds while the holder's session is alive. A holder that
// pauses past its session timeout can still think it holds the lock, so
// anything the lock protects should check Token, which only goes up.
type Mutex struct {
	c   *client.Client
	dir string

	mu    sync.Mutex
	name  string // our node while we hold the lock
	token int64
	lost  chan struct{}
	done  chan struct{}
}

func NewMutex(c *client.Client, dir string) *Mutex {
	return &Mutex{c: c, dir: dir}
}

// Lock waits until we hold the lock or ctx ends.
func (m *Mutex) Lock(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.name != "" {
		return errors.New("recipes: Lock called while already holding the lock")
	}
	name, err := acquire(ctx, m.c, m.dir, "lock-", nil)
	if err != nil {
		return err
	}
	m.token, _ = seqOf(name)
	m.name = name
	m.lost, m.done = watchLoss(m.c)
	return nil
}

// Unlock gives the lock to the next waiter.
func (m *Mutex) Unlock(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.name == "" {
		return errors.New("recipes: Unlock called without holding the lock")
	}
	err := m.c.Delete(ctx, m.dir+"/"+m.name, -1)
	if err != nil && !released(err) {
		return err // we may still hold it: keep the node so Unlock can be retried
	}
	m.name = ""
	close(m.done)
	return nil
}

// released reports whether a failed delete still means our node is gone:
// someone already deleted it, or our session ended and took it with it.
func released(err error) bool {
	return errors.Is(err, client.ErrNoNode) || errors.Is(err, client.ErrSessionExpired)
}

// Token is the sequence number of our lock node. Each new holder of the
// lock gets a bigger one, which makes it usable as a fencing token.
func (m *Mutex) Token() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.token
}

// Lost is closed if our session expires while we hold the lock. Before the
// first Lock it's nil.
func (m *Mutex) Lost() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lost
}

// acquire joins the queue and waits for our turn. If waiting fails, it
// takes our node out again so we don't block everyone behind us.
func acquire(ctx context.Context, c *client.Client, dir, prefix string, data []byte) (string, error) {
	name, err := enqueue(ctx, c, dir, prefix, data)
	if err != nil {
		return "", err
	}
	if err := waitTurn(ctx, c, dir, prefix, name); err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		c.Delete(cleanup, dir+"/"+name, -1)
		cancel()
		return "", err
	}
	return name, nil
}

// watchLoss returns a channel that's closed if the session expires, until
// done is closed.
func watchLoss(c *client.Client) (lost, done chan struct{}) {
	lost, done = make(chan struct{}), make(chan struct{})
	go func() {
		select {
		case <-c.Expired():
			close(lost)
		case <-done:
		}
	}()
	return lost, done
}
