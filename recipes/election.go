package recipes

import (
	"context"
	"errors"
	"sync"

	"github.com/Caerus256/zookeeper-coordination-service/client"
)

// Candidate takes part in a leader election in dir. It works like Mutex:
// candidates queue up as ephemeral sequential nodes holding their id, the
// lowest node leads, and each candidate only watches the one before it.
type Candidate struct {
	c   *client.Client
	dir string
	id  string

	mu   sync.Mutex
	name string
	lost chan struct{}
	done chan struct{}
}

func NewCandidate(c *client.Client, dir, id string) *Candidate {
	return &Candidate{c: c, dir: dir, id: id}
}

// Campaign waits until we're the leader or ctx ends.
func (e *Candidate) Campaign(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.name != "" {
		return errors.New("recipes: Campaign called while already leading")
	}
	name, err := acquire(ctx, e.c, e.dir, "n-", []byte(e.id))
	if err != nil {
		return err
	}
	e.name = name
	e.lost, e.done = watchLoss(e.c)
	return nil
}

// Resign steps down so the next candidate leads.
func (e *Candidate) Resign(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.name == "" {
		return errors.New("recipes: Resign called while not leading")
	}
	err := e.c.Delete(ctx, e.dir+"/"+e.name, -1)
	if err != nil && !released(err) {
		return err // we may still lead: keep the node so Resign can be retried
	}
	e.name = ""
	close(e.done)
	return nil
}

// Leader returns the id of the current leader, from this client's server.
// Call Sync first for an up-to-date answer (G6).
func (e *Candidate) Leader(ctx context.Context) (string, error) {
	names, err := queue(ctx, e.c, e.dir, "n-")
	if err != nil {
		return "", err
	}
	if len(names) == 0 {
		return "", client.ErrNoNode
	}
	data, _, err := e.c.Get(ctx, e.dir+"/"+names[0])
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// Lost is closed if our session expires while we lead. Before the first
// Campaign it's nil.
func (e *Candidate) Lost() <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lost
}
