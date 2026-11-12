//go:build linearizability

package tests

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
)

// nemesis breaks the cluster about once a second until stop is closed: it
// cuts a minority off, heals the network, kills a server or restarts one.
// At most a minority is ever down or cut off, so the rest can make progress.
// When stopped, it heals everything and restarts every server.
func nemesis(t *testing.T, cl *cluster.InProcess, n int, stop <-chan struct{}) <-chan struct{} {
	done := make(chan struct{})
	minority := (n - 1) / 2
	go func() {
		defer close(done)
		down := map[int]bool{}
		var partitions, kills, restarts int
		defer func() { t.Logf("nemesis: %d partitions, %d kills, %d restarts", partitions, kills, restarts) }()
		for {
			select {
			case <-stop:
				cl.Heal()
				for id := range down {
					cl.Restart(id)
				}
				return
			case <-time.After(time.Duration(800+rand.IntN(400)) * time.Millisecond):
			}
			switch rand.IntN(4) {
			case 0: // cut a random minority off
				ids := rand.Perm(n)
				cut := ids[:1+rand.IntN(minority)]
				var a, b []int
				for i, id := range ids {
					if i < len(cut) {
						b = append(b, id+1)
					} else {
						a = append(a, id+1)
					}
				}
				cl.Partition(a, b)
				partitions++
			case 1:
				cl.Heal()
			case 2: // kill one, keeping a majority up
				if len(down) < minority {
					id := rand.IntN(n) + 1
					if !down[id] {
						cl.Kill(id)
						down[id] = true
						kills++
					}
				}
			case 3:
				for id := range down {
					cl.Restart(id)
					delete(down, id)
					restarts++
					break
				}
			}
		}
	}()
	return done
}

// session is a client that replaces itself when its session expires, which
// can happen when a client is cut off from the majority for too long.
type session struct {
	t     *testing.T
	addrs []string
	c     *client.Client
	gen   int // bumped on every new session
}

func newSession(t *testing.T, addrs []string) *session {
	s := &session{t: t, addrs: addrs}
	s.renew()
	return s
}

func (s *session) renew() {
	if s.c != nil {
		s.c.Close()
	}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c, err := client.Connect(ctx, s.addrs)
		cancel()
		if err == nil {
			s.c, s.gen = c, s.gen+1
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// afterError renews the session if err means it's gone. It reports whether
// the call's outcome is unknown (it may or may not have happened).
func (s *session) afterError(err error) (unknown bool) {
	switch {
	case err == nil:
		return false
	case errors.Is(err, client.ErrSessionExpired), errors.Is(err, client.ErrClosed):
		s.renew()
		return true
	case errors.Is(err, client.ErrConnectionLoss):
		return true
	}
	return false
}

func (s *session) close() {
	if s.c != nil {
		s.c.Close()
	}
}

func opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}
