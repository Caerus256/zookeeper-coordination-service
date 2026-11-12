//go:build linearizability

package tests

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

const linDuration = 30 * time.Second

func setupReg(t *testing.T, cl *cluster.InProcess) {
	t.Helper()
	s := newSession(t, cl.Addrs())
	defer s.close()
	ctx, cancel := opCtx()
	defer cancel()
	_, err := s.c.Create(ctx, "/reg", nil, client.Persistent)
	tu.NoErr(t, err)
}

// Writes (Set, CAS) and Sync+Get must be linearizable (G1, G6), with
// partitions, crashes and restarts going on the whole time. Porcupine checks
// that some order of the operations, each taking effect between its call and
// its return, explains every result we saw.
func TestLinearizableUnderFaults(t *testing.T) {
	for _, n := range []int{5, 3} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			cl := cluster.NewInProcess(t, n)
			setupReg(t, cl)

			var mu sync.Mutex
			var history []porcupine.Operation
			stop := make(chan struct{})
			nemesisDone := nemesis(t, cl, n, stop)
			var wg sync.WaitGroup
			for id := range 5 {
				wg.Go(func() {
					s := newSession(t, cl.Addrs())
					defer s.close()
					var lastVersion int32
					for i := 0; ; i++ {
						select {
						case <-stop:
							return
						default:
						}
						in := regInput{kind: opKind(rand.IntN(3)), value: fmt.Sprintf("c%d-%d", id, i)}
						if in.kind == opCAS {
							in.version = lastVersion + int32(rand.IntN(2)) // sometimes right, sometimes stale
						}
						call := time.Now().UnixNano()
						out, keep := runOp(s, in)
						ret := time.Now().UnixNano()
						if !keep {
							continue // a failed read tells us nothing
						}
						if out.unknown {
							ret = forever
						} else {
							lastVersion = max(lastVersion, out.version)
						}
						mu.Lock()
						history = append(history, porcupine.Operation{ClientId: id, Input: in, Call: call, Output: out, Return: ret})
						mu.Unlock()
						time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
					}
				})
			}
			time.Sleep(linDuration)
			close(stop)
			wg.Wait()
			<-nemesisDone

			unknown := 0
			for _, op := range history {
				if op.Return == forever {
					unknown++
				}
			}
			t.Logf("checking %d operations (%d with unknown outcome)", len(history), unknown)
			res := porcupine.CheckOperationsTimeout(regModel, history, 2*time.Minute)
			switch res {
			case porcupine.Ok:
			case porcupine.Illegal:
				t.Fatalf("the history of %d operations is not linearizable", len(history))
			default:
				t.Fatalf("the checker didn't finish in time (%v)", res)
			}
		})
	}
}

// runOp runs one operation. keep is false for a read that failed, which we
// leave out of the history.
func runOp(s *session, in regInput) (out regOutput, keep bool) {
	ctx, cancel := opCtx()
	defer cancel()
	switch in.kind {
	case opSet:
		st, err := s.c.SetData(ctx, "/reg", []byte(in.value), -1)
		if s.afterError(err) {
			return regOutput{unknown: true}, true
		}
		return regOutput{version: st.Version}, err == nil
	case opCAS:
		st, err := s.c.SetData(ctx, "/reg", []byte(in.value), in.version)
		if errors.Is(err, client.ErrBadVersion) {
			return regOutput{ok: false}, true
		}
		if s.afterError(err) {
			return regOutput{unknown: true}, true
		}
		return regOutput{ok: true, version: st.Version}, err == nil
	default:
		if err := s.c.Sync(ctx, "/reg"); err != nil {
			s.afterError(err)
			return regOutput{}, false
		}
		data, st, err := s.c.Get(ctx, "/reg")
		if err != nil {
			s.afterError(err)
			return regOutput{}, false
		}
		return regOutput{value: string(data), version: st.Version}, true
	}
}

// Plain reads aren't linearizable, but within one session nothing ever goes
// backwards: every version a client sees is at least the last one it saw,
// including after its own write and after switching servers (G3, G4).
func TestPlainReadsMonotonicPerClient(t *testing.T) {
	const n = 5
	cl := cluster.NewInProcess(t, n)
	setupReg(t, cl)
	stop := make(chan struct{})
	nemesisDone := nemesis(t, cl, n, stop)

	var wg sync.WaitGroup
	for id := range 5 {
		wg.Go(func() {
			s := newSession(t, cl.Addrs())
			defer s.close()
			var seen int32
			gen := s.gen
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if s.gen != gen { // a new session starts from scratch
					seen, gen = 0, s.gen
				}
				ctx, cancel := opCtx()
				var st client.Stat
				var err error
				write := i%2 == 0
				if write {
					st, err = s.c.SetData(ctx, "/reg", fmt.Appendf(nil, "c%d-%d", id, i), -1)
				} else {
					_, st, err = s.c.Get(ctx, "/reg")
				}
				cancel()
				if err != nil {
					s.afterError(err)
					continue
				}
				if st.Version < seen {
					what := "read"
					if write {
						what = "write"
					}
					t.Errorf("client %d: %s saw version %d after already seeing %d", id, what, st.Version, seen)
					return
				}
				seen = st.Version
			}
		})
	}
	time.Sleep(linDuration)
	close(stop)
	wg.Wait()
	<-nemesisDone
}

// Watchers keep re-arming a watch on /reg while a writer changes it and the
// nemesis breaks things. After it all calms down, every watcher must have
// caught up to the final version: a watch that never fired would leave it
// stuck on an old one (G7).
func TestNoLostWatchUnderFaults(t *testing.T) {
	const n = 5
	cl := cluster.NewInProcess(t, n)
	setupReg(t, cl)
	stop := make(chan struct{})
	nemesisDone := nemesis(t, cl, n, stop)

	var mu sync.Mutex
	seen := make([]int32, 3)
	quit := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 3 {
		wg.Go(func() {
			s := newSession(t, cl.Addrs())
			defer s.close()
			for {
				ctx, cancel := opCtx()
				_, st, ch, err := s.c.GetW(ctx, "/reg")
				cancel()
				if err != nil {
					s.afterError(err)
					select {
					case <-quit:
						return
					case <-time.After(50 * time.Millisecond):
						continue
					}
				}
				mu.Lock()
				seen[w] = max(seen[w], st.Version)
				mu.Unlock()
				select {
				case <-ch: // re-arm and read again
				case <-quit:
					return
				}
			}
		})
	}

	writer := newSession(t, cl.Addrs())
	defer writer.close()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); {
		ctx, cancel := opCtx()
		_, err := writer.c.SetData(ctx, "/reg", []byte("x"), -1)
		cancel()
		writer.afterError(err)
		time.Sleep(20 * time.Millisecond)
	}
	close(stop)
	<-nemesisDone

	ctx, cancel := opCtx()
	tu.NoErr(t, writer.c.Sync(ctx, "/reg"))
	_, final, err := writer.c.Get(ctx, "/reg")
	cancel()
	tu.NoErr(t, err)
	tu.Eventually(t, 15*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, v := range seen {
			if v < final.Version {
				return false
			}
		}
		return true
	}, fmt.Sprintf("a watcher never caught up to version %d (watchers at %v)", final.Version, seen))
	close(quit)
	wg.Wait()
}
