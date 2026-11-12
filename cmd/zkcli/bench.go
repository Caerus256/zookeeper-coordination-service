package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
)

// bench runs the latency and failover measurements. Each one starts its own
// cluster in DIR/bench, so it never touches a demo cluster in DIR.
func (c *cli) bench(args []string) error {
	if len(args) == 0 {
		return errUsage
	}
	switch args[0] {
	case "latency":
		return c.benchLatency(args[1:])
	case "failover":
		return c.benchFailover(args[1:])
	}
	return fmt.Errorf("unknown bench command %q (latency or failover)", args[0])
}

// benchFlags are the flags both benchmarks share.
type benchFlags struct {
	dir, bin, out string
	n             int
	fsync         bool
}

func (b *benchFlags) register(fs *flag.FlagSet, out string) {
	home, _ := os.UserHomeDir()
	fs.StringVar(&b.dir, "dir", filepath.Join(home, ".zkdata"), "parent dir; the cluster runs in DIR/bench")
	fs.StringVar(&b.bin, "bin", "", "path to zkserver (default: next to zkcli, then $PATH)")
	fs.StringVar(&b.out, "out", out, "CSV file to append results to")
	fs.IntVar(&b.n, "n", 3, "number of servers")
	fs.BoolVar(&b.fsync, "fsync", true, "servers fsync their log (false only for comparison)")
}

// startBench starts a throwaway cluster for one benchmark.
func (b *benchFlags) startBench() (*cluster.Procs, func(), error) {
	bin := b.bin
	if bin == "" {
		var err error
		if bin, err = findServerBin(); err != nil {
			return nil, nil, err
		}
	}
	base := filepath.Join(b.dir, "bench")
	if old, err := cluster.Open(base); err == nil {
		old.Stop()
	}
	os.RemoveAll(base) // only ever our own bench dir
	p, err := cluster.Start(cluster.Options{N: b.n, BaseDir: base, ServerBin: bin, ExtraArgs: []string{"-fsync=" + strconv.FormatBool(b.fsync)}})
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := p.WaitLeader(ctx); err != nil {
		p.Stop()
		return nil, nil, err
	}
	return p, func() { p.Stop(); os.RemoveAll(base) }, nil
}

// pinnedClient connects to server id first, falling back to the others.
func pinnedClient(p *cluster.Procs, id int) (*client.Client, error) {
	addrs := p.ClientAddrs()
	k := id - 1
	ordered := append(append([]string{}, addrs[k:]...), addrs[:k]...)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return client.Connect(ctx, ordered, client.WithFixedOrder())
}

func (c *cli) benchLatency(args []string) error {
	var b benchFlags
	fs := flag.NewFlagSet("bench latency", flag.ContinueOnError)
	b.register(fs, "results/latency.csv")
	ops := fs.String("op", "create,set,get,exists,syncget", "operations to measure, comma-separated")
	targets := fs.String("target", "leader,follower", "which server the clients use, comma-separated")
	count := fs.Int("ops", 10000, "measured operations per run")
	warmup := fs.Int("warmup", 1000, "unmeasured operations before each run")
	clients := fs.Int("clients", 1, "concurrent clients")
	runs := fs.Int("runs", 5, "runs per operation")
	if _, err := parse(fs, args, 0, 0); err != nil {
		return err
	}

	p, stop, err := b.startBench()
	if err != nil {
		return err
	}
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	leader, err := p.WaitLeader(ctx)
	cancel()
	if err != nil {
		return err
	}

	for _, target := range strings.Split(*targets, ",") {
		server := leader
		if target == "follower" {
			server = leader%b.n + 1
		} else if target != "leader" {
			return fmt.Errorf("unknown -target %q", target)
		}
		zks := make([]*client.Client, *clients)
		for i := range zks {
			if zks[i], err = pinnedClient(p, server); err != nil {
				return err
			}
			defer zks[i].Close()
		}
		if err := setupBench(zks[0], *clients); err != nil {
			return err
		}
		for _, op := range strings.Split(*ops, ",") {
			for run := 1; run <= *runs; run++ {
				if _, err := measure(zks, op, run, *warmup); err != nil {
					return err
				}
				lat, err := measure(zks, op, run, *count)
				if err != nil {
					return err
				}
				row := []string{strconv.Itoa(b.n), op, target, strconv.Itoa(*clients), strconv.FormatBool(b.fsync), strconv.Itoa(run)}
				row = append(row, lat.csv()...)
				if err := appendCSV(b.out, latencyHeader, row); err != nil {
					return err
				}
				c.logf("n=%d %-7s %-8s clients=%d fsync=%v run %d: p50 %v  p95 %v  p99 %v  max %v  %.0f ops/s",
					b.n, op, target, *clients, b.fsync, run, lat.p50, lat.p95, lat.p99, lat.max, lat.opsPerSec)
			}
		}
	}
	return nil
}

var latencyHeader = []string{"n", "op", "target", "clients", "fsync", "run", "p50_us", "p95_us", "p99_us", "max_us", "mean_us", "ops_per_s"}

// setupBench makes the nodes the read and set benchmarks use.
func setupBench(zk *client.Client, clients int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := zk.EnsurePath(ctx, "/bench/create"); err != nil {
		return err
	}
	for i := range clients {
		if _, err := zk.Create(ctx, fmt.Sprintf("/bench/k%d", i), []byte("value"), client.Persistent); err != nil && !errors.Is(err, client.ErrNodeExists) {
			return err
		}
	}
	return nil
}

// measure runs n operations split over the clients and returns their latencies.
func measure(zks []*client.Client, op string, run, n int) (stats, error) {
	per := n / len(zks)
	all := make([][]time.Duration, len(zks))
	errs := make([]error, len(zks))
	var wg sync.WaitGroup
	start := time.Now()
	for i, zk := range zks {
		wg.Go(func() {
			key := fmt.Sprintf("/bench/k%d", i)
			for j := range per {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				t0 := time.Now()
				var err error
				switch op {
				case "create":
					_, err = zk.Create(ctx, fmt.Sprintf("/bench/create/r%d-c%d-%d-", run, i, j), nil, client.Sequential)
				case "set":
					_, err = zk.SetData(ctx, key, []byte("value"), -1)
				case "get":
					_, _, err = zk.Get(ctx, key)
				case "exists":
					_, _, err = zk.Exists(ctx, key)
				case "syncget":
					if err = zk.Sync(ctx, key); err == nil {
						_, _, err = zk.Get(ctx, key)
					}
				default:
					err = fmt.Errorf("unknown -op %q", op)
				}
				all[i] = append(all[i], time.Since(t0))
				cancel()
				if err != nil {
					errs[i] = err
					return
				}
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return stats{}, err
	}
	return summarize(slices.Concat(all...), time.Since(start)), nil
}

// stats summarizes a set of latencies.
type stats struct {
	p50, p95, p99, max, mean time.Duration
	opsPerSec                float64
}

// summarize uses nearest-rank percentiles: the p-th percentile of n samples
// is the ceil(p*n/100)-th smallest.
func summarize(samples []time.Duration, elapsed time.Duration) stats {
	if len(samples) == 0 {
		return stats{}
	}
	s := slices.Clone(samples)
	slices.Sort(s)
	rank := func(p int) time.Duration { return s[max((p*len(s)+99)/100, 1)-1] }
	var sum time.Duration
	for _, d := range s {
		sum += d
	}
	return stats{
		p50: rank(50), p95: rank(95), p99: rank(99), max: s[len(s)-1],
		mean:      sum / time.Duration(len(s)),
		opsPerSec: float64(len(s)) / elapsed.Seconds(),
	}
}

func (s stats) csv() []string {
	us := func(d time.Duration) string {
		return strconv.FormatFloat(float64(d)/float64(time.Microsecond), 'f', 1, 64)
	}
	return []string{us(s.p50), us(s.p95), us(s.p99), us(s.max), us(s.mean), strconv.FormatFloat(s.opsPerSec, 'f', 0, 64)}
}

func (c *cli) benchFailover(args []string) error {
	var b benchFlags
	fs := flag.NewFlagSet("bench failover", flag.ContinueOnError)
	b.register(fs, "results/failover.csv")
	trials := fs.Int("trials", 20, "how many times to kill the leader")
	onLeader := fs.Bool("writer-on-leader", false, "connect the writer to the leader, so it has to reconnect too")
	if _, err := parse(fs, args, 0, 0); err != nil {
		return err
	}
	p, stop, err := b.startBench()
	if err != nil {
		return err
	}
	defer stop()

	for trial := 1; trial <= *trials; trial++ {
		res, err := failoverTrial(p, *onLeader)
		if err != nil {
			return fmt.Errorf("trial %d: %w", trial, err)
		}
		row := []string{strconv.Itoa(b.n), strconv.Itoa(trial), strconv.FormatBool(*onLeader),
			ms(res.elect), ms(res.firstWrite), ms(res.unavail)}
		if err := appendCSV(b.out, failoverHeader, row); err != nil {
			return err
		}
		c.logf("n=%d trial %2d: new leader after %v, first write after %v, writes stopped for %v",
			b.n, trial, res.elect.Round(time.Millisecond), res.firstWrite.Round(time.Millisecond), res.unavail.Round(time.Millisecond))
	}
	return nil
}

var failoverHeader = []string{"n", "trial", "writer_on_leader", "elect_ms", "first_write_ms", "unavail_ms"}

func ms(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 1, 64)
}

type failoverResult struct{ elect, firstWrite, unavail time.Duration }

// failoverTrial kills the leader once while a client keeps writing.
func failoverTrial(p *cluster.Procs, writerOnLeader bool) (failoverResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.WaitConverged(ctx); err != nil {
		return failoverResult{}, err
	}
	leader, err := p.WaitLeader(ctx)
	if err != nil {
		return failoverResult{}, err
	}
	old, err := p.Info(ctx, leader)
	if err != nil {
		return failoverResult{}, err
	}
	writerOn := leader%len(p.Servers) + 1 // a follower, which survives
	if writerOnLeader {
		writerOn = leader
	}
	zk, err := pinnedClient(p, writerOn)
	if err != nil {
		return failoverResult{}, err
	}
	defer zk.Close()
	if _, err := zk.Create(ctx, "/failover", nil, client.Persistent); err != nil && !errors.Is(err, client.ErrNodeExists) {
		return failoverResult{}, err
	}

	// The writer records when each write started and finished.
	var mu sync.Mutex
	var done []write
	stopWriter := make(chan struct{})
	writerErr := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stopWriter:
				writerErr <- nil
				return
			default:
			}
			wctx, wcancel := context.WithTimeout(context.Background(), 15*time.Second)
			started := time.Now()
			_, err := zk.SetData(wctx, "/failover", []byte("x"), -1)
			wcancel()
			if err != nil {
				writerErr <- err
				return
			}
			mu.Lock()
			done = append(done, write{start: started, done: time.Now()})
			mu.Unlock()
		}
	}()

	time.Sleep(300 * time.Millisecond)
	t0 := time.Now()
	if err := p.Kill(leader); err != nil {
		return failoverResult{}, err
	}

	// Poll the survivors for a leader in a newer term that is serving.
	var elect time.Duration
	for elect == 0 {
		for i := range p.Servers {
			id := p.Servers[i].ID
			if id == leader {
				continue
			}
			ictx, icancel := context.WithTimeout(ctx, 200*time.Millisecond)
			info, err := p.Info(ictx, id)
			icancel()
			if err == nil && info.Role == "leader" && info.Term > old.Term && info.Serving {
				elect = time.Since(t0)
				break
			}
		}
		if elect == 0 {
			if ctx.Err() != nil {
				return failoverResult{}, errors.New("no new leader")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// Let the writer get going again, then stop it.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		resumed := len(done) > 0 && done[len(done)-1].start.After(t0.Add(elect))
		mu.Unlock()
		if resumed {
			break
		}
		if time.Now().After(deadline) {
			return failoverResult{}, errors.New("writes never resumed")
		}
	}
	time.Sleep(200 * time.Millisecond)
	close(stopWriter)
	if err := <-writerErr; err != nil {
		return failoverResult{}, err
	}
	if err := p.Restart(leader); err != nil {
		return failoverResult{}, err
	}

	mu.Lock()
	defer mu.Unlock()
	first, gap := afterKill(done, t0)
	return failoverResult{elect: elect, firstWrite: first, unavail: gap}, nil
}

// write is one write in the failover benchmark.
type write struct{ start, done time.Time }

// afterKill returns how long after t0 the first write that started after
// t0 finished, and the longest gap between finished writes from the last
// one before t0 on. A write already in flight at t0 can finish right after
// it, which says nothing about recovery, so it doesn't count as "first".
func afterKill(writes []write, t0 time.Time) (first, gap time.Duration) {
	for _, w := range writes {
		if !w.start.Before(t0) {
			first = w.done.Sub(t0)
			break
		}
	}
	from := 0
	for i, w := range writes {
		if !w.done.After(t0) {
			from = i
		}
	}
	for j := from + 1; j < len(writes); j++ {
		gap = max(gap, writes[j].done.Sub(writes[j-1].done))
	}
	return first, gap
}

// appendCSV appends a row, writing the header first if the file is new.
func appendCSV(path string, header, row []string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	_, err := os.Stat(path)
	isNew := errors.Is(err, os.ErrNotExist)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	if isNew {
		w.Write(header)
	}
	w.Write(row)
	w.Flush()
	if err := w.Error(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
