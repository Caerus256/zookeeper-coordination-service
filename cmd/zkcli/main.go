// zkcli is the command-line client, plus the tools for running a local
// cluster, the recipe demos and the benchmarks.
//
//	zkcli [-servers a,b,c] [-timeout 5s] [-fixed] <command> [args]
//
// Data commands: create, get, set, delete, ls, stat, sync, info, watch, hold.
// Cluster commands: zkcli cluster [-dir DIR] start|stop|kill|restart|status|leader|wipe.
// Recipe demos: lock, elect. Benchmarks: bench latency, bench failover.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// cli is what every command gets: where to print and how to connect.
type cli struct {
	out, errOut io.Writer
	servers     []string
	timeout     time.Duration
	fixed       bool
}

const usage = `usage: zkcli [-servers a,b,c] [-timeout 5s] [-fixed] <command> [args]

data:     create [-e] [-s] PATH DATA | get [-w] PATH | set PATH DATA [-v N]
          delete PATH [-v N] | ls [-w] PATH | stat PATH | sync PATH | info
          watch PATH | hold PATH [DATA]
cluster:  cluster [-dir DIR] [-bin ZKSERVER] start [-n 3] | stop | kill ID |
          restart ID | status | leader | wipe
recipes:  lock -dir DIR -id ID [-hold 5s] | elect -dir DIR -id ID
bench:    bench latency [-n 3] [-op create,set,...] [-target leader,follower] [-clients 1]
          bench failover [-n 3] [-trials 20] [-writer-on-leader]
`

func run(args []string, out, errOut io.Writer) int {
	fs := flag.NewFlagSet("zkcli", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.Usage = func() { fmt.Fprint(errOut, usage) }
	servers := fs.String("servers", "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003", "server addresses")
	timeout := fs.Duration("timeout", 5*time.Second, "session timeout")
	fixed := fs.Bool("fixed", false, "try the servers in the given order instead of shuffling")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() == 0 {
		fs.Usage()
		return 2
	}
	c := &cli{out: out, errOut: errOut, servers: strings.Split(*servers, ","), timeout: *timeout, fixed: *fixed}
	cmd, rest := fs.Arg(0), fs.Args()[1:]

	var err error
	switch cmd {
	case "cluster":
		err = c.cluster(rest)
	case "lock":
		err = c.lock(rest)
	case "elect":
		err = c.elect(rest)
	case "bench":
		err = c.bench(rest)
	default:
		err = c.data(cmd, rest)
	}
	if err != nil {
		fmt.Fprintln(errOut, "zkcli:", err)
		return 1
	}
	return 0
}

var errUsage = errors.New("bad arguments (run zkcli with no arguments for help)")

// connect opens a session with the servers.
func (c *cli) connect() (*client.Client, error) {
	opts := []client.Option{client.WithSessionTimeout(c.timeout)}
	if c.fixed {
		opts = append(opts, client.WithFixedOrder())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return client.Connect(ctx, c.servers, opts...)
}

// opCtx is the deadline for one quick operation.
func opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 15*time.Second)
}

// untilSignal returns a context that ends on Ctrl-C or SIGTERM.
func untilSignal() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// logf prints a line with a timestamp, for the long-running demo commands.
func (c *cli) logf(format string, args ...any) {
	fmt.Fprintf(c.out, "%s  %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, args...))
}
