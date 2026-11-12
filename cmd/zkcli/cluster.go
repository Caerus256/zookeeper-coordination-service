package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
)

// Default ports, as in the plan: peers on 7000+id, clients on 8000+id.
const peerBase, clientBase = 7000, 8000

// cluster runs a local ensemble of zkserver processes.
func (c *cli) cluster(args []string) error {
	home, _ := os.UserHomeDir()
	fs := flag.NewFlagSet("cluster", flag.ContinueOnError)
	dir := fs.String("dir", filepath.Join(home, ".zkdata"), "where the servers keep their data and logs")
	bin := fs.String("bin", "", "path to zkserver (default: next to zkcli, then $PATH)")
	// Stop at the subcommand name: its own flags (start -n 3) aren't ours.
	fs.SetOutput(new(strings.Builder))
	if err := fs.Parse(args); err != nil || fs.NArg() < 1 || fs.NArg() > 3 {
		return errUsage
	}
	rest := fs.Args()

	switch rest[0] {
	case "start":
		sub := flag.NewFlagSet("start", flag.ContinueOnError)
		n := sub.Int("n", 3, "number of servers (3 to 5)")
		if _, err := parse(sub, rest[1:], 0, 0); err != nil {
			return err
		}
		return c.clusterStart(*dir, *bin, *n)
	case "stop":
		p, err := cluster.Open(*dir)
		if err != nil {
			return err
		}
		return p.Stop()
	case "kill", "restart":
		if len(rest) != 2 {
			return errUsage
		}
		id, err := strconv.Atoi(rest[1])
		if err != nil {
			return errUsage
		}
		p, err := cluster.Open(*dir)
		if err != nil {
			return err
		}
		if rest[0] == "kill" {
			err = p.Kill(id)
		} else {
			err = p.Restart(id)
		}
		if err == nil {
			c.logf("server %d %sed", id, rest[0])
		}
		return err
	case "status":
		p, err := cluster.Open(*dir)
		if err != nil {
			return err
		}
		return c.clusterStatus(p)
	case "leader":
		p, err := cluster.Open(*dir)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		id, err := p.WaitLeader(ctx)
		if err == nil {
			fmt.Fprintln(c.out, id)
		}
		return err
	case "wipe":
		return c.clusterWipe(*dir)
	}
	return fmt.Errorf("unknown cluster command %q", rest[0])
}

func (c *cli) clusterStart(dir, bin string, n int) error {
	if n < 3 || n > 5 {
		return fmt.Errorf("-n must be 3, 4 or 5, got %d", n)
	}
	if old, err := cluster.Open(dir); err == nil {
		for i := range old.Servers {
			if old.Running(old.Servers[i].ID) {
				return fmt.Errorf("a cluster is already running in %s (stop or wipe it first)", dir)
			}
		}
	}
	if bin == "" {
		var err error
		if bin, err = findServerBin(); err != nil {
			return err
		}
	}
	p, err := cluster.Start(cluster.Options{N: n, BaseDir: dir, ServerBin: bin, PeerBase: peerBase, ClientBase: clientBase})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	leader, err := p.WaitLeader(ctx)
	if err != nil {
		return err
	}
	c.logf("started %d servers in %s, leader is %d", n, dir, leader)
	return c.clusterStatus(p)
}

func (c *cli) clusterStatus(p *cluster.Procs) error {
	for _, s := range p.Servers {
		if !p.Running(s.ID) {
			fmt.Fprintf(c.out, "server %d  %-21s  down\n", s.ID, s.ClientAddr)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		in, err := p.Info(ctx, s.ID)
		cancel()
		if err != nil {
			fmt.Fprintf(c.out, "server %d  %-21s  pid %d  not answering (%v)\n", s.ID, s.ClientAddr, s.PID, err)
			continue
		}
		serving := "serving"
		if !in.Serving {
			serving = "not serving"
		}
		fmt.Fprintf(c.out, "server %d  %-21s  pid %-7d  %-9s  term %d  applied %d  %s\n",
			s.ID, s.ClientAddr, s.PID, in.Role, in.Term, in.LastApplied, serving)
	}
	return nil
}

// clusterWipe stops the cluster and deletes only what `cluster start` made:
// cluster.json and the numbered server directories. It refuses a directory
// that doesn't hold a cluster, so a typo in -dir can't delete anything else.
func (c *cli) clusterWipe(dir string) error {
	p, err := cluster.Open(dir)
	if err != nil {
		return fmt.Errorf("nothing to wipe: %w", err)
	}
	if err := p.Stop(); err != nil {
		return err
	}
	for _, s := range p.Servers {
		if err := os.RemoveAll(filepath.Join(dir, strconv.Itoa(s.ID))); err != nil {
			return err
		}
	}
	if err := os.Remove(filepath.Join(dir, "cluster.json")); err != nil {
		return err
	}
	c.logf("wiped the cluster in %s", dir)
	return nil
}

// findServerBin looks for zkserver next to this binary, then on $PATH.
func findServerBin() (string, error) {
	if self, err := os.Executable(); err == nil {
		next := filepath.Join(filepath.Dir(self), "zkserver")
		if _, err := os.Stat(next); err == nil {
			return next, nil
		}
	}
	if p, err := exec.LookPath("zkserver"); err == nil {
		return p, nil
	}
	return "", errors.New("can't find zkserver: run make build, or pass -bin")
}
