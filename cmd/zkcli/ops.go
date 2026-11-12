package main

import (
	"context"
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// data runs one of the data commands.
func (c *cli) data(cmd string, args []string) error {
	if cmd == "info" {
		return c.info()
	}
	run, ok := map[string]func(*client.Client, []string) error{
		"create": c.create, "get": c.get, "set": c.set, "delete": c.del,
		"ls": c.ls, "stat": c.stat, "sync": c.sync, "watch": c.watch, "hold": c.hold,
	}[cmd]
	if !ok {
		return fmt.Errorf("unknown command %q", cmd)
	}
	zk, err := c.connect()
	if err != nil {
		return err
	}
	defer zk.Close()
	return run(zk, args)
}

// parse reads a command's own flags and checks how many arguments are left.
// Flags may come before, between or after the arguments (the help shows
// "set PATH DATA -v N"); everything after "--" is an argument.
func parse(fs *flag.FlagSet, args []string, min, max int) ([]string, error) {
	fs.SetOutput(new(strings.Builder)) // our own error message is enough
	var rest []string
	for len(args) > 0 {
		if err := fs.Parse(args); err != nil {
			return nil, errUsage
		}
		left := fs.Args()
		if used := len(args) - len(left); used > 0 && args[used-1] == "--" {
			rest = append(rest, left...) // the flag package ate a "--"
			break
		}
		if len(left) == 0 {
			break
		}
		rest, args = append(rest, left[0]), left[1:]
	}
	if len(rest) < min || len(rest) > max {
		return nil, errUsage
	}
	return rest, nil
}

func (c *cli) create(zk *client.Client, args []string) error {
	fs := flag.NewFlagSet("create", flag.ContinueOnError)
	eph := fs.Bool("e", false, "ephemeral")
	seq := fs.Bool("s", false, "sequential")
	rest, err := parse(fs, args, 1, 2)
	if err != nil {
		return err
	}
	mode := client.Persistent
	if *eph {
		mode |= client.Ephemeral
	}
	if *seq {
		mode |= client.Sequential
	}
	ctx, cancel := opCtx()
	defer cancel()
	path, err := zk.Create(ctx, rest[0], []byte(arg(rest, 1)), mode)
	if err != nil {
		return err
	}
	fmt.Fprintln(c.out, path)
	return nil
}

func (c *cli) get(zk *client.Client, args []string) error {
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	watch := fs.Bool("w", false, "wait for the next change")
	rest, err := parse(fs, args, 1, 1)
	if err != nil {
		return err
	}
	ctx, cancel := opCtx()
	defer cancel()
	if !*watch {
		data, _, err := zk.Get(ctx, rest[0])
		if err == nil {
			fmt.Fprintln(c.out, string(data))
		}
		return err
	}
	data, _, ch, err := zk.GetW(ctx, rest[0])
	if err != nil {
		return err
	}
	fmt.Fprintln(c.out, string(data))
	return c.waitOne(ch)
}

func (c *cli) set(zk *client.Client, args []string) error {
	fs := flag.NewFlagSet("set", flag.ContinueOnError)
	version := fs.Int("v", -1, "expected version (-1 for any)")
	rest, err := parse(fs, args, 2, 2)
	if err != nil {
		return err
	}
	ctx, cancel := opCtx()
	defer cancel()
	st, err := zk.SetData(ctx, rest[0], []byte(rest[1]), int32(*version))
	if err == nil {
		fmt.Fprintf(c.out, "version %d\n", st.Version)
	}
	return err
}

func (c *cli) del(zk *client.Client, args []string) error {
	fs := flag.NewFlagSet("delete", flag.ContinueOnError)
	version := fs.Int("v", -1, "expected version (-1 for any)")
	rest, err := parse(fs, args, 1, 1)
	if err != nil {
		return err
	}
	ctx, cancel := opCtx()
	defer cancel()
	return zk.Delete(ctx, rest[0], int32(*version))
}

func (c *cli) ls(zk *client.Client, args []string) error {
	fs := flag.NewFlagSet("ls", flag.ContinueOnError)
	watch := fs.Bool("w", false, "wait for the children to change")
	rest, err := parse(fs, args, 1, 1)
	if err != nil {
		return err
	}
	ctx, cancel := opCtx()
	defer cancel()
	var kids []string
	var ch <-chan client.Event
	if *watch {
		kids, _, ch, err = zk.ChildrenW(ctx, rest[0])
	} else {
		kids, _, err = zk.Children(ctx, rest[0])
	}
	if err != nil {
		return err
	}
	for _, k := range kids {
		fmt.Fprintln(c.out, k)
	}
	if ch != nil {
		return c.waitOne(ch)
	}
	return nil
}

func (c *cli) stat(zk *client.Client, args []string) error {
	rest, err := parse(flag.NewFlagSet("stat", flag.ContinueOnError), args, 1, 1)
	if err != nil {
		return err
	}
	ctx, cancel := opCtx()
	defer cancel()
	ok, st, err := zk.Exists(ctx, rest[0])
	if err != nil {
		return err
	}
	if !ok {
		return client.ErrNoNode
	}
	fmt.Fprintf(c.out, "czxid %d\nmzxid %d\npzxid %d\nversion %d\ncversion %d\nephemeralOwner 0x%x\ndataLength %d\nnumChildren %d\n",
		st.Czxid, st.Mzxid, st.Pzxid, st.Version, st.Cversion, st.EphemeralOwner, st.DataLength, st.NumChildren)
	return nil
}

func (c *cli) sync(zk *client.Client, args []string) error {
	rest, err := parse(flag.NewFlagSet("sync", flag.ContinueOnError), args, 1, 1)
	if err != nil {
		return err
	}
	ctx, cancel := opCtx()
	defer cancel()
	return zk.Sync(ctx, rest[0])
}

// info asks every server for its status. It doesn't need a session.
func (c *cli) info() error {
	for _, addr := range c.servers {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		in, err := client.ServerInfo(ctx, addr)
		cancel()
		if err != nil {
			fmt.Fprintf(c.out, "%-21s  down (%v)\n", addr, err)
			continue
		}
		serving := "serving"
		if !in.Serving {
			serving = "not serving"
		}
		fmt.Fprintf(c.out, "%-21s  server %d  %-9s  term %d  leader %d  commit %d  applied %d  %s  sessions %d  watches %d\n",
			addr, in.ID, in.Role, in.Term, in.LeaderID, in.CommitIndex, in.LastApplied, serving, in.Sessions, in.Watches)
	}
	return nil
}

// watch prints every change to a node until Ctrl-C, setting a new watch
// after each event. A change that happens in between two watches is
// still seen, because each new watch starts from the node's current state.
func (c *cli) watch(zk *client.Client, args []string) error {
	rest, err := parse(flag.NewFlagSet("watch", flag.ContinueOnError), args, 1, 1)
	if err != nil {
		return err
	}
	path := rest[0]
	ctx, stop := untilSignal()
	defer stop()
	for {
		ok, st, dataCh, err := zk.ExistsW(ctx, path)
		if err != nil {
			return ignoreCancel(ctx, err)
		}
		var kidsCh <-chan client.Event
		if ok {
			var kids []string
			if kids, _, kidsCh, err = zk.ChildrenW(ctx, path); err != nil && ctx.Err() == nil {
				kidsCh = nil // deleted in between; the data watch will tell us
			}
			c.logf("%s  version %d  children %v", path, st.Version, kids)
		} else {
			c.logf("%s  does not exist", path)
		}
		select {
		case ev := <-dataCh:
			c.logf("event  %s  %s", eventName(ev.Type), ev.Path)
		case ev := <-kidsCh:
			c.logf("event  %s  %s", eventName(ev.Type), ev.Path)
		case <-ctx.Done():
			return nil
		}
	}
}

// hold creates an ephemeral node and keeps the session open until Ctrl-C
// (or until the process is killed, which is the session expiry demo).
func (c *cli) hold(zk *client.Client, args []string) error {
	rest, err := parse(flag.NewFlagSet("hold", flag.ContinueOnError), args, 1, 2)
	if err != nil {
		return err
	}
	states := zk.WatchState()
	ctx, cancel := opCtx()
	path, err := zk.Create(ctx, rest[0], []byte(arg(rest, 1)), client.Ephemeral)
	cancel()
	if err != nil {
		return err
	}
	c.logf("holding %s  session 0x%x  server %s", path, zk.SessionID(), zk.ConnectedServer())

	sig, stop := untilSignal()
	defer stop()
	for {
		select {
		case st := <-states:
			c.logf("session 0x%x is %s  server %s", zk.SessionID(), st, zk.ConnectedServer())
			if st == client.StateExpired {
				return client.ErrSessionExpired
			}
		case <-sig.Done():
			c.logf("closing the session, %s goes away", path)
			return nil
		}
	}
}

// waitOne waits for one watch event and prints it.
func (c *cli) waitOne(ch <-chan client.Event) error {
	sig, stop := untilSignal()
	defer stop()
	select {
	case ev := <-ch:
		fmt.Fprintf(c.out, "event %s %s\n", eventName(ev.Type), ev.Path)
	case <-sig.Done():
	}
	return nil
}

func eventName(t proto.EventType) string {
	switch t {
	case proto.EventNodeCreated:
		return "NodeCreated"
	case proto.EventNodeDeleted:
		return "NodeDeleted"
	case proto.EventNodeDataChanged:
		return "NodeDataChanged"
	case proto.EventNodeChildrenChanged:
		return "NodeChildrenChanged"
	case proto.EventSessionExpired:
		return "SessionExpired"
	}
	return fmt.Sprintf("Event(%d)", t)
}

func arg(args []string, i int) string {
	if i < len(args) {
		return args[i]
	}
	return ""
}

func ignoreCancel(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil
	}
	return err
}
