package main

import (
	"context"
	"errors"
	"flag"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/recipes"
)

// lock waits for a distributed lock, holds it for a while and lets go,
// printing each step. Run a few in different terminals and kill the holder
// to watch the next one take over.
func (c *cli) lock(args []string) error {
	fs := flag.NewFlagSet("lock", flag.ContinueOnError)
	dir := fs.String("dir", "/locks/demo", "lock directory")
	id := fs.String("id", "", "name to print")
	hold := fs.Duration("hold", 5*time.Second, "how long to hold the lock (0 means until Ctrl-C)")
	if _, err := parse(fs, args, 0, 0); err != nil {
		return err
	}
	zk, err := c.connect()
	if err != nil {
		return err
	}
	defer zk.Close()

	sig, stop := untilSignal()
	defer stop()
	m := recipes.NewMutex(zk, *dir)
	c.logf("%s waiting for %s  session 0x%x", *id, *dir, zk.SessionID())
	if err := m.Lock(sig); err != nil {
		return ignoreCancel(sig, err)
	}
	c.logf("%s ACQUIRED  token %d", *id, m.Token())

	var done <-chan time.Time
	if *hold > 0 {
		done = time.After(*hold)
	}
	select {
	case <-done:
	case <-sig.Done():
	case <-m.Lost():
		c.logf("%s LOST the lock (session expired)", *id)
		return errors.New("lock lost")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.Unlock(ctx); err != nil {
		return err
	}
	c.logf("%s RELEASED", *id)
	return nil
}

// elect campaigns for leadership and stays leader until Ctrl-C or until its
// session expires.
func (c *cli) elect(args []string) error {
	fs := flag.NewFlagSet("elect", flag.ContinueOnError)
	dir := fs.String("dir", "/election/demo", "election directory")
	id := fs.String("id", "", "this candidate's id")
	if _, err := parse(fs, args, 0, 0); err != nil || *id == "" {
		return errUsage
	}
	zk, err := c.connect()
	if err != nil {
		return err
	}
	defer zk.Close()

	sig, stop := untilSignal()
	defer stop()
	e := recipes.NewCandidate(zk, *dir, *id)
	c.logf("%s campaigning in %s  session 0x%x", *id, *dir, zk.SessionID())
	if err := e.Campaign(sig); err != nil {
		return ignoreCancel(sig, err)
	}
	c.logf("%s is LEADER", *id)
	select {
	case <-sig.Done():
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c.logf("%s resigning", *id)
		return e.Resign(ctx)
	case <-e.Lost():
		c.logf("%s LOST leadership (session expired)", *id)
		return errors.New("leadership lost")
	}
}
