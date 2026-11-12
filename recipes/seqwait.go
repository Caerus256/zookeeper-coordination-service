package recipes

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/Caerus256/zookeeper-coordination-service/client"
)

// Test hooks. testHookBeforeExists runs between listing the children and
// watching the predecessor; testHookWoken runs whenever a waiter is woken
// by its watch.
var (
	testHookBeforeExists func()
	testHookWoken        func()
)

// enqueue joins the queue in dir: it makes sure dir exists and creates an
// ephemeral sequential node there. It returns the node's name, not its path.
// If the create's reply is lost, the client retries with the same seq and
// gets the same node back, so we never leave a stray node in the queue.
func enqueue(ctx context.Context, c *client.Client, dir, prefix string, data []byte) (string, error) {
	if err := c.EnsurePath(ctx, dir); err != nil {
		return "", err
	}
	path, err := c.Create(ctx, dir+"/"+prefix, data, client.EphemeralSequential)
	if err != nil {
		return "", err
	}
	return path[len(dir)+1:], nil
}

// waitTurn blocks until name is the first node in the queue. Each waiter
// only watches the node just before its own, so when the first one leaves
// only the next one wakes up (no herd effect).
func waitTurn(ctx context.Context, c *client.Client, dir, prefix, name string) error {
	for {
		names, err := queue(ctx, c, dir, prefix)
		if err != nil {
			return err
		}
		i := slices.Index(names, name)
		switch {
		case i < 0:
			// Our node is gone, which means our session ended.
			return client.ErrSessionExpired
		case i == 0:
			return nil
		}

		if testHookBeforeExists != nil {
			testHookBeforeExists()
		}
		ok, _, ch, err := c.ExistsW(ctx, dir+"/"+names[i-1])
		if err != nil {
			return err
		}
		if !ok {
			continue // it left between the list and the watch: look again now
		}
		select {
		case <-ch:
			if testHookWoken != nil {
				testHookWoken()
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-c.Expired():
			return client.ErrSessionExpired
		}
	}
}

// queue lists the nodes in dir with prefix, oldest first.
func queue(ctx context.Context, c *client.Client, dir, prefix string) ([]string, error) {
	kids, _, err := c.Children(ctx, dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, k := range kids {
		if strings.HasPrefix(k, prefix) {
			if _, err := seqOf(k); err == nil {
				names = append(names, k)
			}
		}
	}
	slices.SortFunc(names, func(a, b string) int {
		x, _ := seqOf(a)
		y, _ := seqOf(b)
		return int(x - y)
	})
	return names, nil
}

// seqOf reads the 10-digit sequence number the server put at the end of a
// sequential node's name.
func seqOf(name string) (int64, error) {
	if len(name) < 10 {
		return 0, errors.New("recipes: name has no sequence number: " + name)
	}
	digits := name[len(name)-10:]
	for _, r := range digits {
		if r < '0' || r > '9' {
			return 0, errors.New("recipes: name has no sequence number: " + name)
		}
	}
	return strconv.ParseInt(digits, 10, 64)
}
