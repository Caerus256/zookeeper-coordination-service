package client

import "github.com/Caerus256/zookeeper-coordination-service/internal/proto"

// watchKind mirrors the server's: data watches come from Get and Exists,
// child watches from Children.
type watchKind uint8

const (
	kindData watchKind = iota
	kindChild
)

type watchKey struct {
	path string
	kind watchKind
}

// watch is one caller waiting for one event. The channel has room for the
// event, so delivering never blocks, and it's closed right after.
type watch struct {
	ch chan Event
	// exist is set for an ExistsW on a node that wasn't there. After a
	// reconnect the server needs to know, because for such a watch the node
	// appearing is the change, not its zxid moving.
	exist bool
}

// addWatch registers a local watch before the request goes out, because
// the server may fire it before the response arrives (G7).
func (c *Client) addWatch(path string, kind watchKind) *watch {
	w := &watch{ch: make(chan Event, 1)}
	k := watchKey{path, kind}
	c.mu.Lock()
	c.watches[k] = append(c.watches[k], w)
	c.mu.Unlock()
	return w
}

// dropWatch removes a watch the server never registered (the read failed).
func (c *Client) dropWatch(path string, kind watchKind, w *watch) {
	k := watchKey{path, kind}
	c.mu.Lock()
	defer c.mu.Unlock()
	ws := c.watches[k]
	for i, x := range ws {
		if x == w {
			ws = append(ws[:i:i], ws[i+1:]...)
			break
		}
	}
	if len(ws) == 0 {
		delete(c.watches, k)
	} else {
		c.watches[k] = ws
	}
	close(w.ch)
}

// kindsFor says which local watches an event fires, same as the server.
// The server sends one NodeDeleted per connection even if we had both a
// data and a child watch on the node, so we fan it out here.
func kindsFor(ev proto.EventType) []watchKind {
	switch ev {
	case proto.EventNodeCreated, proto.EventNodeDataChanged:
		return []watchKind{kindData}
	case proto.EventNodeDeleted:
		return []watchKind{kindData, kindChild}
	case proto.EventNodeChildrenChanged:
		return []watchKind{kindChild}
	}
	return nil
}

// fireWatch hands an event to every watch it matches and removes them.
func (c *Client) fireWatch(ev Event) {
	var fired []*watch
	c.mu.Lock()
	for _, kind := range kindsFor(ev.Type) {
		k := watchKey{ev.Path, kind}
		fired = append(fired, c.watches[k]...)
		delete(c.watches, k)
	}
	c.mu.Unlock()
	for _, w := range fired {
		w.ch <- ev
		close(w.ch)
	}
}

// expireWatchesLocked tells every outstanding watch the session is over.
func (c *Client) expireWatchesLocked() {
	ev := Event{Type: proto.EventSessionExpired, Zxid: c.lastZxid.Load()}
	for k, ws := range c.watches {
		delete(c.watches, k)
		for _, w := range ws {
			w.ch <- ev
			close(w.ch)
		}
	}
}

// markExistWatch notes that w was set on a node that didn't exist.
func (c *Client) markExistWatch(w *watch) {
	c.mu.Lock()
	w.exist = true
	c.mu.Unlock()
}

// setWatchesLocked lists every watch we have, for re-registering them on a
// new server after a reconnect. RelZxid is the last zxid we saw: the server
// fires anything that changed after it straight away.
func (c *Client) setWatchesLocked() *proto.SetWatches {
	if len(c.watches) == 0 {
		return nil
	}
	sw := &proto.SetWatches{RelZxid: c.lastZxid.Load()}
	for k, ws := range c.watches {
		switch {
		case k.kind == kindChild:
			sw.Child = append(sw.Child, k.path)
		case allExist(ws):
			sw.Exist = append(sw.Exist, k.path)
		default:
			sw.Data = append(sw.Data, k.path)
		}
	}
	return sw
}

func allExist(ws []*watch) bool {
	for _, w := range ws {
		if !w.exist {
			return false
		}
	}
	return true
}

// closeWatchesLocked closes every watch channel without an event (Close).
func (c *Client) closeWatchesLocked() {
	for k, ws := range c.watches {
		delete(c.watches, k)
		for _, w := range ws {
			close(w.ch)
		}
	}
}
