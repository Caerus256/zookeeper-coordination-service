package client

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// link is one TCP connection to one server. A client has at most one.
type link struct {
	nc        net.Conn
	codec     *proto.Codec
	addr      string
	done      chan struct{}
	closeOnce sync.Once
}

func newLink(nc net.Conn, addr string) *link {
	return &link{nc: nc, codec: proto.NewCodec(nc), addr: addr, done: make(chan struct{})}
}

func (l *link) close() {
	l.closeOnce.Do(func() {
		close(l.done)
		l.nc.Close()
	})
}

// errLinkLost means the connection went away under a request. Ops wait for
// the reconnect and retry; callers only ever see ErrConnectionLoss.
var errLinkLost = errors.New("zk: link lost")

// attach makes l the live connection and starts its reader and pinger. It
// returns false if the client was shut down meanwhile.
func (c *Client) attach(l *link) bool {
	c.mu.Lock()
	if c.down || c.state == StateExpired || c.state == StateClosed {
		c.mu.Unlock()
		l.close()
		return false
	}
	c.link = l
	c.reconnecting = false
	c.setStateLocked(StateConnected)
	c.mu.Unlock()
	c.log.Info("connected", "server", l.addr, "session", c.sessionID.Load())
	c.wg.Add(2)
	go c.reader(l)
	go c.pinger(l)
	return true
}

// reader takes frames off the wire. Responses wake their callers; events
// go to their watch channels. The read deadline is the liveness check: no
// frame for 2/3 of the timeout means the connection is lost.
func (c *Client) reader(l *link) {
	defer c.wg.Done()
	for {
		c.waitIfFrozen()
		l.nc.SetReadDeadline(time.Now().Add(2 * c.timeout / 3))
		f, err := proto.Recv[proto.ServerFrame](l.codec)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() && c.frozenFor() > 0 {
				continue // the deadline passed because we were frozen
			}
			c.linkLost(l, err)
			return
		}
		// Like a paused process, we don't react to anything until the
		// freeze is over.
		c.waitIfFrozen()
		switch {
		case f.Resp != nil:
			c.noteZxid(f.Resp.Zxid)
			c.deliverResponse(f.Resp)
		case f.Event != nil:
			if !c.handleEvent(f.Event) {
				return
			}
		}
	}
}

// handleEvent fires the watches an event is for. It returns false if the
// event says the session expired.
func (c *Client) handleEvent(ev *proto.WatchEvent) bool {
	// An event moves seenZxid but not lastZxid. One log entry can fire
	// several watches, and if the connection drops between their events,
	// replaying SetWatches from this zxid would skip the rest. Any response
	// with a higher zxid comes after all of them.
	raise(&c.seenZxid, ev.Zxid)
	if ev.Type == proto.EventSessionExpired {
		c.expire()
		return false
	}
	c.fireWatch(*ev)
	return true
}

// pinger keeps the session alive while the client is idle.
func (c *Client) pinger(l *link) {
	defer c.wg.Done()
	t := time.NewTicker(c.timeout / 3)
	defer t.Stop()
	for {
		select {
		case <-l.done:
			return
		case <-c.closed:
			return
		case <-t.C:
			if c.frozenFor() > 0 {
				continue
			}
			if err := l.codec.Send(&proto.Request{Xid: pingXid, Op: proto.OpPing}); err != nil {
				c.linkLost(l, err)
				return
			}
		}
	}
}

// pingXid marks pings, whose responses nobody waits for, and
// setWatchesXid the SetWatches sent while reconnecting, which
// restoreWatches reads itself.
const (
	pingXid       = -1
	setWatchesXid = -2
)

// noteZxid records the zxid of a response, which counts for both views.
func (c *Client) noteZxid(z int64) {
	raise(&c.lastZxid, z)
	raise(&c.seenZxid, z)
}

// raise sets v to z if z is bigger.
func raise(v *atomic.Int64, z int64) {
	for {
		cur := v.Load()
		if z <= cur || v.CompareAndSwap(cur, z) {
			return
		}
	}
}

func (c *Client) deliverResponse(r *proto.Response) {
	if r.Xid < 0 {
		return
	}
	c.mu.Lock()
	call := c.pending[r.Xid]
	delete(c.pending, r.Xid)
	c.mu.Unlock()
	if call != nil {
		call.ch <- callResult{resp: r}
	}
}

// linkLost handles a dead connection. Requests waiting on it are told to
// retry once we're connected again, and unless we're closing, a goroutine
// starts looking for another server.
func (c *Client) linkLost(l *link, err error) {
	c.mu.Lock()
	if c.link != l {
		c.mu.Unlock()
		l.close()
		return
	}
	c.link = nil
	if c.state == StateConnected && !c.closing {
		c.setStateLocked(StateDisconnected)
	}
	c.failPendingLocked(errLinkLost)
	closing := c.closing
	start := !closing && !c.down && !c.reconnecting && c.state == StateDisconnected
	if start {
		c.reconnecting = true
		c.wg.Add(1)
	}
	c.mu.Unlock()
	l.close()
	if !closing {
		c.log.Warn("connection lost", "server", l.addr, "err", err)
	}
	if start {
		go c.reconnect()
	}
}

// reconnect tries the servers in turn, starting with the one after the
// server we lost, until one takes the session back. A server that's behind
// our lastZxid or not serving says ErrNotReady and we move on (G4). If the
// session is gone, we're expired.
func (c *Client) reconnect() {
	defer c.wg.Done()
	backoff := 50 * time.Millisecond
	for {
		c.waitIfFrozen()
		for i := 1; i <= len(c.servers); i++ {
			select {
			case <-c.closed:
				return
			default:
			}
			c.mu.Lock()
			idx := (c.serverIdx + i) % len(c.servers)
			c.mu.Unlock()
			if c.tryResume(idx) {
				return
			}
			if c.State() == StateExpired {
				return
			}
		}
		select {
		case <-c.closed:
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, time.Second)
	}
}

// tryResume resumes the session on servers[idx]. It returns true once we're
// connected (or there's nothing left to do).
func (c *Client) tryResume(idx int) bool {
	addr := c.servers[idx]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := proto.ConnectRequest{
		SessionID: c.sessionID.Load(),
		TimeoutMs: int32(c.timeout / time.Millisecond),
		LastZxid:  c.seenZxid.Load(), // everything we've seen, events included (G4)
	}
	l, resp, err := c.dial(ctx, addr, req)
	if err != nil {
		return false
	}
	switch resp.Err {
	case proto.OK:
	case proto.ErrSessionExpired:
		l.close()
		c.expire()
		return true
	default:
		l.close()
		return false
	}

	// Put our watches back before anything else goes out on this
	// connection, so a retried read can't get ahead of them (G7).
	c.mu.Lock()
	sw := c.setWatchesLocked()
	c.mu.Unlock()
	if sw != nil {
		ok, done := c.restoreWatches(l, sw)
		if !ok {
			l.close()
			return done
		}
	}
	c.mu.Lock()
	c.serverIdx = idx
	c.mu.Unlock()
	if c.attach(l) {
		c.log.Info("reconnected", "server", addr, "session", c.sessionID.Load())
	}
	return true
}

// restoreWatches sends SetWatches on a new connection and waits for the
// answer. The reconnect only counts once the server has said OK: a server
// that took the session but then lost its leader answers ErrNotReady, and
// if we carried on, our watches would never fire there. In that case we try
// another server, and since a failed SetWatches doesn't move lastZxid, the
// next one replays from the same place.
//
// Events for changes we missed arrive before the answer and are handled as
// usual. ok is false if the connection can't be used. done is true when
// there's nothing left to try, because the session expired.
func (c *Client) restoreWatches(l *link, sw *proto.SetWatches) (ok, done bool) {
	if err := l.codec.Send(&proto.Request{Xid: setWatchesXid, Op: proto.OpSetWatches, SetWatches: sw}); err != nil {
		return false, false
	}
	l.nc.SetReadDeadline(time.Now().Add(2 * c.timeout / 3))
	defer l.nc.SetReadDeadline(time.Time{})
	for {
		f, err := proto.Recv[proto.ServerFrame](l.codec)
		if err != nil {
			return false, false
		}
		switch {
		case f.Event != nil:
			if !c.handleEvent(f.Event) {
				return false, true
			}
		case f.Resp != nil && f.Resp.Xid == setWatchesXid:
			if f.Resp.Err != proto.OK {
				c.log.Warn("server couldn't restore watches", "server", l.addr, "err", f.Resp.Err)
				return false, false
			}
			c.noteZxid(f.Resp.Zxid)
			return true, false
		}
	}
}

// waitConnected blocks until the client is connected again, or it can't be.
func (c *Client) waitConnected(ctx context.Context) error {
	for {
		c.mu.Lock()
		st, changed, down := c.state, c.stateChanged, c.down
		c.mu.Unlock()
		switch {
		case st == StateConnected:
			return nil
		case st == StateExpired:
			return ErrSessionExpired
		case st == StateClosed || down:
			return ErrClosed
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return errors.Join(ErrConnectionLoss, ctx.Err())
		case <-c.closed:
			return ErrClosed
		}
	}
}

// failPendingLocked answers every outstanding call with err. c.mu is held.
func (c *Client) failPendingLocked(err error) {
	for xid, call := range c.pending {
		delete(c.pending, xid)
		call.ch <- callResult{err: err}
	}
}

// expire is the end of the session: nothing works after this.
func (c *Client) expire() {
	c.expiredOnce.Do(func() {
		c.mu.Lock()
		l := c.link
		c.link = nil
		c.setStateLocked(StateExpired)
		c.failPendingLocked(ErrSessionExpired)
		c.expireWatchesLocked()
		c.mu.Unlock()
		close(c.expired)
		if l != nil {
			l.close()
		}
		c.log.Warn("session expired", "session", c.sessionID.Load())
	})
}

// roundTrip sends one request on the current connection and waits for its
// response, ctx, or the connection to die.
func (c *Client) roundTrip(ctx context.Context, req *proto.Request) (*proto.Response, error) {
	c.mu.Lock()
	switch c.state {
	case StateClosed:
		c.mu.Unlock()
		return nil, ErrClosed
	case StateExpired:
		c.mu.Unlock()
		return nil, ErrSessionExpired
	}
	l := c.link
	if l == nil {
		c.mu.Unlock()
		return nil, errLinkLost
	}
	req.Xid = c.xid.Add(1)
	if req.Xid <= 0 { // wrapped: skip 0 and the ping marker
		c.xid.Store(1)
		req.Xid = 1
	}
	call := &call{ch: make(chan callResult, 1)}
	c.pending[req.Xid] = call
	c.mu.Unlock()

	if err := l.codec.Send(req); err != nil {
		c.forget(req.Xid)
		c.linkLost(l, err)
		return nil, errLinkLost
	}
	select {
	case res := <-call.ch:
		return res.resp, res.err
	case <-ctx.Done():
		c.forget(req.Xid)
		return nil, errors.Join(ErrConnectionLoss, ctx.Err())
	}
}

func (c *Client) forget(xid int32) {
	c.mu.Lock()
	delete(c.pending, xid)
	c.mu.Unlock()
}

// do runs a request, retrying while the server says ErrNotReady (no
// leader yet, or a write that didn't get through the log in time) and
// after the connection drops, until ctx runs out. The request keeps its
// seq, so a retried write is applied once (G2).
func (c *Client) do(ctx context.Context, req *proto.Request) (*proto.Response, error) {
	backoff := 50 * time.Millisecond
	for {
		resp, err := c.roundTrip(ctx, req)
		if errors.Is(err, errLinkLost) {
			if err := c.waitConnected(ctx); err != nil {
				return nil, err
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if resp.Err != proto.ErrNotReady {
			return resp, codeErr(resp.Err)
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(ErrConnectionLoss, ctx.Err())
		case <-c.closed:
			return nil, ErrClosed
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, time.Second)
	}
}
