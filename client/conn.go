package client

import (
	"context"
	"errors"
	"net"
	"sync"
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

// attach makes l the live connection and starts its reader and pinger.
func (c *Client) attach(l *link) {
	c.mu.Lock()
	c.link = l
	c.setStateLocked(StateConnected)
	c.mu.Unlock()
	c.log.Info("connected", "server", l.addr, "session", c.sessionID.Load())
	c.wg.Add(2)
	go c.reader(l)
	go c.pinger(l)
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
			c.noteZxid(f.Event.Zxid)
			if f.Event.Type == proto.EventSessionExpired {
				c.expire()
				return
			}
			c.fireWatch(*f.Event)
		}
	}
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

// pingXid marks pings, which have no caller waiting for them.
const pingXid = -1

func (c *Client) noteZxid(z int64) {
	for {
		cur := c.lastZxid.Load()
		if z <= cur || c.lastZxid.CompareAndSwap(cur, z) {
			return
		}
	}
}

func (c *Client) deliverResponse(r *proto.Response) {
	if r.Xid == pingXid {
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

// linkLost handles a dead connection. Everything waiting on it fails with
// ErrConnectionLoss. Reconnecting to another server is Task 13's job and
// hooks in here.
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
	c.failPendingLocked(ErrConnectionLoss)
	closing := c.closing
	c.mu.Unlock()
	l.close()
	if !closing {
		c.log.Warn("connection lost", "server", l.addr, "err", err)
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
		return nil, ErrConnectionLoss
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
		return nil, ErrConnectionLoss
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
// leader yet, or a write that didn't get through the log in time). The
// request keeps its xid-independent fields, including its seq, so a
// retried write is applied once (G2).
func (c *Client) do(ctx context.Context, req *proto.Request) (*proto.Response, error) {
	backoff := 50 * time.Millisecond
	for {
		resp, err := c.roundTrip(ctx, req)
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
