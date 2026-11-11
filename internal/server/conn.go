package server

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/state"
)

// outboundQueue is how many frames can wait for a client before we give up
// on it. The apply loop must never block on a slow socket (RF-2).
const outboundQueue = 1024

// conn is one client connection. Three goroutines share it: the reader,
// which answers pings itself and queues everything else; the worker, which
// handles one request at a time in arrival order; and the writer, which
// drains the outbound queue. Watch events and responses go through the
// same queue, so the client sees them in the order they happened (G7).
type conn struct {
	s     *Server
	nc    net.Conn
	codec *proto.Codec

	sessionID atomic.Int64
	admin     bool
	// clientClosing is set when the client asked to close its session, so
	// the apply loop doesn't also send it an expiry event.
	clientClosing atomic.Bool

	queue chan *proto.Request
	out   chan *proto.ServerFrame
	outMu sync.Mutex
	// outClosed means no more frames will be queued: either the queue
	// overflowed or we're closing gracefully after the last response.
	outClosed bool

	done      chan struct{}
	closeOnce sync.Once
}

func newConn(s *Server, nc net.Conn) *conn {
	return &conn{
		s:     s,
		nc:    nc,
		codec: proto.NewCodec(nc),
		queue: make(chan *proto.Request, 256),
		out:   make(chan *proto.ServerFrame, outboundQueue),
		done:  make(chan struct{}),
	}
}

// run is the reader goroutine. It owns the connection's lifetime.
func (c *conn) run() {
	defer c.s.wg.Done()
	defer c.close()
	if !c.handshake() {
		return
	}
	c.s.wg.Add(2)
	go c.worker()
	go c.writer()

	for {
		req, err := proto.Recv[proto.Request](c.codec)
		if err != nil {
			return
		}
		if id := c.sessionID.Load(); id != 0 {
			c.s.tracker.touch(id)
		}
		if req.Op == proto.OpPing {
			c.respond(&proto.Response{Xid: req.Xid})
			continue
		}
		select {
		case c.queue <- req:
		case <-c.done:
			return
		}
	}
}

func (c *conn) worker() {
	defer c.s.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case req := <-c.queue:
			c.handle(req)
		}
	}
}

func (c *conn) writer() {
	defer c.s.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case f, ok := <-c.out:
			if !ok {
				// Graceful close: everything queued has been written.
				c.nc.Close()
				return
			}
			if h := c.s.cfg.Hooks; h != nil && h.StallWriter != nil && h.StallWriter(c.sessionID.Load()) {
				<-c.done // a stuck socket: never write again
				return
			}
			if err := c.codec.Send(f); err != nil {
				c.close()
				return
			}
		}
	}
}

// send queues a frame. It never blocks: if the client isn't keeping up and
// the queue is full, the connection is dropped instead (RF-2).
func (c *conn) send(f *proto.ServerFrame) bool {
	c.outMu.Lock()
	if c.outClosed {
		c.outMu.Unlock()
		return false
	}
	select {
	case c.out <- f:
		c.outMu.Unlock()
		return true
	default:
		c.outClosed = true
		c.outMu.Unlock()
		c.s.logger.Warn("client too slow, dropping connection", "session", c.sessionID.Load())
		c.close()
		return false
	}
}

// respond queues a response. Zxid is the server's lastApplied at this
// point, which is what the client uses for read-your-writes (G4).
func (c *conn) respond(r *proto.Response) {
	r.Zxid = int64(c.s.fsm.LastApplied())
	c.send(&proto.ServerFrame{Resp: r})
}

// Notify implements state.Watcher. It's called with the FSM lock held, so
// it must not block.
func (c *conn) Notify(ev proto.WatchEvent) {
	c.send(&proto.ServerFrame{Event: &ev})
}

// closeGracefully lets the writer flush what's queued and then closes the
// socket. A hard close follows after a grace period in case the client
// never drains.
func (c *conn) closeGracefully() {
	c.outMu.Lock()
	if !c.outClosed {
		c.outClosed = true
		close(c.out)
	}
	c.outMu.Unlock()
	time.AfterFunc(time.Second, c.close)
}

// close tears the connection down at once and forgets its watches.
func (c *conn) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		c.nc.Close()
		c.s.wm.RemoveWatcher(c)
		c.s.tracker.detach(c)
		c.s.removeConn(c)
	})
}

// handle runs one request. Admin connections only get OpServerInfo.
func (c *conn) handle(req *proto.Request) {
	resp := &proto.Response{Xid: req.Xid}
	if c.admin {
		if req.Op == proto.OpServerInfo {
			info := c.s.Info()
			resp.Info = &info
		} else {
			resp.Err = proto.ErrBadArguments
		}
		c.respond(resp)
		return
	}
	if req.Op == proto.OpServerInfo {
		info := c.s.Info()
		resp.Info = &info
		c.respond(resp)
		return
	}
	if !c.s.isServing() {
		resp.Err = proto.ErrNotReady
		c.respond(resp)
		return
	}

	var w state.Watcher
	if req.Watch {
		w = c
	}
	switch req.Op {
	case proto.OpGetData:
		resp.Data, resp.Stat, resp.Err = c.s.fsm.Get(req.Path, w)
	case proto.OpExists:
		if resp.Err = proto.ValidatePath(req.Path); resp.Err == proto.OK {
			resp.Stat, resp.Exists = c.s.fsm.Exists(req.Path, w)
		}
	case proto.OpGetChildren:
		resp.Children, resp.Stat, resp.Err = c.s.fsm.Children(req.Path, w)
	case proto.OpSetWatches:
		if req.SetWatches != nil {
			c.s.fsm.SetWatches(req.SetWatches, c)
		}
	case proto.OpCreate, proto.OpDelete, proto.OpSetData, proto.OpSync:
		if !c.write(req, resp) {
			return
		}
	case proto.OpCloseSession:
		c.clientClosing.Store(true)
		cmd := &proto.Command{Type: proto.CmdCloseSession, SessionID: c.sessionID.Load()}
		if _, err := c.s.propose(c.s.ctx, cmd); err != nil {
			resp.Err = errCode(err)
		}
		c.respond(resp)
		c.closeGracefully()
		return
	default:
		resp.Err = proto.ErrBadArguments
	}
	c.respond(resp)
}

// write puts a data operation through the log and fills in the response.
// It returns false when the response was deliberately dropped by a hook.
func (c *conn) write(req *proto.Request, resp *proto.Response) bool {
	cmd := &proto.Command{
		SessionID: c.sessionID.Load(),
		Seq:       req.Seq,
		Path:      req.Path,
		Data:      req.Data,
		Version:   req.Version,
		Mode:      req.Mode,
	}
	switch req.Op {
	case proto.OpCreate:
		cmd.Type = proto.CmdCreate
	case proto.OpDelete:
		cmd.Type = proto.CmdDelete
	case proto.OpSetData:
		cmd.Type = proto.CmdSetData
	case proto.OpSync:
		cmd.Type = proto.CmdSync
		cmd.Seq = 0 // sync has no effect, so a retry is harmless
	}
	res, err := c.s.propose(c.s.ctx, cmd)
	if err != nil {
		resp.Err = errCode(err)
		return true
	}
	if h := c.s.cfg.Hooks; h != nil && h.DropResponseAfterApply != nil && h.DropResponseAfterApply(req.Op) {
		c.close()
		return false
	}
	resp.Err = res.Err
	resp.Path = res.Path
	resp.Stat = res.Stat
	return true
}
