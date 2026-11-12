package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// Stat and Event are the wire types, re-exported so callers don't import
// internal/proto.
type (
	Stat  = proto.Stat
	Event = proto.WatchEvent
)

// Create modes.
const (
	Persistent          = proto.ModePersistent
	Ephemeral           = proto.ModeEphemeral
	Sequential          = proto.ModeSequential
	EphemeralSequential = proto.ModeEphemeral | proto.ModeSequential
)

// State is where the client is in its session's life.
type State int

const (
	StateConnecting State = iota
	StateConnected
	StateDisconnected
	StateExpired
	StateClosed
)

func (s State) String() string {
	switch s {
	case StateConnecting:
		return "connecting"
	case StateConnected:
		return "connected"
	case StateDisconnected:
		return "disconnected"
	case StateExpired:
		return "expired"
	case StateClosed:
		return "closed"
	}
	return fmt.Sprintf("State(%d)", int(s))
}

// Client is one session with the ensemble. It's safe for concurrent use.
//
// Ordering rules it keeps (G2, G3, G4): only one write is in flight at a
// time and each carries the next seq, so a retry can be told apart from a
// new write; every response's zxid is remembered as lastZxid, so a
// reconnect can ask a server to be at least that far along.
type Client struct {
	opts    options
	servers []string
	log     *slog.Logger

	sessionID atomic.Int64
	timeout   time.Duration // negotiated session timeout
	// Two views of how far we've read, which differ only while a log entry's
	// watch events are still arriving:
	//   lastZxid: the highest zxid in a response. Every event of every entry
	//     up to here has been delivered, so SetWatches can replay from it.
	//   seenZxid: the highest zxid in a response or an event. The app may
	//     already know about a change this far, so a reconnect must find a
	//     server that has applied it (G4).
	lastZxid atomic.Int64
	seenZxid atomic.Int64
	seq      atomic.Int64
	xid      atomic.Int32
	writeMu  sync.Mutex

	mu            sync.Mutex
	state         State
	stateChanged  chan struct{} // closed and replaced on every state change
	stateWatchers []chan State
	link          *link
	serverIdx     int // index in servers of the one we're (last) connected to
	reconnecting  bool
	pending       map[int32]*call
	watches       map[watchKey][]*watch
	frozenUntil   time.Time
	closing       bool // Close has started: a dropped link is expected
	down          bool // shutdown has started: never reconnect again

	expired     chan struct{}
	expiredOnce sync.Once
	closed      chan struct{}
	closedOnce  sync.Once
	wg          sync.WaitGroup
}

// call is a request waiting for its response.
type call struct {
	ch chan callResult
}

type callResult struct {
	resp *proto.Response
	err  error
}

// Connect opens a new session with the first server that accepts one. It
// keeps trying servers, with backoff, until ctx ends.
func Connect(ctx context.Context, servers []string, opts ...Option) (*Client, error) {
	if len(servers) == 0 {
		return nil, errors.New("zk: no servers given")
	}
	c := &Client{
		opts:         defaultOptions(),
		servers:      append([]string(nil), servers...),
		state:        StateConnecting,
		pending:      map[int32]*call{},
		stateChanged: make(chan struct{}),
		watches:      map[watchKey][]*watch{},
		expired:      make(chan struct{}),
		closed:       make(chan struct{}),
	}
	for _, o := range opts {
		o(&c.opts)
	}
	c.log = c.opts.logger
	if !c.opts.fixedOrder {
		rand.Shuffle(len(c.servers), func(i, j int) { c.servers[i], c.servers[j] = c.servers[j], c.servers[i] })
	}

	backoff := 50 * time.Millisecond
	var lastErr error
	for {
		for i, addr := range c.servers {
			req := proto.ConnectRequest{TimeoutMs: int32(c.opts.sessionTimeout / time.Millisecond)}
			l, resp, err := c.dial(ctx, addr, req)
			if err != nil {
				lastErr = err
				continue
			}
			if resp.Err == proto.ErrNotReady {
				lastErr = fmt.Errorf("%s: not ready", addr)
				l.nc.Close()
				continue
			}
			if resp.Err != proto.OK {
				l.nc.Close()
				return nil, fmt.Errorf("zk: connect to %s: %w", addr, codeErr(resp.Err))
			}
			c.sessionID.Store(resp.SessionID)
			// The session id is the log index of its CreateSession, so we've
			// already seen at least that far.
			c.noteZxid(resp.SessionID)
			c.timeout = time.Duration(resp.TimeoutMs) * time.Millisecond
			c.serverIdx = i
			c.attach(l)
			return c, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("zk: connect: %w (last error: %v)", ErrConnectionLoss, lastErr)
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, time.Second)
	}
}

// dial opens a TCP connection and does the handshake.
func (c *Client) dial(ctx context.Context, addr string, req proto.ConnectRequest) (*link, *proto.ConnectResponse, error) {
	d := net.Dialer{Timeout: 2 * time.Second}
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	l := newLink(nc, addr)
	if deadline, ok := ctx.Deadline(); ok {
		nc.SetDeadline(deadline)
	} else {
		nc.SetDeadline(time.Now().Add(10 * time.Second))
	}
	if err := l.codec.Send(&req); err != nil {
		nc.Close()
		return nil, nil, err
	}
	resp, err := proto.Recv[proto.ConnectResponse](l.codec)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	nc.SetDeadline(time.Time{})
	return l, resp, nil
}

// SessionID is the session's id, which stays the same across reconnects.
func (c *Client) SessionID() int64 { return c.sessionID.Load() }

// ConnectedServer is the address of the server we're talking to, or ""
// while disconnected.
func (c *Client) ConnectedServer() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.link == nil {
		return ""
	}
	return c.link.addr
}

// State reports where the session is.
func (c *Client) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// WatchState returns a new channel that gets every state change from now
// on. Slow readers miss changes rather than block the client.
func (c *Client) WatchState() <-chan State {
	ch := make(chan State, 16)
	c.mu.Lock()
	c.stateWatchers = append(c.stateWatchers, ch)
	c.mu.Unlock()
	return ch
}

// Expired is closed once the server has ended this session.
func (c *Client) Expired() <-chan struct{} { return c.expired }

// setStateLocked changes the state and tells the watchers. c.mu is held.
func (c *Client) setStateLocked(s State) {
	if c.state == s {
		return
	}
	c.log.Debug("state change", "from", c.state, "to", s, "session", c.sessionID.Load())
	c.state = s
	close(c.stateChanged)
	c.stateChanged = make(chan struct{})
	for _, ch := range c.stateWatchers {
		select {
		case ch <- s:
		default:
		}
	}
}

// Close ends the session (its ephemerals go away now) and stops the client.
func (c *Client) Close() error {
	c.mu.Lock()
	st := c.state
	c.closing = true
	c.mu.Unlock()
	if st == StateClosed {
		return nil
	}
	if st == StateConnected {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := c.roundTrip(ctx, &proto.Request{Op: proto.OpCloseSession})
		cancel()
		if err != nil {
			c.log.Debug("close session", "err", err)
		}
	}
	c.shutdown(StateClosed, ErrClosed)
	return nil
}

// Abandon drops the connection and stops every goroutine without closing
// the session, for good. The server will expire it after the timeout, as
// if the process had died. Tests and demos use it.
func (c *Client) Abandon() {
	c.shutdown(StateDisconnected, ErrClosed)
}

// shutdown moves to a final state and tears everything down.
func (c *Client) shutdown(st State, pendingErr error) {
	c.mu.Lock()
	c.down = true
	l := c.link
	c.link = nil
	if c.state != StateExpired || st == StateClosed {
		c.setStateLocked(st)
	}
	c.failPendingLocked(pendingErr)
	if st == StateClosed {
		c.closeWatchesLocked()
	}
	c.mu.Unlock()
	c.closedOnce.Do(func() { close(c.closed) })
	if l != nil {
		l.close()
	}
	c.wg.Wait()
}

// Freeze stops pings, read timeouts and reconnects for d, then carries on.
// It behaves like a GC pause or SIGSTOP inside one process and works on any
// OS. It blocks the caller for d.
func (c *Client) Freeze(d time.Duration) {
	c.mu.Lock()
	c.frozenUntil = time.Now().Add(d)
	c.mu.Unlock()
	select {
	case <-time.After(d):
	case <-c.closed:
	}
}

// frozenFor says how much longer the client is paused, if at all.
func (c *Client) frozenFor() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Until(c.frozenUntil)
}

// waitIfFrozen blocks a background goroutine while the client is frozen.
func (c *Client) waitIfFrozen() {
	for {
		d := c.frozenFor()
		if d <= 0 {
			return
		}
		select {
		case <-time.After(d):
		case <-c.closed:
			return
		}
	}
}

// ServerInfo asks one server for its status over an admin connection.
func ServerInfo(ctx context.Context, addr string) (proto.ServerInfo, error) {
	d := net.Dialer{Timeout: 2 * time.Second}
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return proto.ServerInfo{}, err
	}
	defer nc.Close()
	if deadline, ok := ctx.Deadline(); ok {
		nc.SetDeadline(deadline)
	} else {
		nc.SetDeadline(time.Now().Add(5 * time.Second))
	}
	codec := proto.NewCodec(nc)
	if err := codec.Send(&proto.ConnectRequest{Admin: true}); err != nil {
		return proto.ServerInfo{}, err
	}
	cr, err := proto.Recv[proto.ConnectResponse](codec)
	if err != nil {
		return proto.ServerInfo{}, err
	}
	if cr.Err != proto.OK {
		return proto.ServerInfo{}, codeErr(cr.Err)
	}
	if err := codec.Send(&proto.Request{Xid: 1, Op: proto.OpServerInfo}); err != nil {
		return proto.ServerInfo{}, err
	}
	f, err := proto.Recv[proto.ServerFrame](codec)
	if err != nil {
		return proto.ServerInfo{}, err
	}
	if f.Resp == nil || f.Resp.Info == nil {
		return proto.ServerInfo{}, errors.New("zk: bad ServerInfo reply")
	}
	if f.Resp.Err != proto.OK {
		return proto.ServerInfo{}, codeErr(f.Resp.Err)
	}
	return *f.Resp.Info, nil
}
