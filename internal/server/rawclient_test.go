package server

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// testLogger stays quiet unless SERVER_DEBUG is set.
func testLogger() *slog.Logger {
	if os.Getenv("SERVER_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// startServer runs one server on DevLog with a free port. mod can change
// the config before the server is built.
func startServer(t testing.TB, mod func(*Config)) *Server {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Consensus = NewDevLog()
	cfg.DataDir = t.TempDir()
	cfg.Logger = testLogger()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ClientListener = ln
	if mod != nil {
		mod(&cfg)
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// rawClient speaks the wire protocol directly, with no retries, pings or
// other cleverness, so the tests pin down exactly what the server does.
type rawClient struct {
	t         testing.TB
	nc        net.Conn
	codec     *proto.Codec
	SessionID int64
	TimeoutMs int32
	xid       int32
	seq       int64
	events    []proto.WatchEvent // events read while waiting for a response
}

func dialRaw(t testing.TB, addr string) *rawClient {
	t.Helper()
	nc, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	r := &rawClient{t: t, nc: nc, codec: proto.NewCodec(nc)}
	t.Cleanup(r.close)
	return r
}

// connect sends the handshake and returns the server's answer.
func (r *rawClient) connect(req proto.ConnectRequest) *proto.ConnectResponse {
	r.t.Helper()
	if err := r.codec.Send(&req); err != nil {
		r.t.Fatal(err)
	}
	resp, err := proto.Recv[proto.ConnectResponse](r.codec)
	if err != nil {
		r.t.Fatalf("reading ConnectResponse: %v", err)
	}
	if resp.Err == proto.OK && !req.Admin {
		r.SessionID, r.TimeoutMs = resp.SessionID, resp.TimeoutMs
	}
	return resp
}

// newSession opens a connection with a brand new session.
func newSession(t testing.TB, addr string, timeoutMs int32) *rawClient {
	t.Helper()
	r := dialRaw(t, addr)
	if resp := r.connect(proto.ConnectRequest{TimeoutMs: timeoutMs}); resp.Err != proto.OK {
		t.Fatalf("connect: %v", resp.Err)
	}
	return r
}

// reconnect opens a new connection that resumes r's session.
func (r *rawClient) reconnect(addr string, lastZxid int64) *rawClient {
	r.t.Helper()
	n := dialRaw(r.t, addr)
	n.seq = r.seq
	if resp := n.connect(proto.ConnectRequest{SessionID: r.SessionID, TimeoutMs: r.TimeoutMs, LastZxid: lastZxid}); resp.Err != proto.OK {
		r.t.Fatalf("reconnect: %v", resp.Err)
	}
	return n
}

func (r *rawClient) close() { r.nc.Close() }

func (r *rawClient) nextSeq() int64 {
	r.seq++
	return r.seq
}

// send writes one request and returns its xid, without waiting.
func (r *rawClient) send(req proto.Request) int32 {
	r.t.Helper()
	r.xid++
	req.Xid = r.xid
	if err := r.codec.Send(&req); err != nil {
		r.t.Fatalf("send: %v", err)
	}
	return req.Xid
}

// recvFrame reads the next frame of any kind.
func (r *rawClient) recvFrame(timeout time.Duration) (*proto.ServerFrame, error) {
	r.nc.SetReadDeadline(time.Now().Add(timeout))
	defer r.nc.SetReadDeadline(time.Time{})
	return proto.Recv[proto.ServerFrame](r.codec)
}

// recvResp reads until the response for xid arrives, keeping any events.
func (r *rawClient) recvResp(xid int32) *proto.Response {
	r.t.Helper()
	for {
		f, err := r.recvFrame(10 * time.Second)
		if err != nil {
			r.t.Fatalf("waiting for response %d: %v", xid, err)
		}
		if f.Event != nil {
			r.events = append(r.events, *f.Event)
			continue
		}
		if f.Resp.Xid == xid {
			return f.Resp
		}
		if f.Resp.Xid != 0 {
			r.t.Fatalf("got response %d while waiting for %d (responses out of order)", f.Resp.Xid, xid)
		}
	}
}

// waitEvent returns the next event, buffered or read, within timeout.
func (r *rawClient) waitEvent(timeout time.Duration) (proto.WatchEvent, bool) {
	if len(r.events) > 0 {
		ev := r.events[0]
		r.events = r.events[1:]
		return ev, true
	}
	deadline := time.Now().Add(timeout)
	for {
		f, err := r.recvFrame(time.Until(deadline))
		if err != nil {
			return proto.WatchEvent{}, false
		}
		if f.Event != nil {
			return *f.Event, true
		}
	}
}

// expectEOF fails unless the server closes the connection within timeout.
func (r *rawClient) expectEOF(timeout time.Duration) {
	r.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, err := r.recvFrame(time.Until(deadline))
		if err == nil {
			continue
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			r.t.Fatalf("connection still open after %v", timeout)
		}
		return
	}
}

func (r *rawClient) call(req proto.Request) *proto.Response {
	r.t.Helper()
	return r.recvResp(r.send(req))
}

func (r *rawClient) create(path string, data []byte, mode proto.CreateMode) *proto.Response {
	r.t.Helper()
	return r.call(proto.Request{Op: proto.OpCreate, Seq: r.nextSeq(), Path: path, Data: data, Mode: mode})
}

func (r *rawClient) mustCreate(path string, data []byte, mode proto.CreateMode) string {
	r.t.Helper()
	resp := r.create(path, data, mode)
	if resp.Err != proto.OK {
		r.t.Fatalf("create %s: %v", path, resp.Err)
	}
	return resp.Path
}

func (r *rawClient) get(path string, watch bool) *proto.Response {
	r.t.Helper()
	return r.call(proto.Request{Op: proto.OpGetData, Path: path, Watch: watch})
}

func (r *rawClient) set(path string, data []byte, version int32) *proto.Response {
	r.t.Helper()
	return r.call(proto.Request{Op: proto.OpSetData, Seq: r.nextSeq(), Path: path, Data: data, Version: version})
}

func (r *rawClient) del(path string, version int32) *proto.Response {
	r.t.Helper()
	return r.call(proto.Request{Op: proto.OpDelete, Seq: r.nextSeq(), Path: path, Version: version})
}

func (r *rawClient) children(path string, watch bool) *proto.Response {
	r.t.Helper()
	return r.call(proto.Request{Op: proto.OpGetChildren, Path: path, Watch: watch})
}

func (r *rawClient) exists(path string, watch bool) *proto.Response {
	r.t.Helper()
	return r.call(proto.Request{Op: proto.OpExists, Path: path, Watch: watch})
}

func (r *rawClient) ping() *proto.Response {
	r.t.Helper()
	return r.call(proto.Request{Op: proto.OpPing})
}

func (r *rawClient) closeSession() *proto.Response {
	r.t.Helper()
	return r.call(proto.Request{Op: proto.OpCloseSession})
}

func (r *rawClient) info() *proto.ServerInfo {
	r.t.Helper()
	resp := r.call(proto.Request{Op: proto.OpServerInfo})
	if resp.Err != proto.OK || resp.Info == nil {
		r.t.Fatalf("info: %v", resp.Err)
	}
	return resp.Info
}
