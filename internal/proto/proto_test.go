package proto

import (
	"net"
	"strings"
	"testing"

	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// pipe returns a sending and a receiving codec joined by an in-memory connection.
func pipe(t *testing.T) (*Codec, *Codec) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })
	return NewCodec(a), NewCodec(b)
}

func TestCodecRoundTrip(t *testing.T) {
	sender, receiver := pipe(t)
	conn := ConnectRequest{SessionID: 7, TimeoutMs: 5000, LastZxid: 9}
	req := Request{Xid: 1, Op: OpCreate, Path: "/a", Data: []byte("x"), Mode: ModeEphemeral | ModeSequential}

	errc := make(chan error, 1)
	go func() {
		if err := sender.Send(&conn); err != nil {
			errc <- err
			return
		}
		errc <- sender.Send(&req)
	}()

	gotConn, err := Recv[ConnectRequest](receiver)
	tu.NoErr(t, err)
	tu.Eq(t, *gotConn, conn)
	gotReq, err := Recv[Request](receiver)
	tu.NoErr(t, err)
	tu.Eq(t, *gotReq, req)
	tu.NoErr(t, <-errc)
}

// gob skips zero-valued fields, so decoding into a reused value would keep
// Err and Path from the first frame. Recv must hand back a fresh value.
func TestRecvAlwaysFreshValue(t *testing.T) {
	sender, receiver := pipe(t)
	errc := make(chan error, 1)
	go func() {
		if err := sender.Send(&ServerFrame{Resp: &Response{Xid: 1, Err: ErrNoNode, Path: "/x"}}); err != nil {
			errc <- err
			return
		}
		errc <- sender.Send(&ServerFrame{Resp: &Response{Xid: 2}})
	}()

	first, err := Recv[ServerFrame](receiver)
	tu.NoErr(t, err)
	tu.Eq(t, first.Resp.Err, ErrNoNode)
	second, err := Recv[ServerFrame](receiver)
	tu.NoErr(t, err)
	tu.Eq(t, second.Resp.Xid, int32(2))
	tu.Eq(t, second.Resp.Err, OK)
	tu.Eq(t, second.Resp.Path, "")
	tu.NoErr(t, <-errc)
}

func TestCommandEncodeDecode(t *testing.T) {
	c := Command{
		PID:       ProposalID{Server: 2, Boot: 1_700_000_000, N: 42},
		Type:      CmdCreate,
		SessionID: 5,
		Seq:       3,
		TimeMs:    1234,
		Path:      "/a",
		Data:      []byte("v"),
		Version:   7,
		Mode:      ModeSequential,
		TimeoutMs: 5000,
	}
	b, err := EncodeCommand(&c)
	tu.NoErr(t, err)
	got, err := DecodeCommand(b)
	tu.NoErr(t, err)
	tu.Eq(t, *got, c)
}

func TestDecodeCommandRejectsGarbage(t *testing.T) {
	if _, err := DecodeCommand([]byte{0xff, 0x00, 0x13}); err == nil {
		t.Fatal("DecodeCommand accepted garbage")
	}
}

func TestValidatePath(t *testing.T) {
	cases := []struct {
		path string
		want ErrCode
	}{
		{"/", OK},
		{"/a", OK},
		{"/a/b-0000000001", OK},
		{"/" + strings.Repeat("x", MaxPathLen-1), OK}, // exactly MaxPathLen bytes
		{"", ErrBadArguments},
		{"a", ErrBadArguments},
		{"/a/", ErrBadArguments},
		{"//a", ErrBadArguments},
		{"/a/./b", ErrBadArguments},
		{"/a/../b", ErrBadArguments},
		{"/a\x00", ErrBadArguments},
		{"/" + strings.Repeat("x", MaxPathLen), ErrBadArguments}, // one byte over
	}
	for _, c := range cases {
		if got := ValidatePath(c.path); got != c.want {
			t.Errorf("ValidatePath(%q) = %v, want %v", c.path, got, c.want)
		}
	}
}

func TestSplit(t *testing.T) {
	parent, name := Split("/a/b")
	tu.Eq(t, parent, "/a")
	tu.Eq(t, name, "b")
	parent, name = Split("/a")
	tu.Eq(t, parent, "/")
	tu.Eq(t, name, "a")
}

func TestErrCodeString(t *testing.T) {
	tu.Eq(t, OK.String(), "OK")
	tu.Eq(t, ErrNoNode.String(), "ErrNoNode")
	tu.Eq(t, ErrNotReady.String(), "ErrNotReady")
	tu.Eq(t, ErrCode(99).String(), "ErrCode(99)")
}

func TestCreateModeFlags(t *testing.T) {
	m := ModeEphemeral | ModeSequential
	tu.Eq(t, m.Ephemeral(), true)
	tu.Eq(t, m.Sequential(), true)
	tu.Eq(t, ModePersistent.Ephemeral(), false)
	tu.Eq(t, ModePersistent.Sequential(), false)
	tu.Eq(t, ModeSequential.Ephemeral(), false)
}
