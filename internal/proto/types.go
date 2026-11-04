// Package proto defines everything that crosses a process boundary: the
// client wire protocol, the commands stored in the Raft log, error codes and
// path rules.
//
// Protocol order on a client connection: the client sends one ConnectRequest
// and then Requests; the server sends one ConnectResponse and then
// ServerFrames (responses and watch events on the same FIFO stream).
package proto

import "fmt"

// OpCode identifies a client request. The zero value is invalid.
type OpCode uint8

const (
	OpCreate OpCode = iota + 1
	OpDelete
	OpSetData
	OpGetData
	OpExists
	OpGetChildren
	OpSync
	OpPing
	OpCloseSession
	OpSetWatches
	OpServerInfo
)

// CreateMode holds bit flags for a new node. Persistent is the zero value.
type CreateMode uint8

const (
	ModePersistent CreateMode = 0
	ModeEphemeral  CreateMode = 1
	ModeSequential CreateMode = 2
)

// Ephemeral reports whether the node is deleted when its session ends.
func (m CreateMode) Ephemeral() bool { return m&ModeEphemeral != 0 }

// Sequential reports whether the server appends a sequence number to the name.
func (m CreateMode) Sequential() bool { return m&ModeSequential != 0 }

// ErrCode is the result code of an operation. OK is the zero value.
type ErrCode int32

const (
	OK ErrCode = iota
	ErrNoNode
	ErrNodeExists
	ErrBadVersion
	ErrNotEmpty
	ErrNoChildrenForEphemerals
	ErrBadArguments
	ErrSessionExpired
	ErrNotReady
)

var errNames = [...]string{
	OK:                         "OK",
	ErrNoNode:                  "ErrNoNode",
	ErrNodeExists:              "ErrNodeExists",
	ErrBadVersion:              "ErrBadVersion",
	ErrNotEmpty:                "ErrNotEmpty",
	ErrNoChildrenForEphemerals: "ErrNoChildrenForEphemerals",
	ErrBadArguments:            "ErrBadArguments",
	ErrSessionExpired:          "ErrSessionExpired",
	ErrNotReady:                "ErrNotReady",
}

func (e ErrCode) String() string {
	if e >= 0 && int(e) < len(errNames) {
		return errNames[e]
	}
	return fmt.Sprintf("ErrCode(%d)", int32(e))
}

// EventType identifies a watch event. The zero value is invalid.
type EventType uint8

const (
	EventNodeCreated EventType = iota + 1
	EventNodeDeleted
	EventNodeDataChanged
	EventNodeChildrenChanged
	EventSessionExpired
)

// Stat is the metadata kept for every node. Zxids are Raft log indexes;
// times are unix milliseconds stamped by the leader.
type Stat struct {
	Czxid, Mzxid, Pzxid int64
	Ctime, Mtime        int64
	Version, Cversion   int32
	EphemeralOwner      int64
	DataLength          int32
	NumChildren         int32
}

// ConnectRequest opens a new session (SessionID 0) or resumes one.
// Admin connections carry no session and may only send OpServerInfo.
type ConnectRequest struct {
	SessionID int64
	TimeoutMs int32
	LastZxid  int64
	Admin     bool
}

// ConnectResponse answers a ConnectRequest. TimeoutMs is the clamped value.
type ConnectResponse struct {
	Err       ErrCode
	SessionID int64
	TimeoutMs int32
	ServerID  int
}

// Request is one client operation. Seq is set on writes only.
type Request struct {
	Xid        int32
	Op         OpCode
	Seq        int64
	Path       string
	Data       []byte
	Version    int32
	Mode       CreateMode
	Watch      bool
	SetWatches *SetWatches
}

// SetWatches re-registers a client's watches after a reconnect. RelZxid is
// the client's lastZxid; the server fires at once for changes after it.
type SetWatches struct {
	RelZxid int64
	Data    []string
	Exist   []string
	Child   []string
}

// Response answers the Request with the same Xid. Zxid is the server's
// lastApplied index when the response was sent.
type Response struct {
	Xid      int32
	Zxid     int64
	Err      ErrCode
	Path     string
	Data     []byte
	Stat     Stat
	Exists   bool
	Children []string
	Info     *ServerInfo
}

// WatchEvent is a one-shot watch notification. Zxid is the index of the
// change that fired it.
type WatchEvent struct {
	Type EventType
	Path string
	Zxid int64
}

// ServerFrame is one server-to-client message: exactly one field is set.
type ServerFrame struct {
	Resp  *Response
	Event *WatchEvent
}

// ServerInfo is a server's status, returned by OpServerInfo. Role is
// "leader", "follower" or "candidate".
type ServerInfo struct {
	ID          int
	Role        string
	Term        uint64
	LeaderID    int
	CommitIndex uint64
	LastApplied uint64
	Serving     bool
	Sessions    int
	Watches     int
	Digest      uint64
}
