package client

import (
	"errors"
	"fmt"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// Errors an operation can return. Compare them with errors.Is.
var (
	ErrNoNode                  = errors.New("zk: node does not exist")
	ErrNodeExists              = errors.New("zk: node already exists")
	ErrBadVersion              = errors.New("zk: version conflict")
	ErrNotEmpty                = errors.New("zk: node has children")
	ErrNoChildrenForEphemerals = errors.New("zk: ephemeral nodes may not have children")
	ErrBadArguments            = errors.New("zk: bad arguments")
	ErrSessionExpired          = errors.New("zk: session expired")
	// ErrConnectionLoss means the deadline passed while we had no answer.
	// For a write, the operation may or may not have happened.
	ErrConnectionLoss = errors.New("zk: connection loss")
	// ErrClosed means Close or Abandon was called on this client.
	ErrClosed = errors.New("zk: client closed")
)

// codeErr maps a wire error code to one of the errors above.
func codeErr(c proto.ErrCode) error {
	switch c {
	case proto.OK:
		return nil
	case proto.ErrNoNode:
		return ErrNoNode
	case proto.ErrNodeExists:
		return ErrNodeExists
	case proto.ErrBadVersion:
		return ErrBadVersion
	case proto.ErrNotEmpty:
		return ErrNotEmpty
	case proto.ErrNoChildrenForEphemerals:
		return ErrNoChildrenForEphemerals
	case proto.ErrBadArguments:
		return ErrBadArguments
	case proto.ErrSessionExpired:
		return ErrSessionExpired
	case proto.ErrNotReady:
		return ErrConnectionLoss
	}
	return fmt.Errorf("zk: unknown error code %d", int32(c))
}
