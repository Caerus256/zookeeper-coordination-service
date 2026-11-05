package state

import (
	"fmt"
	"sort"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// Tree is the namespace of nodes. It does no locking of its own; the FSM
// holds a lock around every call.
type Tree struct {
	nodes map[string]*node // full path -> node
}

type node struct {
	data     []byte
	stat     proto.Stat
	children map[string]struct{} // child names, not full paths
}

// NewTree returns a tree that only has the root node.
func NewTree() *Tree {
	return &Tree{nodes: map[string]*node{"/": {children: map[string]struct{}{}}}}
}

// Create adds a node and returns its final path, which differs from path
// for sequential nodes. owner is the session that owns an ephemeral node.
func (t *Tree) Create(path string, data []byte, mode proto.CreateMode, owner int64, zxid, timeMs int64) (string, proto.ErrCode) {
	if proto.ValidatePath(path) != proto.OK || len(data) > proto.MaxDataSize {
		return "", proto.ErrBadArguments
	}
	if path == "/" {
		return "", proto.ErrNodeExists
	}
	parentPath, _ := proto.Split(path)
	parent, ok := t.nodes[parentPath]
	if !ok {
		return "", proto.ErrNoNode
	}
	if parent.stat.EphemeralOwner != 0 {
		return "", proto.ErrNoChildrenForEphemerals
	}
	if mode.Sequential() {
		// ZooKeeper uses the parent's cversion as the counter, so it keeps
		// going up even after children are deleted.
		path += fmt.Sprintf("%010d", parent.stat.Cversion)
		if len(path) > proto.MaxPathLen {
			return "", proto.ErrBadArguments
		}
	}
	if _, exists := t.nodes[path]; exists {
		return "", proto.ErrNodeExists
	}

	n := &node{
		data:     clone(data),
		children: map[string]struct{}{},
		stat: proto.Stat{
			Czxid: zxid, Mzxid: zxid, Pzxid: zxid,
			Ctime: timeMs, Mtime: timeMs,
			DataLength: int32(len(data)),
		},
	}
	if mode.Ephemeral() {
		n.stat.EphemeralOwner = owner
	}
	t.nodes[path] = n

	_, name := proto.Split(path)
	parent.children[name] = struct{}{}
	parent.stat.Cversion++
	parent.stat.Pzxid = zxid
	parent.stat.NumChildren++
	return path, proto.OK
}

// Delete removes a node with no children. version -1 skips the version check.
func (t *Tree) Delete(path string, version int32, zxid int64) proto.ErrCode {
	if proto.ValidatePath(path) != proto.OK || path == "/" {
		return proto.ErrBadArguments
	}
	n, ok := t.nodes[path]
	if !ok {
		return proto.ErrNoNode
	}
	if version != -1 && version != n.stat.Version {
		return proto.ErrBadVersion
	}
	if len(n.children) > 0 {
		return proto.ErrNotEmpty
	}

	delete(t.nodes, path)
	parentPath, name := proto.Split(path)
	parent := t.nodes[parentPath]
	delete(parent.children, name)
	parent.stat.Cversion++
	parent.stat.Pzxid = zxid
	parent.stat.NumChildren--
	return proto.OK
}

// SetData replaces a node's data. version -1 skips the version check.
func (t *Tree) SetData(path string, data []byte, version int32, zxid, timeMs int64) (proto.Stat, proto.ErrCode) {
	if proto.ValidatePath(path) != proto.OK || len(data) > proto.MaxDataSize {
		return proto.Stat{}, proto.ErrBadArguments
	}
	n, ok := t.nodes[path]
	if !ok {
		return proto.Stat{}, proto.ErrNoNode
	}
	if version != -1 && version != n.stat.Version {
		return proto.Stat{}, proto.ErrBadVersion
	}
	n.data = clone(data)
	n.stat.Version++
	n.stat.Mzxid = zxid
	n.stat.Mtime = timeMs
	n.stat.DataLength = int32(len(data))
	return n.stat, proto.OK
}

// Get returns a node's data and stat. Callers must not modify the data.
func (t *Tree) Get(path string) ([]byte, proto.Stat, proto.ErrCode) {
	if proto.ValidatePath(path) != proto.OK {
		return nil, proto.Stat{}, proto.ErrBadArguments
	}
	n, ok := t.nodes[path]
	if !ok {
		return nil, proto.Stat{}, proto.ErrNoNode
	}
	return n.data, n.stat, proto.OK
}

// Children returns the sorted names of a node's children.
func (t *Tree) Children(path string) ([]string, proto.Stat, proto.ErrCode) {
	if proto.ValidatePath(path) != proto.OK {
		return nil, proto.Stat{}, proto.ErrBadArguments
	}
	n, ok := t.nodes[path]
	if !ok {
		return nil, proto.Stat{}, proto.ErrNoNode
	}
	names := make([]string, 0, len(n.children))
	for name := range n.children {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, n.stat, proto.OK
}

// Stat returns a node's stat and whether the node exists.
func (t *Tree) Stat(path string) (proto.Stat, bool) {
	n, ok := t.nodes[path]
	if !ok {
		return proto.Stat{}, false
	}
	return n.stat, true
}

func clone(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return append([]byte(nil), b...)
}
