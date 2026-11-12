package client

import (
	"context"
	"errors"
	"strings"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// write sends a mutating request. Only one is outstanding per session,
// and each gets the next seq, which is what makes retries safe (G2, D6).
func (c *Client) write(ctx context.Context, req *proto.Request) (*proto.Response, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	req.Seq = c.seq.Add(1)
	return c.do(ctx, req)
}

// Create makes a node and returns its path, which has a sequence number
// appended for sequential nodes.
func (c *Client) Create(ctx context.Context, path string, data []byte, mode proto.CreateMode) (string, error) {
	resp, err := c.write(ctx, &proto.Request{Op: proto.OpCreate, Path: path, Data: data, Mode: mode})
	if err != nil {
		return "", err
	}
	return resp.Path, nil
}

// Delete removes a node. version -1 skips the version check.
func (c *Client) Delete(ctx context.Context, path string, version int32) error {
	_, err := c.write(ctx, &proto.Request{Op: proto.OpDelete, Path: path, Version: version})
	return err
}

// SetData replaces a node's data. version -1 skips the version check.
func (c *Client) SetData(ctx context.Context, path string, data []byte, version int32) (Stat, error) {
	resp, err := c.write(ctx, &proto.Request{Op: proto.OpSetData, Path: path, Data: data, Version: version})
	if err != nil {
		return Stat{}, err
	}
	return resp.Stat, nil
}

// Get reads a node from the server's local copy (G5).
func (c *Client) Get(ctx context.Context, path string) ([]byte, Stat, error) {
	resp, err := c.do(ctx, &proto.Request{Op: proto.OpGetData, Path: path})
	if err != nil {
		return nil, Stat{}, err
	}
	return resp.Data, resp.Stat, nil
}

// GetW is Get plus a one-shot watch that fires on the next change or
// deletion of the node.
func (c *Client) GetW(ctx context.Context, path string) ([]byte, Stat, <-chan Event, error) {
	w := c.addWatch(path, kindData)
	resp, err := c.do(ctx, &proto.Request{Op: proto.OpGetData, Path: path, Watch: true})
	if err != nil {
		c.dropWatch(path, kindData, w)
		return nil, Stat{}, nil, err
	}
	return resp.Data, resp.Stat, w.ch, nil
}

// Exists reports whether a node exists.
func (c *Client) Exists(ctx context.Context, path string) (bool, Stat, error) {
	resp, err := c.do(ctx, &proto.Request{Op: proto.OpExists, Path: path})
	if err != nil {
		return false, Stat{}, err
	}
	return resp.Exists, resp.Stat, nil
}

// ExistsW is Exists plus a watch that fires when the node is created,
// changed or deleted. Unlike GetW it works on a node that isn't there yet.
func (c *Client) ExistsW(ctx context.Context, path string) (bool, Stat, <-chan Event, error) {
	w := c.addWatch(path, kindData)
	resp, err := c.do(ctx, &proto.Request{Op: proto.OpExists, Path: path, Watch: true})
	if err != nil {
		c.dropWatch(path, kindData, w)
		return false, Stat{}, nil, err
	}
	if !resp.Exists {
		c.markExistWatch(w)
	}
	return resp.Exists, resp.Stat, w.ch, nil
}

// Children lists a node's children, sorted.
func (c *Client) Children(ctx context.Context, path string) ([]string, Stat, error) {
	resp, err := c.do(ctx, &proto.Request{Op: proto.OpGetChildren, Path: path})
	if err != nil {
		return nil, Stat{}, err
	}
	return resp.Children, resp.Stat, nil
}

// ChildrenW is Children plus a watch that fires when a child is added or
// removed, or the node itself is deleted.
func (c *Client) ChildrenW(ctx context.Context, path string) ([]string, Stat, <-chan Event, error) {
	w := c.addWatch(path, kindChild)
	resp, err := c.do(ctx, &proto.Request{Op: proto.OpGetChildren, Path: path, Watch: true})
	if err != nil {
		c.dropWatch(path, kindChild, w)
		return nil, Stat{}, nil, err
	}
	return resp.Children, resp.Stat, w.ch, nil
}

// Sync waits until the server we're connected to has applied everything
// that was committed before the call. A read after it is linearizable (G6).
func (c *Client) Sync(ctx context.Context, path string) error {
	_, err := c.do(ctx, &proto.Request{Op: proto.OpSync, Path: path})
	return err
}

// EnsurePath creates path and any missing parents as persistent nodes.
// Nodes that already exist are fine.
func (c *Client) EnsurePath(ctx context.Context, path string) error {
	if proto.ValidatePath(path) != proto.OK {
		return ErrBadArguments
	}
	if path == "/" {
		return nil
	}
	parts := strings.Split(path[1:], "/")
	cur := ""
	for _, p := range parts {
		cur += "/" + p
		if _, err := c.Create(ctx, cur, nil, Persistent); err != nil && !errors.Is(err, ErrNodeExists) {
			return err
		}
	}
	return nil
}
