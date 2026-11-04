package proto

import (
	"bytes"
	"encoding/gob"
)

// CmdType identifies a replicated command. The zero value is invalid.
type CmdType uint8

const (
	CmdCreateSession CmdType = iota + 1
	CmdCloseSession
	CmdCreate
	CmdDelete
	CmdSetData
	CmdSync
)

// ProposalID lets the proposing server match an applied entry to the request
// waiting for it. Boot differs on every server start, so a restarted server
// never mistakes its own old entries for new ones.
type ProposalID struct {
	Server int32
	Boot   int64
	N      uint64
}

// Command is the payload of one Raft log entry. TimeMs is stamped by the
// leader; applying a command never reads the local clock.
type Command struct {
	PID       ProposalID
	Type      CmdType
	SessionID int64
	Seq       int64
	TimeMs    int64
	Path      string
	Data      []byte
	Version   int32
	Mode      CreateMode
	TimeoutMs int32
}

// EncodeCommand serializes c for the Raft log.
func EncodeCommand(c *Command) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(c); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeCommand parses a Raft log payload written by EncodeCommand.
func DecodeCommand(b []byte) (*Command, error) {
	c := new(Command)
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(c); err != nil {
		return nil, err
	}
	return c, nil
}
