package proto

import (
	"encoding/gob"
	"io"
	"sync"
)

// Codec sends and receives gob-encoded messages over one connection. One gob
// stream per direction, so type information is sent only once.
type Codec struct {
	sendMu sync.Mutex
	enc    *gob.Encoder
	recvMu sync.Mutex
	dec    *gob.Decoder
}

// NewCodec wraps a connection.
func NewCodec(rw io.ReadWriter) *Codec {
	return &Codec{enc: gob.NewEncoder(rw), dec: gob.NewDecoder(rw)}
}

// Send encodes v. It is safe to call from several goroutines.
func (c *Codec) Send(v any) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return c.enc.Encode(v)
}

// Recv decodes the next message as a T. It always decodes into a new value:
// gob skips zero-valued fields, so a reused value would keep stale fields
// from the previous message.
func Recv[T any](c *Codec) (*T, error) {
	c.recvMu.Lock()
	defer c.recvMu.Unlock()
	v := new(T)
	if err := c.dec.Decode(v); err != nil {
		return nil, err
	}
	return v, nil
}
