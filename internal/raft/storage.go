package raft

import "sync"

// HardState is what Raft must not forget across a crash besides the log.
// VotedFor 0 means "no vote this term", since node ids start at 1.
type HardState struct {
	Term     uint64
	VotedFor int
}

// Entry is one log entry. Data == nil is a leader's no-op.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Storage keeps the HardState and the log. Every call must be durable when it
// returns, because Raft replies to other nodes right after.
type Storage interface {
	LoadState() (HardState, []Entry, error)
	SaveHardState(HardState) error
	Append([]Entry) error
	TruncateFrom(index uint64) error // removes entries with Index >= index
	Close() error
}

// MemStorage keeps everything in memory. Tests use it, and reuse the same one
// when they "restart" a node, so it behaves like a disk that survived.
type MemStorage struct {
	mu      sync.Mutex
	hs      HardState
	entries []Entry
}

func NewMemStorage() *MemStorage { return &MemStorage{} }

func (m *MemStorage) LoadState() (HardState, []Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hs, cloneEntries(m.entries), nil
}

func (m *MemStorage) SaveHardState(hs HardState) error {
	m.mu.Lock()
	m.hs = hs
	m.mu.Unlock()
	return nil
}

func (m *MemStorage) Append(es []Entry) error {
	m.mu.Lock()
	m.entries = append(m.entries, cloneEntries(es)...)
	m.mu.Unlock()
	return nil
}

func (m *MemStorage) TruncateFrom(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept := m.entries[:0]
	for _, e := range m.entries {
		if e.Index < index {
			kept = append(kept, e)
		}
	}
	m.entries = kept
	return nil
}

func (m *MemStorage) Close() error { return nil }

// cloneEntries deep-copies entries so the caller and storage never share
// the Data slices.
func cloneEntries(es []Entry) []Entry {
	if es == nil {
		return nil
	}
	out := make([]Entry, len(es))
	for i, e := range es {
		out[i] = e
		if e.Data != nil {
			out[i].Data = append([]byte(nil), e.Data...)
		}
	}
	return out
}
