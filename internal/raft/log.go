package raft

// raftLog is the in-memory copy of the log. entries[0] is a dummy entry with
// index 0 and term 0, so entries[i] is always the entry at index i. That only
// works because we never compact the log.
type raftLog struct {
	entries []Entry
}

func newRaftLog(saved []Entry) raftLog {
	return raftLog{entries: append([]Entry{{}}, saved...)}
}

func (l *raftLog) lastIndex() uint64 { return uint64(len(l.entries) - 1) }

func (l *raftLog) lastTerm() uint64 { return l.entries[len(l.entries)-1].Term }

func (l *raftLog) append(es ...Entry) { l.entries = append(l.entries, es...) }
