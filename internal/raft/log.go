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

// term returns the term at index i, which must be <= lastIndex.
func (l *raftLog) term(i uint64) uint64 { return l.entries[i].Term }

func (l *raftLog) append(es ...Entry) { l.entries = append(l.entries, es...) }

// between returns a copy of the entries with lo <= index < hi.
func (l *raftLog) between(lo, hi uint64) []Entry {
	return append([]Entry(nil), l.entries[lo:hi]...)
}

// truncateFrom drops every entry with index >= i.
func (l *raftLog) truncateFrom(i uint64) { l.entries = l.entries[:i] }

// firstIndexOf returns the first index that has term t. The caller knows
// the term is in the log.
func (l *raftLog) firstIndexOf(t uint64) uint64 {
	i := uint64(1)
	for l.entries[i].Term != t {
		i++
	}
	return i
}

// lastIndexOf returns the last index with term t, or false if t isn't in
// the log at all.
func (l *raftLog) lastIndexOf(t uint64) (uint64, bool) {
	for i := l.lastIndex(); i > 0; i-- {
		switch term := l.entries[i].Term; {
		case term == t:
			return i, true
		case term < t:
			return 0, false // terms only go down from here
		}
	}
	return 0, false
}
