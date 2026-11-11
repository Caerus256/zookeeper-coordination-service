package raft

import (
	"context"
	"fmt"
	"time"
)

// MaxAppendEntries caps how many entries go in one AppendEntries RPC, so a
// follower that's far behind catches up in bounded chunks.
const MaxAppendEntries = 256

// startReplicatorsLocked starts one goroutine per peer for this leadership.
// They stop when quit is closed (we stepped down) or the node stops.
func (n *Node) startReplicatorsLocked(term uint64) {
	n.leaderQuit = make(chan struct{})
	n.wake = make(map[int]chan struct{}, len(n.others))
	for _, p := range n.others {
		ch := make(chan struct{}, 1)
		n.wake[p] = ch
		if n.stopped {
			continue
		}
		n.wg.Add(1)
		go n.replicate(p, term, ch, n.leaderQuit)
	}
}

// wakeLocked asks peer's replicator to send now. It never blocks: if a wake
// is already pending, one send covers both.
func (n *Node) wakeLocked(peer int) {
	select {
	case n.wake[peer] <- struct{}{}:
	default:
	}
}

func (n *Node) wakeAllLocked() {
	for _, p := range n.others {
		n.wakeLocked(p)
	}
}

// replicate keeps one peer's log in line with ours. There's only ever one
// AppendEntries in flight per peer, so replies can't arrive out of order and
// a busy leader doesn't flood anyone. Heartbeats are just wakes with nothing
// new to send.
func (n *Node) replicate(peer int, term uint64, wake <-chan struct{}, quit <-chan struct{}) {
	defer n.wg.Done()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-quit:
			return
		case <-wake:
		}
		for {
			args, ok := n.appendArgs(peer, term)
			if !ok {
				return
			}
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin)
			reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)
			cancel()
			if err != nil {
				break // try again on the next heartbeat
			}
			more, ok := n.handleAppendReply(peer, term, args, reply)
			if !ok {
				return
			}
			if !more {
				break
			}
		}
	}
}

// appendArgs builds the next AppendEntries for peer, starting at its
// nextIndex. ok is false once we're no longer leader for term.
func (n *Node) appendArgs(peer int, term uint64) (*AppendEntriesArgs, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.role != Leader || n.term != term {
		return nil, false
	}
	next := n.nextIndex[peer]
	end := min(n.log.lastIndex()+1, next+MaxAppendEntries)
	n.lastSent[peer] = time.Now()
	return &AppendEntriesArgs{
		Term: term, LeaderID: n.cfg.ID,
		PrevLogIndex: next - 1, PrevLogTerm: n.log.term(next - 1),
		Entries:      n.log.between(next, end),
		LeaderCommit: n.commitIndex,
	}, true
}

// handleAppendReply updates what we know about peer. more says there are
// still entries to send it; ok is false once we're no longer leader.
func (n *Node) handleAppendReply(peer int, term uint64, args *AppendEntriesArgs, reply *AppendEntriesReply) (more, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.term {
		n.becomeFollowerLocked(reply.Term) // Raft paper 5.1
		return false, false
	}
	if n.role != Leader || n.term != term {
		return false, false
	}
	n.lastAck[peer] = time.Now()

	if reply.Success {
		match := args.PrevLogIndex + uint64(len(args.Entries))
		n.matchIndex[peer] = max(n.matchIndex[peer], match)
		n.nextIndex[peer] = max(n.nextIndex[peer], match+1)
		n.maybeCommitLocked()
		return n.nextIndex[peer] <= n.log.lastIndex(), true
	}

	// The peer's log doesn't match at PrevLogIndex. Jump back using its hint
	// (Raft paper 5.3, the optimisation at the end): past all of its entries
	// from ConflictTerm if we don't have that term, or to just after our own
	// last entry of that term if we do.
	next := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		if last, found := n.log.lastIndexOf(reply.ConflictTerm); found {
			next = last + 1
		}
	}
	n.nextIndex[peer] = min(max(next, n.matchIndex[peer]+1, 1), n.log.lastIndex()+1)
	return true, true
}

// maybeCommitLocked moves commitIndex to the highest index stored on a
// majority, but only if that entry is from our own term (Raft paper 5.4.2).
// Older entries get committed along with it.
func (n *Node) maybeCommitLocked() {
	for idx := n.log.lastIndex(); idx > n.commitIndex; idx-- {
		if n.log.term(idx) != n.term {
			break // everything below is from older terms too
		}
		count := 1 // our own copy is already on disk
		for _, p := range n.others {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= n.majority() {
			n.setCommitIndexLocked(idx)
			n.wakeAllLocked() // tell followers now rather than at the next heartbeat
			return
		}
	}
}

func (n *Node) setCommitIndexLocked(idx uint64) {
	if idx <= n.commitIndex {
		return
	}
	n.commitIndex = idx
	select {
	case n.applyWake <- struct{}{}:
	default:
	}
}

// handleEntriesLocked is the log part of HandleAppendEntries, after the term
// checks. It returns false if our log doesn't match the leader's at
// PrevLogIndex, with the hints filled in.
func (n *Node) handleEntriesLocked(a *AppendEntriesArgs, r *AppendEntriesReply) bool {
	if a.PrevLogIndex > n.log.lastIndex() {
		r.ConflictIndex = n.log.lastIndex() + 1
		return false
	}
	if t := n.log.term(a.PrevLogIndex); t != a.PrevLogTerm {
		r.ConflictTerm = t
		r.ConflictIndex = n.log.firstIndexOf(t)
		return false
	}

	// Skip entries we already have. Only truncate where a term actually
	// differs, because an old or duplicated RPC can carry fewer entries than
	// we've got (Raft paper 5.3, figure 2, step 3).
	for i, e := range a.Entries {
		if e.Index <= n.log.lastIndex() {
			if n.log.term(e.Index) == e.Term {
				continue
			}
			n.mustStorage(n.cfg.Storage.TruncateFrom(e.Index))
			n.log.truncateFrom(e.Index)
		}
		rest := a.Entries[i:]
		n.mustStorage(n.cfg.Storage.Append(rest))
		n.log.append(cloneEntries(rest)...)
		break
	}

	// We can only commit what we've just checked against the leader.
	if a.LeaderCommit > n.commitIndex {
		n.setCommitIndexLocked(min(a.LeaderCommit, a.PrevLogIndex+uint64(len(a.Entries))))
	}
	return true
}

// mustStorage crashes on a storage error: replying "ok" for entries that
// aren't on disk could lose committed data (fail-stop, like persistLocked).
func (n *Node) mustStorage(err error) {
	if err != nil {
		panic(fmt.Sprintf("raft: node %d can't write its log: %v", n.cfg.ID, err))
	}
}

// applier sends committed entries to ApplyCh in order, without holding the
// mutex while it waits for the receiver.
func (n *Node) applier() {
	defer n.wg.Done()
	var applied uint64
	for {
		n.mu.Lock()
		batch := n.log.between(applied+1, n.commitIndex+1)
		n.mu.Unlock()

		for _, e := range batch {
			select {
			case n.applyCh <- ApplyMsg(e):
				applied = e.Index
			case <-n.ctx.Done():
				return
			}
		}
		if len(batch) > 0 {
			continue
		}
		select {
		case <-n.applyWake:
		case <-n.ctx.Done():
			return
		}
	}
}
