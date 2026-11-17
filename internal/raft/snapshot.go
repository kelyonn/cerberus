package raft

import (
	"fmt"
	"slices"
)

// Snapshots and InstallSnapshot: §7.

// Compact records that the state machine has been serialised as data at log
// index `index`, and discards the log up to and including it.
//
// index must not exceed Applied: a snapshot is the state machine's state, and
// the state machine has only absorbed what was applied. The caller (the
// driver) takes data from the state machine at exactly that index, persists the
// returned Snapshot, and thereby bounds log growth.
func (n *Node) Compact(index uint64, data []byte) (Snapshot, error) {
	if index <= n.log.offset() {
		return Snapshot{}, fmt.Errorf("raft: already compacted through %d, asked for %d", n.log.offset(), index)
	}
	term, ok := n.log.termAt(index)
	if !ok {
		return Snapshot{}, fmt.Errorf("raft: cannot snapshot at %d: not in log (last %d)", index, n.log.lastIndex())
	}
	// The snapshot records the configuration AS OF index, not the current one:
	// a conf entry after index is still in the log and will be replayed.
	conf := normalized(n.confAt(index))
	if err := n.log.compactTo(index); err != nil {
		return Snapshot{}, err
	}
	n.baseConf = conf
	snap := Snapshot{Index: index, Term: term, Conf: conf, Data: slices.Clone(data)}
	n.snapshot = &snap
	return snap, nil
}

// SnapshotIndex is the index covered by the latest snapshot, 0 if none.
func (n *Node) SnapshotIndex() uint64 { return n.log.offset() }

// snapshotInFlight reports whether a snapshot sent to `to` is still awaiting its
// reply. After an election timeout we assume it was lost and allow a resend.
func (n *Node) snapshotInFlight(to uint64) bool {
	sent, ok := n.snapSent[to]
	return ok && n.ticks-sent < uint64(n.electionTimeout)
}

// sendSnapshot ships the leader's latest snapshot to a follower whose needed
// entries have been compacted away.
func (n *Node) sendSnapshot(to uint64) {
	if n.snapshot == nil {
		// Unreachable: the log is only ever compacted by installing or taking a
		// snapshot. Sending nothing is safer than inventing one.
		return
	}
	n.snapSent[to] = n.ticks
	n.send(Message{Type: MsgSnap, To: to, Term: n.currentTerm, Snapshot: n.snapshot})
}

// handleSnapshot is the InstallSnapshot receiver, §7.
func (n *Node) handleSnapshot(m Message) error {
	if m.Snapshot == nil {
		return fmt.Errorf("raft: MsgSnap from %d carries no snapshot", m.From)
	}
	s := m.Snapshot

	if n.role == RoleCandidate {
		n.becomeFollower(m.Term, m.From)
	}
	n.lead = m.From
	n.resetElectionTimer()

	switch {
	case s.Index <= n.log.committed:
		// We already have everything this snapshot covers. Say how far we are so
		// the leader moves nextIndex past it rather than resending forever.
		n.send(Message{Type: MsgSnapResp, To: m.From, Term: n.currentTerm, Success: true, MatchIndex: n.log.committed})
		return nil

	case n.log.matches(s.Index, s.Term):
		// §7 trap: our log already contains the snapshot's last entry. Keep it,
		// and everything after it; wiping the log to the snapshot point would
		// throw away entries we hold and the leader may already count toward a
		// majority. We only learn that the prefix is committed.
		n.log.commitTo(s.Index)
		n.send(Message{Type: MsgSnapResp, To: m.From, Term: n.currentTerm, Success: true, MatchIndex: s.Index})
		return nil
	}

	// No matching entry: our log is behind or has diverged. Discard it and
	// adopt the snapshot. The driver persists and restores via Ready.Snapshot
	// before the reply below is sent.
	n.log.restore(s.Index, s.Term)
	n.snapshot = s
	n.pendingSnap = s
	n.baseConf = normalized(s.Conf)
	n.recomputeConf()
	n.send(Message{Type: MsgSnapResp, To: m.From, Term: n.currentTerm, Success: true, MatchIndex: s.Index})
	return nil
}

// handleSnapshotResp is the leader's side of the reply.
func (n *Node) handleSnapshotResp(m Message) {
	if n.role != RoleLeader {
		return
	}
	delete(n.snapSent, m.From)
	n.recentActive[m.From] = true
	if !m.Success {
		return // the next heartbeat retries
	}
	if m.MatchIndex > n.matchIndex[m.From] {
		n.matchIndex[m.From] = m.MatchIndex
	}
	n.nextIndex[m.From] = n.matchIndex[m.From] + 1
	if n.maybeCommit() {
		n.broadcastAppend()
		return
	}
	n.sendAppend(m.From)
}
