package raft

import "errors"

// Linearizable reads via ReadIndex: §6.4, docs/ARCHITECTURE.md §6.
//
// A leader that answers a read from its own memory is not automatically
// linearizable: a partitioned leader that has not yet noticed it was deposed
// will happily serve stale data. ReadIndex fixes that without a log append:
//
//  1. record readIndex = commitIndex
//  2. confirm we are still leader by exchanging a heartbeat round with a quorum
//  3. the driver waits until lastApplied >= readIndex, then reads locally
//
// Step 2 is expressed as numbered rounds. Every AppendEntries carries the
// leader's current round and followers echo it; a reply with round >= R proves
// that follower accepted this leader's term after the request (which created
// round R) arrived, so no newer leader existed at that moment.

// ErrReadNotReady means the leader has not yet committed an entry of its own
// term, so its commitIndex may lag the true one. §6.4: the no-op appended on
// election exists in part to end this state quickly. Callers retry shortly.
var ErrReadNotReady = errors.New("raft: leader has not committed an entry in its term yet")

type readRequest struct {
	id    uint64
	index uint64
	round uint64
}

// ReadIndex begins a linearizable read identified by id. The result arrives in
// Ready.ReadStates (or Ready.DroppedReads if leadership is lost first).
func (n *Node) ReadIndex(id uint64) error {
	if n.role != RoleLeader {
		return &NotLeaderError{Leader: n.lead}
	}
	// §6.4: until the leader has committed an entry from its own term it cannot
	// know its commitIndex is current. This is Leader Completeness at work: an
	// entry of our own term being committed implies we hold every earlier
	// committed entry.
	if t, ok := n.log.termAt(n.log.committed); !ok || t != n.currentTerm {
		return ErrReadNotReady
	}

	if !n.isVoter(n.id) {
		return &NotLeaderError{Leader: None} // a leader being removed can no longer vouch for itself
	}
	if len(n.conf.Voters) == 1 {
		n.readStates = append(n.readStates, ReadState{ID: id, Index: n.log.committed})
		return nil
	}

	// Requests that arrive before the previous round's messages have left the
	// node can share that round: those messages are sent after both requests
	// were received. This is the batching the roadmap asks for.
	if !n.roundQueued {
		n.round++
		n.roundQueued = true
		n.broadcastAppend()
	}
	n.reads = append(n.reads, readRequest{id: id, index: n.log.committed, round: n.round})
	return nil
}

// ackReadRound records a follower's echo and releases any reads it completes.
func (n *Node) ackReadRound(from, round uint64) {
	if n.role != RoleLeader || round == 0 {
		return
	}
	if round > n.ackRound[from] {
		n.ackRound[from] = round
	}
	n.confirmReads()
}

func (n *Node) confirmReads() {
	done := 0
	for _, r := range n.reads {
		acks := 0
		if n.isVoter(n.id) {
			acks = 1 // ourselves
		}
		for _, p := range n.conf.Voters { // sorted: invariant I3
			if p != n.id && n.ackRound[p] >= r.round {
				acks++
			}
		}
		if acks < n.quorum() {
			break // later requests have equal or higher rounds
		}
		n.readStates = append(n.readStates, ReadState{ID: r.id, Index: r.index})
		done++
	}
	n.reads = n.reads[done:]
}

// abandonReads reports pending reads as dropped when leadership is lost.
func (n *Node) abandonReads() {
	for _, r := range n.reads {
		n.dropped = append(n.dropped, r.id)
	}
	n.reads = nil
}
