package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// Membership changes: single-server changes, Ongaro's thesis §4.1 (ADR-004),
// RAFT_DESIGN.md §8.
//
// A configuration change is an ordinary log entry whose Data is the COMPLETE new
// ConfState — not a delta. That one decision removes a whole class of bugs: the
// current configuration is simply "the last conf entry in the log", so
// truncation, restart and a joining node replaying the log from index 1 all
// reduce to the same scan, and a newcomer learns the founding members from the
// first conf entry it receives without any out-of-band bootstrap.
//
// A server adopts a configuration as soon as it APPENDS the entry, not when it
// commits it (§8): waiting for commit would deadlock a change, because the
// entry's own commit must be decided by the new configuration's quorum rule.

// ConfOp is a configuration change request.
type ConfOp uint8

const (
	// ConfAddLearner adds a non-voting member. It receives the log but is not
	// counted toward any quorum and never campaigns, so an empty newcomer
	// cannot stall elections while it catches up.
	ConfAddLearner ConfOp = iota + 1
	// ConfPromote turns a caught-up learner into a voter.
	ConfPromote
	// ConfRemove removes a voter or learner.
	ConfRemove
)

func (o ConfOp) String() string {
	switch o {
	case ConfAddLearner:
		return "add-learner"
	case ConfPromote:
		return "promote"
	case ConfRemove:
		return "remove"
	}
	return fmt.Sprintf("confop(%d)", uint8(o))
}

var (
	// ErrConfChangePending: a configuration entry is still uncommitted. §8: only
	// one change may be in flight, or old and new majorities may fail to overlap.
	ErrConfChangePending = errors.New("raft: a configuration change is already in flight")
	// ErrConfNotReady: the leader has not yet committed an entry of its own term.
	// Thesis §4.1 bug fix: until it has, it cannot know whether an inherited
	// configuration entry is committed, and two leaders could decide different
	// next configurations from the same predecessor.
	ErrConfNotReady = errors.New("raft: leader has not committed an entry in its term yet")
	// ErrBadConfChange: the request does not make sense against the current config.
	ErrBadConfChange = errors.New("raft: invalid configuration change")
)

// EncodeConf serialises a ConfState as the Data of a conf-change entry.
func EncodeConf(c ConfState) []byte {
	var b []byte
	for _, ids := range [][]uint64{c.Voters, c.Learners} {
		b = binary.BigEndian.AppendUint32(b, uint32(len(ids)))
		for _, id := range ids {
			b = binary.BigEndian.AppendUint64(b, id)
		}
	}
	return b
}

// DecodeConf parses EncodeConf's output.
func DecodeConf(b []byte) (ConfState, error) {
	var c ConfState
	for _, dst := range []*[]uint64{&c.Voters, &c.Learners} {
		if len(b) < 4 {
			return ConfState{}, errors.New("raft: truncated conf state")
		}
		n := int(binary.BigEndian.Uint32(b))
		b = b[4:]
		if len(b) < 8*n {
			return ConfState{}, errors.New("raft: truncated conf state")
		}
		for i := 0; i < n; i++ {
			*dst = append(*dst, binary.BigEndian.Uint64(b))
			b = b[8:]
		}
	}
	if len(b) != 0 {
		return ConfState{}, errors.New("raft: trailing bytes in conf state")
	}
	return c, nil
}

func normalized(c ConfState) ConfState {
	c.Voters = slices.Clone(c.Voters)
	c.Learners = slices.Clone(c.Learners)
	slices.Sort(c.Voters)
	slices.Sort(c.Learners)
	return c
}

func (c ConfState) hasVoter(id uint64) bool   { return slices.Contains(c.Voters, id) }
func (c ConfState) hasLearner(id uint64) bool { return slices.Contains(c.Learners, id) }

// Conf returns the configuration this node currently operates under.
func (n *Node) Conf() ConfState { return normalized(n.conf) }

func (n *Node) isVoter(id uint64) bool { return n.conf.hasVoter(id) }

// members is every node we replicate to — voters and learners — sorted, so
// iteration never depends on map order (invariant I3).
func (n *Node) members() []uint64 {
	out := make([]uint64, 0, len(n.conf.Voters)+len(n.conf.Learners))
	out = append(out, n.conf.Voters...)
	out = append(out, n.conf.Learners...)
	slices.Sort(out)
	return out
}

// applyConf adopts a configuration. Called on append, never on commit (§8).
func (n *Node) applyConf(c ConfState) {
	n.conf = normalized(c)
	if n.role != RoleLeader {
		return
	}
	// Give every new member progress tracking. nextIndex is optimistic; a
	// rejection (or a snapshot) corrects it.
	live := make(map[uint64]bool)
	for _, p := range n.members() {
		live[p] = true
		if _, ok := n.nextIndex[p]; !ok {
			n.nextIndex[p] = n.log.lastIndex() + 1
			n.matchIndex[p] = 0
		}
	}
	for _, p := range slices.Sorted(maps.Keys(n.nextIndex)) {
		if !live[p] && p != n.id {
			delete(n.nextIndex, p)
			delete(n.matchIndex, p)
			delete(n.ackRound, p)
			delete(n.snapSent, p)
		}
	}
}

// recomputeConf rebuilds the current configuration from the log: the last
// conf-change entry, or the base configuration if there is none. Used after
// anything that can remove entries (conflict truncation, snapshot restore).
func (n *Node) recomputeConf() {
	n.applyConf(n.confAt(n.log.lastIndex()))
	n.pendingConf = n.lastConfIndex()
	if n.pendingConf <= n.log.committed {
		n.pendingConf = 0
	}
}

// confAt is the configuration in force after the entry at index: the last
// conf-change entry at or below it, else the base configuration.
func (n *Node) confAt(index uint64) ConfState {
	for i := min(index, n.log.lastIndex()); i >= n.log.firstIndex() && i > 0; i-- {
		e, ok := n.log.at(i)
		if ok && e.Type == EntryConfChange {
			if c, err := DecodeConf(e.Data); err == nil {
				return c
			}
		}
	}
	return n.baseConf
}

// lastConfIndex is the index of the last conf-change entry in the log, or 0.
func (n *Node) lastConfIndex() uint64 {
	for i := n.log.lastIndex(); i >= n.log.firstIndex() && i > 0; i-- {
		if e, ok := n.log.at(i); ok && e.Type == EntryConfChange {
			return i
		}
	}
	return 0
}

// ProposeConfChange asks the leader to add, promote or remove a single server.
func (n *Node) ProposeConfChange(op ConfOp, id uint64) error {
	if n.role != RoleLeader {
		return &NotLeaderError{Leader: n.lead}
	}
	if t, ok := n.log.termAt(n.log.committed); !ok || t != n.currentTerm {
		return ErrConfNotReady
	}
	if n.pendingConf > n.log.committed {
		return ErrConfChangePending
	}
	if id == None {
		return fmt.Errorf("%w: node ID must be non-zero", ErrBadConfChange)
	}

	next := normalized(n.conf)
	switch op {
	case ConfAddLearner:
		if next.hasVoter(id) || next.hasLearner(id) {
			return fmt.Errorf("%w: node %d is already a member", ErrBadConfChange, id)
		}
		next.Learners = append(next.Learners, id)

	case ConfPromote:
		if !next.hasLearner(id) {
			return fmt.Errorf("%w: node %d is not a learner", ErrBadConfChange, id)
		}
		// Safety does not need this, availability does: a voter that is far
		// behind drags every commit decision down to its pace.
		if n.matchIndex[id] < n.log.committed {
			return fmt.Errorf("%w: learner %d has matched %d, commit index is %d; wait for it to catch up",
				ErrBadConfChange, id, n.matchIndex[id], n.log.committed)
		}
		next.Learners = slices.DeleteFunc(next.Learners, func(x uint64) bool { return x == id })
		next.Voters = append(next.Voters, id)

	case ConfRemove:
		switch {
		case next.hasVoter(id):
			if len(next.Voters) == 1 {
				return fmt.Errorf("%w: cannot remove the last voter", ErrBadConfChange)
			}
			next.Voters = slices.DeleteFunc(next.Voters, func(x uint64) bool { return x == id })
		case next.hasLearner(id):
			next.Learners = slices.DeleteFunc(next.Learners, func(x uint64) bool { return x == id })
		default:
			return fmt.Errorf("%w: node %d is not a member", ErrBadConfChange, id)
		}

	default:
		return fmt.Errorf("%w: unknown op %d", ErrBadConfChange, op)
	}
	next = normalized(next)

	idx := n.log.lastIndex() + 1
	if err := n.appendAndBroadcast(Entry{Term: n.currentTerm, Index: idx, Type: EntryConfChange, Data: EncodeConf(next)}); err != nil {
		return err
	}
	return nil
}

// afterAppendConf is called whenever a conf-change entry has been appended to
// our log: adopt immediately, and remember it as the in-flight change.
func (n *Node) afterAppendConf(e Entry) {
	c, err := DecodeConf(e.Data)
	if err != nil {
		return // a malformed conf entry is ignored identically on every node
	}
	n.applyConf(c)
	n.pendingConf = e.Index
}

// maybeStepDownIfRemoved: §8, a leader that removed itself keeps leading until
// the removal commits — it must, since it is the one replicating that entry —
// and then steps down.
func (n *Node) maybeStepDownIfRemoved() {
	if n.role != RoleLeader || n.conf.hasVoter(n.id) || n.conf.hasLearner(n.id) {
		return
	}
	if n.pendingConf != 0 && n.pendingConf > n.log.committed {
		return
	}
	n.becomeFollower(n.currentTerm, None)
}

// PeerMatch reports how far a member's log is known to match ours, so an
// operator can tell when a learner has caught up and may be promoted.
func (n *Node) PeerMatch(id uint64) (uint64, bool) {
	if n.role != RoleLeader {
		return 0, false
	}
	m, ok := n.matchIndex[id]
	return m, ok
}
