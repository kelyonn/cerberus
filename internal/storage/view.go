package storage

import (
	"fmt"

	"github.com/kelyonn/cerberus/internal/raft"
)

// view is the in-memory image of the stored log that both implementations
// share, so Mem and File cannot drift apart on the subtle rules (overwrite on
// conflict, snapshot suffix retention).
//
// ents[0] has index base. With no entries, base is the next index to write.
type view struct {
	base uint64
	ents []raft.Entry
	snap *raft.Snapshot
}

func newView() *view { return &view{base: 1} }

// last is the highest stored index, or base-1 when empty.
func (v *view) last() uint64 { return v.base + uint64(len(v.ents)) - 1 }

// put stores one entry with the overwrite semantics of Storage.Append: an index
// at or below the tail replaces that suffix (§5.3 conflict resolution).
func (v *view) put(e raft.Entry) error {
	if len(v.ents) == 0 && v.snap == nil && e.Index != v.base {
		// Fresh store being replayed from segments whose earlier files were
		// compacted away: start wherever the first record starts.
		v.base = e.Index
	}
	if e.Index <= v.last() {
		if e.Index < v.base {
			return fmt.Errorf("storage: entry %d is below the stored log start %d", e.Index, v.base)
		}
		v.ents = v.ents[:e.Index-v.base]
	}
	if e.Index != v.last()+1 {
		return fmt.Errorf("storage: gap: entry %d after stored tail %d", e.Index, v.last())
	}
	v.ents = append(v.ents, e)
	return nil
}

func (v *view) termAt(i uint64) (uint64, bool) {
	if i < v.base || i > v.last() {
		return 0, false
	}
	return v.ents[i-v.base].Term, true
}

// resetTo discards the whole log and positions the view just after index i.
func (v *view) resetTo(i uint64) {
	v.ents = nil
	v.base = i + 1
}

// trimTo drops entries up to and including index i, keeping the suffix.
func (v *view) trimTo(i uint64) {
	if i < v.base {
		return
	}
	v.ents = append([]raft.Entry(nil), v.ents[i+1-v.base:]...)
	v.base = i + 1
}

// applySnapshot installs s. §7: if the log holds an entry at s.Index with
// s.Term, the entries after it are kept; otherwise the log is discarded.
// It reports whether the log was discarded, which a durable implementation
// must record so a replay does not resurrect the stale entries.
func (v *view) applySnapshot(s raft.Snapshot) (cleared bool) {
	cp := s
	v.snap = &cp
	if s.Index < v.base {
		// The view already starts after the snapshot (it was trimmed or reset
		// earlier in the record stream); nothing left to reconcile.
		return false
	}
	if t, ok := v.termAt(s.Index); ok && t == s.Term {
		v.trimTo(s.Index)
		return false
	}
	v.resetTo(s.Index)
	return true
}

func (v *view) copyEntries() []raft.Entry {
	return append([]raft.Entry(nil), v.ents...)
}
