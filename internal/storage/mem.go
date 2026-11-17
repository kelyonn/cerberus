package storage

import (
	"sync"

	"github.com/kelyonn/cerberus/internal/raft"
)

// Mem is an in-memory Storage for the simulation harness. The harness keeps one
// per node across Crash/Restart, which is exactly the property that matters: it
// survives the volatile state being thrown away.
type Mem struct {
	mu sync.Mutex
	hs raft.HardState
	v  *view
}

func NewMem() *Mem { return &Mem{v: newView()} }

func (m *Mem) InitialState() (raft.HardState, *raft.Snapshot, []raft.Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var snap *raft.Snapshot
	if m.v.snap != nil {
		cp := *m.v.snap
		snap = &cp
	}
	return m.hs, snap, m.v.copyEntries(), nil
}

func (m *Mem) SetHardState(hs raft.HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hs = hs
	return nil
}

func (m *Mem) Append(ents []raft.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range ents {
		if err := m.v.put(e); err != nil {
			return err
		}
	}
	return nil
}

func (m *Mem) SaveSnapshot(s raft.Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.v.applySnapshot(s)
	return nil
}

func (m *Mem) Close() error { return nil }

// HardState and LastIndex are cheap peeks for the harness's persist-before-send
// assertion; they avoid InitialState's copy of the whole log.
func (m *Mem) HardState() raft.HardState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hs
}

func (m *Mem) LastIndex() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.v.last()
}
