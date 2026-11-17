package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"sync"

	"github.com/kelyonn/cerberus/internal/raft"
)

// Store is the KV map plus the per-client session table.
//
// Apply is called from the single driver goroutine; Get may be called from RPC
// handlers, so the map is guarded by an RWMutex (ARCHITECTURE.md §8).
type Store struct {
	mu       sync.RWMutex
	data     map[string][]byte
	sessions map[uint64]session
	addrs    map[uint64]string // node ID -> listen address (KindSetAddr)
}

// session remembers a client's latest command and its outcome. §6.3 / PRD §4.2.
//
// One outstanding request per client is assumed (the client library enforces
// it), so remembering only the latest Seq is enough.
type session struct {
	seq    uint64
	result Result
}

func New() *Store {
	return &Store{data: make(map[string][]byte), sessions: make(map[uint64]session), addrs: make(map[uint64]string)}
}

// Apply executes one committed entry. No-ops and configuration entries belong to
// Raft, not the state machine, and are skipped.
//
// An undecodable command is a bug upstream (a proposer wrote garbage), and
// every replica fails to decode it identically, so it is skipped
// deterministically rather than diverging.
func (s *Store) Apply(e raft.Entry) Result {
	if e.Data == nil || e.Type != raft.EntryNormal {
		return Result{}
	}
	cmd, err := DecodeCommand(e.Data)
	if err != nil {
		return Result{}
	}
	return s.ApplyCommand(cmd)
}

// ApplyCommand applies a decoded command with session dedup.
func (s *Store) ApplyCommand(c Command) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	if c.ClientID != 0 {
		if sess, ok := s.sessions[c.ClientID]; ok {
			switch {
			case c.Seq == sess.seq:
				// A retry of the command we already executed: same answer, no
				// second effect. Both log entries are legitimately committed;
				// only the state machine can tell them apart.
				return sess.result
			case c.Seq < sess.seq:
				return Result{Stale: true}
			}
		}
	}

	res := s.execute(c)

	if c.ClientID != 0 {
		s.sessions[c.ClientID] = session{seq: c.Seq, result: res}
	}
	return res
}

func (s *Store) execute(c Command) Result {
	switch c.Kind {
	case KindPut:
		s.data[c.Key] = slices.Clone(c.Value)
		return Result{OK: true}
	case KindDelete:
		_, found := s.data[c.Key]
		delete(s.data, c.Key)
		return Result{OK: true, Found: found}
	case KindSetAddr:
		id, err := strconv.ParseUint(c.Key, 10, 64)
		if err != nil {
			return Result{} // identical no-op on every replica
		}
		s.addrs[id] = string(c.Value)
		return Result{OK: true}
	case KindCAS:
		cur, found := s.data[c.Key]
		match := (c.ExpectNone && !found) || (!c.ExpectNone && found && bytes.Equal(cur, c.Expected))
		if match {
			s.data[c.Key] = slices.Clone(c.Value)
			return Result{OK: true, Found: found}
		}
		return Result{OK: false, Found: found, Value: slices.Clone(cur)}
	}
	return Result{}
}

// Get reads the local state. It is only linearizable if the caller has first
// established a ReadIndex (ARCHITECTURE.md §6); on its own it can be stale.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return slices.Clone(v), ok
}

// Addr returns a member's recorded address.
func (s *Store) Addr(id uint64) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	a, ok := s.addrs[id]
	return a, ok
}

// Addrs returns a copy of the address table.
func (s *Store) Addrs() map[uint64]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[uint64]string, len(s.addrs))
	for k, v := range s.addrs {
		out[k] = v
	}
	return out
}

// Len is the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Snapshot serialises the whole state machine — data AND session table.
//
// CLAUDE.md section 8: forget the session table and duplicate suppression
// silently breaks after any restore. A client whose request was applied before
// the snapshot would, on retry, be applied a second time.
//
// Keys and client IDs are sorted (invariant I3) so identical state always
// produces identical bytes, which also lets tests compare snapshots directly.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var b []byte
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	b = binary.BigEndian.AppendUint32(b, uint32(len(keys)))
	for _, k := range keys {
		b = appendBytes(b, []byte(k))
		b = appendBytes(b, s.data[k])
	}

	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	b = binary.BigEndian.AppendUint32(b, uint32(len(ids)))
	for _, id := range ids {
		sess := s.sessions[id]
		b = binary.BigEndian.AppendUint64(b, id)
		b = binary.BigEndian.AppendUint64(b, sess.seq)
		var flags byte
		if sess.result.OK {
			flags |= 1
		}
		if sess.result.Found {
			flags |= 2
		}
		if sess.result.Stale {
			flags |= 4
		}
		b = append(b, flags)
		b = appendBytes(b, sess.result.Value)
	}

	aids := make([]uint64, 0, len(s.addrs))
	for id := range s.addrs {
		aids = append(aids, id)
	}
	slices.Sort(aids)
	b = binary.BigEndian.AppendUint32(b, uint32(len(aids)))
	for _, id := range aids {
		b = binary.BigEndian.AppendUint64(b, id)
		b = appendBytes(b, []byte(s.addrs[id]))
	}
	return b, nil
}

// Restore replaces the state machine's contents with a snapshot.
func (s *Store) Restore(b []byte) error {
	data := make(map[string][]byte)
	sessions := make(map[uint64]session)

	if len(b) < 4 {
		return errShort
	}
	n := int(binary.BigEndian.Uint32(b))
	b = b[4:]
	for i := 0; i < n; i++ {
		var k, v []byte
		var err error
		if k, b, err = takeBytes(b); err != nil {
			return err
		}
		if v, b, err = takeBytes(b); err != nil {
			return err
		}
		data[string(k)] = v
	}
	if len(b) < 4 {
		return errShort
	}
	n = int(binary.BigEndian.Uint32(b))
	b = b[4:]
	for i := 0; i < n; i++ {
		if len(b) < 17 {
			return errShort
		}
		id := binary.BigEndian.Uint64(b)
		seq := binary.BigEndian.Uint64(b[8:])
		flags := b[16]
		b = b[17:]
		val, rest, err := takeBytes(b)
		if err != nil {
			return err
		}
		b = rest
		sessions[id] = session{seq: seq, result: Result{
			OK: flags&1 != 0, Found: flags&2 != 0, Stale: flags&4 != 0, Value: val,
		}}
	}
	if len(b) < 4 {
		return errShort
	}
	n = int(binary.BigEndian.Uint32(b))
	b = b[4:]
	addrs := make(map[uint64]string, n)
	for i := 0; i < n; i++ {
		if len(b) < 8 {
			return errShort
		}
		id := binary.BigEndian.Uint64(b)
		a, rest, err := takeBytes(b[8:])
		if err != nil {
			return err
		}
		b = rest
		addrs[id] = string(a)
	}
	if len(b) != 0 {
		return fmt.Errorf("store: %d trailing bytes in snapshot", len(b))
	}

	s.mu.Lock()
	s.data, s.sessions, s.addrs = data, sessions, addrs
	s.mu.Unlock()
	return nil
}

// Hash is a deterministic digest of the full state, for cross-replica
// comparison in tests.
func (s *Store) Hash() []byte {
	b, _ := s.Snapshot()
	return b
}
