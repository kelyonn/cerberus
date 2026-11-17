// Package wire is the binary encoding of Raft messages and entries, plus the
// gRPC codec that carries them.
//
// The consensus core is pure and knows nothing of bytes on a socket (invariant
// I1), so this lives outside it. The format is hand-rolled big-endian rather
// than generated protobuf (ADR-008): the schema is small and stable, a byte
// layout you can read in one screen is easier to trust than generated code,
// and it keeps the dependency list short.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/kelyonn/cerberus/internal/raft"
)

var errShort = errors.New("wire: truncated message")

// --- entries ----------------------------------------------------------------

// Entry layout:
//
//	term u64 | index u64 | type u8 | flags u8 | datalen u32 | data
//
// flags bit 0 records "Data != nil", because a no-op entry (Data == nil) and a
// command that happens to be empty must survive a round trip distinctly.
const EntryHeader = 8 + 8 + 1 + 1 + 4

func EncodeEntry(e raft.Entry) []byte {
	return AppendEntry(make([]byte, 0, EntryHeader+len(e.Data)), e)
}

func AppendEntry(b []byte, e raft.Entry) []byte {
	b = binary.BigEndian.AppendUint64(b, e.Term)
	b = binary.BigEndian.AppendUint64(b, e.Index)
	b = append(b, byte(e.Type))
	var flags byte
	if e.Data != nil {
		flags = 1
	}
	b = append(b, flags)
	b = binary.BigEndian.AppendUint32(b, uint32(len(e.Data)))
	return append(b, e.Data...)
}

func DecodeEntry(b []byte) (raft.Entry, error) {
	e, rest, err := takeEntry(b)
	if err != nil {
		return raft.Entry{}, err
	}
	if len(rest) != 0 {
		return raft.Entry{}, fmt.Errorf("wire: %d trailing bytes after entry", len(rest))
	}
	return e, nil
}

func takeEntry(b []byte) (raft.Entry, []byte, error) {
	if len(b) < EntryHeader {
		return raft.Entry{}, nil, errShort
	}
	n := int(binary.BigEndian.Uint32(b[18:]))
	if len(b) < EntryHeader+n {
		return raft.Entry{}, nil, errShort
	}
	e := raft.Entry{
		Term:  binary.BigEndian.Uint64(b[0:]),
		Index: binary.BigEndian.Uint64(b[8:]),
		Type:  raft.EntryType(b[16]),
	}
	if b[17]&1 != 0 {
		e.Data = append([]byte{}, b[EntryHeader:EntryHeader+n]...)
	}
	return e, b[EntryHeader+n:], nil
}

// --- snapshots --------------------------------------------------------------

func AppendSnapshot(b []byte, s raft.Snapshot) []byte {
	b = binary.BigEndian.AppendUint64(b, s.Index)
	b = binary.BigEndian.AppendUint64(b, s.Term)
	for _, ids := range [][]uint64{s.Conf.Voters, s.Conf.Learners} {
		b = binary.BigEndian.AppendUint32(b, uint32(len(ids)))
		for _, id := range ids {
			b = binary.BigEndian.AppendUint64(b, id)
		}
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(s.Data)))
	return append(b, s.Data...)
}

func takeSnapshot(b []byte) (raft.Snapshot, []byte, error) {
	if len(b) < 16 {
		return raft.Snapshot{}, nil, errShort
	}
	s := raft.Snapshot{Index: binary.BigEndian.Uint64(b), Term: binary.BigEndian.Uint64(b[8:])}
	b = b[16:]
	for _, dst := range []*[]uint64{&s.Conf.Voters, &s.Conf.Learners} {
		if len(b) < 4 {
			return raft.Snapshot{}, nil, errShort
		}
		n := int(binary.BigEndian.Uint32(b))
		b = b[4:]
		if len(b) < 8*n {
			return raft.Snapshot{}, nil, errShort
		}
		for i := 0; i < n; i++ {
			*dst = append(*dst, binary.BigEndian.Uint64(b))
			b = b[8:]
		}
	}
	if len(b) < 4 {
		return raft.Snapshot{}, nil, errShort
	}
	n := int(binary.BigEndian.Uint32(b))
	b = b[4:]
	if len(b) < n {
		return raft.Snapshot{}, nil, errShort
	}
	s.Data = append([]byte{}, b[:n]...)
	return s, b[n:], nil
}

// --- messages ---------------------------------------------------------------

// EncodeMessage serialises a Raft message. Layout:
//
//	type u8 | flags u8 | 12 x u64 | nentries u32 | entries (u32 len + entry)... | snapshot?
//
// flags: bit0 Success, bit1 carries a snapshot.
func EncodeMessage(m raft.Message) []byte {
	b := make([]byte, 0, 96+len(m.Entries)*48)
	b = append(b, byte(m.Type))
	var flags byte
	if m.Success {
		flags |= 1
	}
	if m.Snapshot != nil {
		flags |= 2
	}
	b = append(b, flags)
	for _, v := range []uint64{
		m.From, m.To, m.Term, m.LastLogIndex, m.LastLogTerm,
		m.PrevLogIndex, m.PrevLogTerm, m.LeaderCommit, m.MatchIndex, m.Round,
		m.RejectIndex, m.RejectTerm,
	} {
		b = binary.BigEndian.AppendUint64(b, v)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Entries)))
	for _, e := range m.Entries {
		b = binary.BigEndian.AppendUint32(b, uint32(EntryHeader+len(e.Data)))
		b = AppendEntry(b, e)
	}
	if m.Snapshot != nil {
		b = AppendSnapshot(b, *m.Snapshot)
	}
	return b
}

func DecodeMessage(b []byte) (raft.Message, error) {
	if len(b) < 2+12*8+4 {
		return raft.Message{}, errShort
	}
	m := raft.Message{Type: raft.MsgType(b[0])}
	flags := b[1]
	m.Success = flags&1 != 0
	b = b[2:]
	for _, dst := range []*uint64{
		&m.From, &m.To, &m.Term, &m.LastLogIndex, &m.LastLogTerm,
		&m.PrevLogIndex, &m.PrevLogTerm, &m.LeaderCommit, &m.MatchIndex, &m.Round,
		&m.RejectIndex, &m.RejectTerm,
	} {
		*dst = binary.BigEndian.Uint64(b)
		b = b[8:]
	}
	n := int(binary.BigEndian.Uint32(b))
	b = b[4:]
	for i := 0; i < n; i++ {
		if len(b) < 4 {
			return raft.Message{}, errShort
		}
		l := int(binary.BigEndian.Uint32(b))
		b = b[4:]
		if len(b) < l {
			return raft.Message{}, errShort
		}
		e, err := DecodeEntry(b[:l])
		if err != nil {
			return raft.Message{}, err
		}
		m.Entries = append(m.Entries, e)
		b = b[l:]
	}
	if flags&2 != 0 {
		s, rest, err := takeSnapshot(b)
		if err != nil {
			return raft.Message{}, err
		}
		m.Snapshot, b = &s, rest
	}
	if len(b) != 0 {
		return raft.Message{}, fmt.Errorf("wire: %d trailing bytes after message", len(b))
	}
	return m, nil
}

// Msg adapts a raft.Message to the gRPC codec.
type Msg struct{ raft.Message }

func (m *Msg) MarshalBinary() ([]byte, error) { return EncodeMessage(m.Message), nil }

func (m *Msg) UnmarshalBinary(b []byte) error {
	d, err := DecodeMessage(b)
	if err != nil {
		return err
	}
	m.Message = d
	return nil
}
