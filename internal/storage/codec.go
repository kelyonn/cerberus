package storage

import (
	"encoding/binary"
	"fmt"

	"github.com/kelyonn/cerberus/internal/raft"
)

// Entry payload layout (all integers big endian):
//
//	term u64 | index u64 | type u8 | flags u8 | datalen u32 | data
//
// flags bit 0 records "Data != nil". A no-op entry is Data == nil and a command
// can legitimately be empty-but-non-nil, and the two must survive a round trip
// distinctly: the state machine skips no-ops (RAFT_DESIGN.md §5).
const entryHeader = 8 + 8 + 1 + 1 + 4

func encodeEntry(e raft.Entry) []byte {
	b := make([]byte, entryHeader+len(e.Data))
	binary.BigEndian.PutUint64(b[0:], e.Term)
	binary.BigEndian.PutUint64(b[8:], e.Index)
	b[16] = byte(e.Type)
	if e.Data != nil {
		b[17] = 1
	}
	binary.BigEndian.PutUint32(b[18:], uint32(len(e.Data)))
	copy(b[entryHeader:], e.Data)
	return b
}

func decodeEntry(b []byte) (raft.Entry, error) {
	if len(b) < entryHeader {
		return raft.Entry{}, fmt.Errorf("storage: entry record too short: %d bytes", len(b))
	}
	n := binary.BigEndian.Uint32(b[18:])
	if len(b) != entryHeader+int(n) {
		return raft.Entry{}, fmt.Errorf("storage: entry length mismatch: have %d, header says %d", len(b)-entryHeader, n)
	}
	e := raft.Entry{
		Term:  binary.BigEndian.Uint64(b[0:]),
		Index: binary.BigEndian.Uint64(b[8:]),
		Type:  raft.EntryType(b[16]),
	}
	if b[17]&1 != 0 {
		e.Data = make([]byte, n)
		copy(e.Data, b[entryHeader:])
	}
	return e, nil
}
