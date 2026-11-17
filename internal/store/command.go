// Package store is the replicated KV state machine.
//
// INVARIANT I4: Apply is deterministic. Same entries in, same state out, on every
// node, forever. Nothing in this package reads a clock, a random source, or the
// iteration order of a map in a way that affects results — snapshot encoding
// sorts its keys for the same reason.
package store

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Kind is the operation a command performs.
type Kind uint8

const (
	KindPut Kind = iota + 1
	KindDelete
	KindCAS
	// KindSetAddr records where a cluster member listens. Key is the node ID in
	// decimal, Value the address. It lives in the replicated state machine so
	// every node learns a newcomer's address through the log (and snapshots
	// carry it), instead of through configuration files that can disagree.
	KindSetAddr
)

func (k Kind) String() string {
	switch k {
	case KindPut:
		return "put"
	case KindDelete:
		return "delete"
	case KindCAS:
		return "cas"
	case KindSetAddr:
		return "set-addr"
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

// Command is one client write, as carried in a log entry's Data.
//
// (ClientID, Seq) is the session identity PRD §4.2 requires: a retried command
// carries the same pair, and Apply uses it to suppress the duplicate.
type Command struct {
	ClientID uint64
	Seq      uint64
	Kind     Kind
	Key      string
	Value    []byte // Put: new value. CAS: new value.

	// CAS only. ExpectNone means "succeed only if the key is absent", which is
	// different from Expected being empty ("succeed only if present and empty").
	ExpectNone bool
	Expected   []byte
}

// Result is what Apply returns, and what the session table caches.
type Result struct {
	// OK: Put always; Delete always (idempotent); CAS iff the swap happened.
	OK bool
	// Found: the key existed before the operation (Delete), or exists now (failed CAS).
	Found bool
	// Value: for a failed CAS, the current value, so a caller can retry.
	Value []byte
	// Stale: the command's Seq was older than the client's latest; the client
	// has moved on and no result is available.
	Stale bool
}

// Equal compares results; used by tests and by the linearizability model.
func (r Result) Equal(o Result) bool {
	return r.OK == o.OK && r.Found == o.Found && r.Stale == o.Stale && string(r.Value) == string(o.Value)
}

// Encode serialises a command. Layout (big endian):
//
//	clientID u64 | seq u64 | kind u8 | flags u8 | keylen u32 key | vallen u32 val | explen u32 exp
func (c Command) Encode() []byte {
	b := make([]byte, 0, 26+len(c.Key)+len(c.Value)+len(c.Expected))
	b = binary.BigEndian.AppendUint64(b, c.ClientID)
	b = binary.BigEndian.AppendUint64(b, c.Seq)
	b = append(b, byte(c.Kind))
	var flags byte
	if c.ExpectNone {
		flags |= 1
	}
	b = append(b, flags)
	b = appendBytes(b, []byte(c.Key))
	b = appendBytes(b, c.Value)
	b = appendBytes(b, c.Expected)
	return b
}

var errShort = errors.New("store: truncated encoding")

// DecodeCommand parses Encode's output.
func DecodeCommand(b []byte) (Command, error) {
	if len(b) < 18 {
		return Command{}, errShort
	}
	c := Command{
		ClientID: binary.BigEndian.Uint64(b[0:]),
		Seq:      binary.BigEndian.Uint64(b[8:]),
		Kind:     Kind(b[16]),
	}
	c.ExpectNone = b[17]&1 != 0
	b = b[18:]
	var key, val, exp []byte
	var err error
	if key, b, err = takeBytes(b); err != nil {
		return Command{}, err
	}
	if val, b, err = takeBytes(b); err != nil {
		return Command{}, err
	}
	if exp, b, err = takeBytes(b); err != nil {
		return Command{}, err
	}
	if len(b) != 0 {
		return Command{}, fmt.Errorf("store: %d trailing bytes in command", len(b))
	}
	c.Key = string(key)
	c.Value, c.Expected = val, exp
	switch c.Kind {
	case KindPut, KindDelete, KindCAS, KindSetAddr:
	default:
		return Command{}, fmt.Errorf("store: unknown command kind %d", c.Kind)
	}
	return c, nil
}

func appendBytes(b, p []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(p)))
	return append(b, p...)
}

func takeBytes(b []byte) (p, rest []byte, err error) {
	if len(b) < 4 {
		return nil, nil, errShort
	}
	n := int(binary.BigEndian.Uint32(b))
	b = b[4:]
	if len(b) < n {
		return nil, nil, errShort
	}
	return append([]byte(nil), b[:n]...), b[n:], nil
}
