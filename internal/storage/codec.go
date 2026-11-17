package storage

import (
	"github.com/kelyonn/cerberus/internal/raft"
	"github.com/kelyonn/cerberus/internal/wire"
)

// Entries are stored in the same byte layout they travel in (internal/wire), so
// there is one definition of how an Entry becomes bytes — including the
// nil-versus-empty distinction that separates a no-op from an empty command.
func encodeEntry(e raft.Entry) []byte { return wire.EncodeEntry(e) }

func decodeEntry(b []byte) (raft.Entry, error) { return wire.DecodeEntry(b) }
