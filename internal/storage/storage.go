// Package storage is the durable half of the driver loop: HardState and the log.
//
// The Raft core never touches disk (invariant I1); it returns a Ready and the
// driver calls into this package. Every method that returns nil has made its
// data durable — that is what lets the driver honour I5 (persist before send)
// by simply ordering its calls.
package storage

import "github.com/kelyonn/cerberus/internal/raft"

// Storage persists what Figure 2 calls "persistent state on all servers".
type Storage interface {
	// InitialState reads everything back after a restart: the HardState, the
	// snapshot (nil if none) and the log entries that follow it.
	InitialState() (raft.HardState, *raft.Snapshot, []raft.Entry, error)

	// SetHardState durably records currentTerm, votedFor and commit.
	// RAFT_DESIGN.md §3: votedFor must be durable before voteGranted is sent.
	SetHardState(hs raft.HardState) error

	// Append durably writes entries. If ents[0].Index is not past the stored
	// tail, the stored suffix from that index on is replaced: a follower that
	// resolved a §5.3 conflict is rewriting indices it already held.
	Append(ents []raft.Entry) error

	// SaveSnapshot durably records a snapshot and discards log entries it
	// covers. §7.
	SaveSnapshot(s raft.Snapshot) error

	Close() error
}
