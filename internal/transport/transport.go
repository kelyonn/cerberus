// Package transport moves Raft messages between processes.
//
// Send is fire-and-forget with no error return (ARCHITECTURE.md §7): Raft already
// assumes messages can be dropped, duplicated, delayed or reordered, so the real
// network is modelled as lossy rather than as request/response. The simulated
// counterpart is test/harness/network.go.
package transport

import "github.com/kelyonn/cerberus/internal/raft"

type Transport interface {
	// Send queues m for delivery to m.To. It never blocks and never reports
	// failure; an unreachable peer simply loses the message.
	Send(m raft.Message)
	// Recv yields inbound messages.
	Recv() <-chan raft.Message
	Close() error
}

// Resolver maps a node ID to a dialable address.
type Resolver func(id uint64) (addr string, ok bool)
