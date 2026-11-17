package harness

import (
	"errors"
	"slices"

	"github.com/kelyonn/cerberus/internal/raft"
)

// Linearizable reads through the cluster (ReadIndex, §6.4).
//
// A read is asynchronous because it genuinely takes several ticks: a heartbeat
// round to confirm leadership, then waiting for the state machine to catch up.
// StartRead begins one; PollRead reports its outcome once it has one.

var (
	// ErrReadDropped: the node lost leadership before confirming the read.
	ErrReadDropped = errors.New("harness: read dropped, leadership lost")
	// ErrReadNodeDown: the node crashed while the read was pending.
	ErrReadNodeDown = errors.New("harness: node crashed during read")
)

// ReadResult is a completed read.
type ReadResult struct {
	Value []byte
	Found bool
	Err   error
}

type readOp struct {
	node      uint64
	key       string
	confirmed bool
	index     uint64
	done      bool
	res       ReadResult
}

// StartRead begins a ReadIndex read of key against a specific node. It returns
// an error immediately if the node cannot even start one (not leader, or the
// leader has not committed in its term yet).
func (c *Cluster) StartRead(node uint64, key string) (uint64, error) {
	if c.crashed[node] {
		return 0, ErrReadNodeDown
	}
	c.nextRead++
	id := c.nextRead
	if err := c.nodes[node].ReadIndex(id); err != nil {
		return 0, err
	}
	c.reads[id] = &readOp{node: node, key: key}
	c.readOrder = append(c.readOrder, id)
	return id, nil
}

// PollRead returns the read's result if it has finished.
func (c *Cluster) PollRead(id uint64) (ReadResult, bool) {
	op, ok := c.reads[id]
	if !ok || !op.done {
		return ReadResult{}, false
	}
	return op.res, true
}

func (c *Cluster) recordReads(id uint64, rd raft.Ready) {
	for _, rs := range rd.ReadStates {
		if op, ok := c.reads[rs.ID]; ok && !op.done && op.node == id {
			op.confirmed, op.index = true, rs.Index
		}
	}
	for _, rid := range rd.DroppedReads {
		if op, ok := c.reads[rid]; ok && !op.done {
			op.done, op.res = true, ReadResult{Err: ErrReadDropped}
		}
	}
}

// serveReads answers every confirmed read the state machine has caught up to.
// Iterated in id order so the outcome is a function of the seed (invariant I3).
func (c *Cluster) serveReads(id uint64) {
	applied := c.nodes[id].Status().Applied
	for _, rid := range c.readOrder {
		op := c.reads[rid]
		if op.done || op.node != id || !op.confirmed || applied < op.index {
			continue
		}
		v, found := c.kv[id].Get(op.key)
		op.done, op.res = true, ReadResult{Value: v, Found: found}
	}
	c.readOrder = slices.DeleteFunc(c.readOrder, func(rid uint64) bool { return c.reads[rid].done })
}

func (c *Cluster) failReadsOn(node uint64, err error) {
	for _, rid := range c.readOrder {
		if op := c.reads[rid]; !op.done && op.node == node {
			op.done, op.res = true, ReadResult{Err: err}
		}
	}
}
