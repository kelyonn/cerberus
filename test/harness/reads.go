package harness

import (
	"errors"
	"slices"

	"github.com/kelyonn/cerberus/internal/raft"
	"github.com/kelyonn/cerberus/internal/store"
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

// --- tracked writes ---------------------------------------------------------
//
// A client write is not finished when Propose returns: the entry may still be
// overwritten by a new leader. It is finished when the node that accepted it
// APPLIES that index with the same term and data, and the result is whatever
// the state machine returned.

var (
	// ErrWriteOverwritten: a different entry was applied at the proposed index.
	ErrWriteOverwritten = errors.New("harness: proposed entry was overwritten")
	// ErrWriteNodeDown: the accepting node crashed before applying it.
	ErrWriteNodeDown = errors.New("harness: node crashed before applying the write")
)

type writeKey struct{ node, index uint64 }

type writeOp struct {
	term uint64
	data []byte
	done bool
	res  store.Result
	err  error
}

// WriteHandle identifies a tracked write.
type WriteHandle struct{ key writeKey }

// StartWrite proposes cmd to a specific node and tracks it to completion. The
// error is immediate: not leader, crashed, etc.
func (c *Cluster) StartWrite(node uint64, cmd []byte) (WriteHandle, error) {
	if c.crashed[node] {
		return WriteHandle{}, ErrWriteNodeDown
	}
	n := c.nodes[node]
	if err := n.Propose(cmd); err != nil {
		return WriteHandle{}, err
	}
	// Propose appended exactly one entry, at the end of the leader's log, in its
	// current term.
	st := n.Status()
	k := writeKey{node, st.LastIndex}
	c.writes[k] = &writeOp{term: st.Term, data: slices.Clone(cmd)}
	return WriteHandle{k}, nil
}

// PollWrite reports a write's outcome once known.
func (c *Cluster) PollWrite(h WriteHandle) (store.Result, error, bool) {
	op, ok := c.writes[h.key]
	if !ok || !op.done {
		return store.Result{}, nil, false
	}
	return op.res, op.err, true
}

// ForgetWrite releases tracking for a write the client has given up on.
func (c *Cluster) ForgetWrite(h WriteHandle) { delete(c.writes, h.key) }

func (c *Cluster) completeWrite(node uint64, e raft.Entry, res store.Result) {
	op, ok := c.writes[writeKey{node, e.Index}]
	if !ok || op.done {
		return
	}
	op.done = true
	if e.Term == op.term && string(e.Data) == string(op.data) {
		op.res = res
		return
	}
	op.err = ErrWriteOverwritten
}

func (c *Cluster) failWritesOn(node uint64, err error) {
	for k, op := range c.writes { // order-insensitive: only marks entries done
		if k.node == node && !op.done {
			op.done, op.err = true, err
		}
	}
}
