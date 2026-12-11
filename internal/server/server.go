// Package server is the driver loop: the one place that performs the side
// effects the pure Raft core only describes.
//
// ARCHITECTURE.md §3.1. A single goroutine owns the raft.Node. Everything else
// — the ticker, inbound peer messages, client requests — reaches it through
// channels, so there is no mutex around Raft state, ever (§8). Each pass ends
// by draining Ready in the order that makes invariant I5 structural: persist,
// then send, then apply.
package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/kelyonn/cerberus/internal/raft"
	"github.com/kelyonn/cerberus/internal/storage"
	"github.com/kelyonn/cerberus/internal/store"
	"github.com/kelyonn/cerberus/internal/transport"
)

// Config describes one server process.
type Config struct {
	ID uint64
	// Addr is the listen address for both peer and client traffic.
	Addr string
	// Peers maps node IDs to addresses for bootstrapping (include yourself).
	// Addresses of members added later travel in the replicated state machine.
	Peers map[uint64]string
	// Join starts this server with an empty configuration, to be added to a
	// running cluster by an operator.
	Join    bool
	DataDir string
	// DebugAddr, if set, serves /raftstate and /healthz over HTTP.
	DebugAddr string

	TickInterval   time.Duration // default 10ms
	ElectionTicks  int           // default 15  (150-300ms randomized)
	HeartbeatTicks int           // default 5   (50ms)
	// SnapshotThreshold compacts the log once this many applied entries pile up
	// past the last snapshot; 0 disables compaction. Default 10000.
	SnapshotThreshold int
	// DisableCheckQuorum turns off leader quorum checking.
	DisableCheckQuorum bool

	// Seed for the node's election-timeout randomness (invariant I2: one seeded
	// source, passed in). 0 picks one from the clock, which is right for a real
	// process and wrong for a test.
	Seed int64

	Logger *slog.Logger
	// Storage overrides the on-disk storage (tests).
	Storage storage.Storage
}

func (c *Config) defaults() {
	if c.TickInterval == 0 {
		c.TickInterval = 10 * time.Millisecond
	}
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 15
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 5
	}
	if c.SnapshotThreshold == 0 {
		c.SnapshotThreshold = 10000
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Seed == 0 {
		c.Seed = time.Now().UnixNano() ^ int64(c.ID)*7919
	}
}

// Server is one cerberusd process.
type Server struct {
	cfg Config
	log *slog.Logger

	node *raft.Node
	st   storage.Storage
	kv   *store.Store
	tr   *transport.GRPC

	ops     chan func()
	done    chan struct{}           // closed when the driver loop exits; do() stops waiting on it
	waiters map[uint64]*writeWaiter // log index -> waiter; driver goroutine only
	reads   map[uint64]*readWaiter  // read id -> waiter;   driver goroutine only
	nextRd  uint64

	stat atomic.Pointer[statSnapshot]
	ctr  counters

	grpcSrv *grpc.Server
	httpSrv *http.Server
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	runErr   error
	runErrMu sync.Mutex
}

type writeWaiter struct {
	term uint64
	data []byte
	ch   chan writeResult
}

type writeResult struct {
	res store.Result
	err error
}

type readWaiter struct {
	key       string
	confirmed bool
	index     uint64
	ch        chan readResult
}

type readResult struct {
	value []byte
	found bool
	err   error
}

// counters are the cheap observability counters of ARCHITECTURE.md §9.
type counters struct {
	ticks, msgsIn, msgsOut         atomic.Int64
	appends, applies, proposals    atomic.Int64
	snapshotsTaken, snapshotsRecvd atomic.Int64
	reads, elections               atomic.Int64
	voteGranted, voteDenied        atomic.Int64
	snapshotsSent                  atomic.Int64
}

// statSnapshot is what RPC handlers read without touching the driver.
type statSnapshot struct {
	status raft.Status
	addrs  map[uint64]string
	keys   int
}

// New builds a server and recovers its durable state, but does not start it.
func New(cfg Config) (*Server, error) {
	cfg.defaults()
	s := &Server{
		cfg:     cfg,
		ops:     make(chan func(), 1024),
		done:    make(chan struct{}),
		waiters: make(map[uint64]*writeWaiter),
		reads:   make(map[uint64]*readWaiter),
		kv:      store.New(),
	}
	s.log = cfg.Logger

	st := cfg.Storage
	if st == nil {
		f, err := storage.OpenFile(filepath.Join(cfg.DataDir, fmt.Sprintf("node-%d", cfg.ID)))
		if err != nil {
			return nil, fmt.Errorf("server: opening storage: %w", err)
		}
		st = f
	}
	s.st = st

	hs, snap, ents, err := st.InitialState()
	if err != nil {
		return nil, fmt.Errorf("server: recovering state: %w", err)
	}
	var peers []uint64
	for id := range cfg.Peers {
		peers = append(peers, id)
	}
	slices.Sort(peers) // I3
	node, err := raft.Restart(raft.Config{
		ID:               cfg.ID,
		Peers:            peers,
		Join:             cfg.Join,
		CheckQuorum:      !cfg.DisableCheckQuorum,
		ElectionTimeout:  cfg.ElectionTicks,
		HeartbeatTimeout: cfg.HeartbeatTicks,
		Rand:             rand.New(rand.NewSource(cfg.Seed)),
	}, hs, snap, ents)
	if err != nil {
		return nil, fmt.Errorf("server: building raft node: %w", err)
	}
	s.node = node
	if snap != nil {
		if err := s.kv.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("server: restoring snapshot: %w", err)
		}
	}
	s.publishStatus()
	s.log.Info("recovered", "node", cfg.ID, "term", hs.Term, "commit", hs.Commit,
		"snapshot", snapIndex(snap), "entries", len(ents))
	return s, nil
}

func snapIndex(s *raft.Snapshot) uint64 {
	if s == nil {
		return 0
	}
	return s.Index
}

// Addr resolves a node ID to an address: replicated membership first, then the
// bootstrap list.
func (s *Server) addrOf(id uint64) (string, bool) {
	if a, ok := s.kv.Addr(id); ok {
		return a, true
	}
	a, ok := s.cfg.Peers[id]
	return a, ok
}

// Start begins serving. It returns once the listeners are up.
func (s *Server) Start() error {
	s.tr = transport.NewGRPC(s.cfg.ID, s.addrOf, s.log)

	lis, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("server: listening on %s: %w", s.cfg.Addr, err)
	}
	s.grpcSrv = grpc.NewServer(
		grpc.MaxRecvMsgSize(transport.MaxMessage),
		grpc.MaxSendMsgSize(transport.MaxMessage),
	)
	s.tr.Register(s.grpcSrv)
	s.registerKV(s.grpcSrv)

	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel

	s.wg.Add(2)
	go func() { defer s.wg.Done(); _ = s.grpcSrv.Serve(lis) }()
	go func() {
		defer s.wg.Done()
		defer close(s.done)
		if err := s.run(ctx); err != nil {
			s.setErr(err)
			s.log.Error("driver loop stopped", "err", err)
			s.grpcSrv.Stop()
		}
	}()

	if s.cfg.DebugAddr != "" {
		s.startDebug()
	}
	s.log.Info("serving", "node", s.cfg.ID, "addr", s.cfg.Addr)
	return nil
}

// Stop shuts the server down and releases storage.
func (s *Server) Stop() error {
	if s.cancel != nil {
		s.cancel()
	}
	if s.grpcSrv != nil {
		s.grpcSrv.Stop()
	}
	if s.httpSrv != nil {
		_ = s.httpSrv.Close()
	}
	s.wg.Wait()
	if s.tr != nil {
		_ = s.tr.Close()
	}
	return errors.Join(s.Err(), s.st.Close())
}

func (s *Server) setErr(err error) {
	s.runErrMu.Lock()
	defer s.runErrMu.Unlock()
	if s.runErr == nil {
		s.runErr = err
	}
}

// Err reports a fatal driver error, if any.
func (s *Server) Err() error {
	s.runErrMu.Lock()
	defer s.runErrMu.Unlock()
	return s.runErr
}

// --- the driver loop --------------------------------------------------------

func (s *Server) run(ctx context.Context) error {
	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()
	inbound := s.tr.Recv()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.node.Tick()
			s.ctr.ticks.Add(1)
		case m := <-inbound:
			s.ctr.msgsIn.Add(1)
			if err := s.node.Step(m); err != nil {
				s.log.Warn("step failed", "type", m.Type, "from", m.From, "err", err)
			}
		case op := <-s.ops:
			op()
		}
		// Batching: whatever else is already waiting is handled in the same pass,
		// so the fsync and the AppendEntries that follow are shared by every
		// request that piled up while the last fsync was in progress. Without
		// this, throughput is one entry per fsync.
		s.drainPending(inbound)
		if err := s.drain(); err != nil {
			return err
		}
	}
}

// drainPending handles events that are already queued, up to a bound so a flood
// cannot starve the persist/send/apply step.
func (s *Server) drainPending(inbound <-chan raft.Message) {
	for i := 0; i < maxBatch; i++ {
		select {
		case op := <-s.ops:
			op()
		case m := <-inbound:
			s.ctr.msgsIn.Add(1)
			if err := s.node.Step(m); err != nil {
				s.log.Warn("step failed", "type", m.Type, "from", m.From, "err", err)
			}
		default:
			return
		}
	}
}

const maxBatch = 512

// drain performs everything the core has asked for, in the order I5 demands.
func (s *Server) drain() error {
	for {
		rd := s.node.Ready()
		if rd.IsEmpty() {
			break
		}

		// 0. A snapshot from the leader goes to disk first; the rest of this
		// Ready is positioned relative to it.
		if rd.Snapshot != nil {
			if err := s.st.SaveSnapshot(*rd.Snapshot); err != nil {
				return fmt.Errorf("persisting snapshot: %w", err)
			}
		}
		// 1 & 2. HardState and entries are durable (fsync'd) BEFORE any message
		// below leaves the process. Invariant I5 (docs/INVARIANTS.md).
		if rd.HardState != nil {
			if err := s.st.SetHardState(*rd.HardState); err != nil {
				return fmt.Errorf("persisting hardstate: %w", err)
			}
		}
		if len(rd.Entries) > 0 {
			if err := s.st.Append(rd.Entries); err != nil {
				return fmt.Errorf("persisting entries: %w", err)
			}
			s.ctr.appends.Add(int64(len(rd.Entries)))
		}

		// 3. Only now may messages go out.
		for _, m := range rd.Messages {
			s.account(m)
			s.tr.Send(m)
		}
		s.recordReads(rd)

		// 4. Restore the state machine from a snapshot, then apply what follows.
		if rd.Snapshot != nil {
			if err := s.kv.Restore(rd.Snapshot.Data); err != nil {
				return fmt.Errorf("restoring snapshot: %w", err)
			}
			s.ctr.snapshotsRecvd.Add(1)
			s.failWritersThrough(rd.Snapshot.Index)
			s.log.Info("installed snapshot", s.attrs("index", rd.Snapshot.Index)...)
		}
		for _, e := range rd.CommittedEntries {
			s.apply(e)
		}

		// 5.
		s.node.Advance()
		s.serveReads()
		if err := s.maybeCompact(); err != nil {
			return err
		}
	}
	s.publishStatus()
	return nil
}

func (s *Server) account(m raft.Message) {
	s.ctr.msgsOut.Add(1)
	switch m.Type {
	case raft.MsgVote:
		s.ctr.elections.Add(1)
	case raft.MsgVoteResp:
		if m.Success {
			s.ctr.voteGranted.Add(1)
		} else {
			s.ctr.voteDenied.Add(1)
		}
	case raft.MsgSnap:
		s.ctr.snapshotsSent.Add(1)
	}
}

func (s *Server) apply(e raft.Entry) {
	s.ctr.applies.Add(1)
	res := s.kv.Apply(e)
	w, ok := s.waiters[e.Index]
	if !ok {
		return
	}
	delete(s.waiters, e.Index)
	if e.Term == w.term && bytes.Equal(e.Data, w.data) {
		w.ch <- writeResult{res: res}
		return
	}
	// A different entry committed at the index we proposed into: we lost
	// leadership and a new leader overwrote it. The outcome of OUR command is
	// unknown, so the client must retry with the same sequence number.
	w.ch <- writeResult{err: errOverwritten}
}

var (
	errOverwritten = errors.New("proposal overwritten by a new leader")
	errSnapshotted = errors.New("outcome unknown: log compacted past the proposal")
)

func (s *Server) failWritersThrough(index uint64) {
	for _, idx := range slices.Sorted(keys(s.waiters)) { // sorted: I3
		if idx <= index {
			s.waiters[idx].ch <- writeResult{err: errSnapshotted}
			delete(s.waiters, idx)
		}
	}
}

func keys[V any](m map[uint64]V) func(yield func(uint64) bool) {
	return func(yield func(uint64) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

func (s *Server) recordReads(rd raft.Ready) {
	for _, rs := range rd.ReadStates {
		if w, ok := s.reads[rs.ID]; ok {
			w.confirmed, w.index = true, rs.Index
		}
	}
	for _, id := range rd.DroppedReads {
		if w, ok := s.reads[id]; ok {
			w.ch <- readResult{err: &raft.NotLeaderError{Leader: s.node.Status().Lead}}
			delete(s.reads, id)
		}
	}
}

// serveReads answers confirmed reads the state machine has caught up to.
func (s *Server) serveReads() {
	applied := s.node.Status().Applied
	for _, id := range slices.Sorted(keys(s.reads)) { // sorted: I3
		w := s.reads[id]
		if !w.confirmed || applied < w.index {
			continue
		}
		v, found := s.kv.Get(w.key)
		w.ch <- readResult{value: v, found: found}
		delete(s.reads, id)
		s.ctr.reads.Add(1)
	}
}

// maybeCompact is the snapshot policy.
func (s *Server) maybeCompact() error {
	if s.cfg.SnapshotThreshold <= 0 {
		return nil
	}
	st := s.node.Status()
	if st.Applied < st.SnapIndex+uint64(s.cfg.SnapshotThreshold) {
		return nil
	}
	data, err := s.kv.Snapshot()
	if err != nil {
		return fmt.Errorf("serialising state machine: %w", err)
	}
	snap, err := s.node.Compact(st.Applied, data)
	if err != nil {
		return fmt.Errorf("compacting log: %w", err)
	}
	if err := s.st.SaveSnapshot(snap); err != nil {
		return fmt.Errorf("persisting snapshot: %w", err)
	}
	s.ctr.snapshotsTaken.Add(1)
	s.log.Info("compacted log", s.attrs("snapshot_index", snap.Index, "bytes", len(snap.Data))...)
	return nil
}

// attrs prefixes the fields every log line carries — nodeID, term, state,
// commitIndex — onto a log line.
func (s *Server) attrs(kv ...any) []any {
	st := s.node.Status()
	return append([]any{"nodeID", st.ID, "term", st.Term, "state", st.Role.String(), "commitIndex", st.Commit}, kv...)
}

func (s *Server) publishStatus() {
	st := &statSnapshot{status: s.node.Status(), addrs: s.kv.Addrs(), keys: s.kv.Len()}
	old := s.stat.Swap(st)
	if old == nil || old.status.Role != st.status.Role || old.status.Lead != st.status.Lead || old.status.Term != st.status.Term {
		if old != nil {
			s.log.Info("role change", s.attrs("leader", st.status.Lead)...)
		}
	}
}

// --- running work on the driver goroutine -----------------------------------

var errStopped = errors.New("server stopped")

// do runs f on the driver goroutine and returns its error. It gives up with
// errStopped once the driver loop has exited, because an op queued after that
// is never run and would otherwise wait on the caller's context alone.
func (s *Server) do(ctx context.Context, f func() error) error {
	done := make(chan error, 1)
	select {
	case s.ops <- func() { done <- f() }:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return errStopped
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		// The loop may have run f just before exiting; prefer its answer.
		select {
		case err := <-done:
			return err
		default:
			return errStopped
		}
	}
}

// Propose replicates a command and waits for it to be applied.
func (s *Server) Propose(ctx context.Context, cmd store.Command) (store.Result, error) {
	data := cmd.Encode()
	var w *writeWaiter
	var index uint64
	err := s.do(ctx, func() error {
		if err := s.node.Propose(data); err != nil {
			return err
		}
		st := s.node.Status()
		w = &writeWaiter{term: st.Term, data: data, ch: make(chan writeResult, 1)}
		index = st.LastIndex
		s.waiters[st.LastIndex] = w
		s.ctr.proposals.Add(1)
		return nil
	})
	if err != nil {
		return store.Result{}, err
	}
	select {
	case r := <-w.ch:
		return r.res, r.err
	case <-ctx.Done():
		// The outcome is now unknown to this caller, who will retry with the same
		// sequence number. Stop tracking the proposal so an entry that never
		// applies here cannot leak its waiter forever.
		s.forget(func() {
			if s.waiters[index] == w {
				delete(s.waiters, index)
			}
		})
		return store.Result{}, ctx.Err()
	}
}

// forget schedules best-effort cleanup on the driver goroutine.
func (s *Server) forget(f func()) {
	select {
	case s.ops <- f:
	default: // the driver is saturated; a stale waiter is cheaper than blocking a handler
	}
}

// Read is a linearizable read via ReadIndex.
func (s *Server) Read(ctx context.Context, key string) ([]byte, bool, error) {
	var w *readWaiter
	var id uint64
	err := s.do(ctx, func() error {
		s.nextRd++
		id = s.nextRd
		if err := s.node.ReadIndex(id); err != nil {
			return err
		}
		w = &readWaiter{key: key, ch: make(chan readResult, 1)}
		s.reads[id] = w
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	select {
	case r := <-w.ch:
		return r.value, r.found, r.err
	case <-ctx.Done():
		s.forget(func() { delete(s.reads, id) })
		return nil, false, ctx.Err()
	}
}

// ChangeMembership adds (as a learner), promotes, or removes a server.
func (s *Server) ChangeMembership(ctx context.Context, op string, id uint64, addr string) error {
	switch op {
	case "add":
		if addr == "" {
			return fmt.Errorf("%w: adding a server needs its address", errBadRequest)
		}
		// Publish the address through the log first, so that every node learns
		// where the newcomer lives before it is a member.
		if _, err := s.Propose(ctx, store.Command{Kind: store.KindSetAddr, Key: strconv.FormatUint(id, 10), Value: []byte(addr)}); err != nil {
			return err
		}
		return s.do(ctx, func() error { return s.node.ProposeConfChange(raft.ConfAddLearner, id) })
	case "promote":
		return s.do(ctx, func() error { return s.node.ProposeConfChange(raft.ConfPromote, id) })
	case "remove":
		return s.do(ctx, func() error { return s.node.ProposeConfChange(raft.ConfRemove, id) })
	}
	return fmt.Errorf("%w: unknown membership op %q", errBadRequest, op)
}

var errBadRequest = errors.New("bad request")

// Status is a lock-free view of the node for handlers and the debug endpoint.
func (s *Server) Status() (raft.Status, map[uint64]string, int) {
	st := s.stat.Load()
	return st.status, st.addrs, st.keys
}

// Counters returns the observability counters.
func (s *Server) Counters() map[string]int64 {
	return map[string]int64{
		"ticks": s.ctr.ticks.Load(), "msgs_in": s.ctr.msgsIn.Load(), "msgs_out": s.ctr.msgsOut.Load(),
		"entries_appended": s.ctr.appends.Load(), "entries_applied": s.ctr.applies.Load(),
		"proposals": s.ctr.proposals.Load(), "reads_served": s.ctr.reads.Load(),
		"elections_started": s.ctr.elections.Load(),
		"votes_granted":     s.ctr.voteGranted.Load(), "votes_denied": s.ctr.voteDenied.Load(),
		"snapshots_taken": s.ctr.snapshotsTaken.Load(), "snapshots_sent": s.ctr.snapshotsSent.Load(),
		"snapshots_installed": s.ctr.snapshotsRecvd.Load(),
	}
}
