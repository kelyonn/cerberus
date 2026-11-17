package harness

import (
	"fmt"
	"hash/fnv"
	"math/rand"
	"slices"

	"github.com/kelyonn/cerberus/internal/raft"
	"github.com/kelyonn/cerberus/internal/storage"
	"github.com/kelyonn/cerberus/internal/store"
)

// TB is the slice of testing.TB the harness needs. Taking an interface rather
// than testing.TB directly lets the cluster run outside a test — which is what
// cmd/cerberussim does to render a live trace.
type TB interface {
	Helper()
	Fatalf(format string, args ...any)
	Logf(format string, args ...any)
}

// ClusterConfig describes a simulated cluster.
type ClusterConfig struct {
	Nodes            int
	Seed             int64
	Network          NetworkConfig
	ElectionTimeout  int
	HeartbeatTimeout int

	// SnapshotThreshold, if > 0, makes every node compact its log once this many
	// applied entries have accumulated past its last snapshot. Small values make
	// snapshot transfer the common path, which is how the snapshot code gets
	// exercised by the randomized suite rather than only by hand-written tests.
	SnapshotThreshold int

	// MaxAppendBytes caps entries per AppendEntries (raft.Config.MaxAppendBytes).
	// Tiny values make batches small and pipelines long, which is where the
	// subtle bugs live.
	MaxAppendBytes int

	// CheckQuorum turns on leader quorum checking and leader-side vote-request
	// suppression (raft.Config.CheckQuorum). Off by default so tests can hold a
	// partitioned leader in its stale belief long enough to examine it.
	CheckQuorum bool

	// OnDeliver, if set, is called for every message that actually arrives —
	// after drops and partitions have had their say. This is the observability
	// hook from ARCHITECTURE.md §9: it is how you watch an election happen
	// rather than inferring it from the outcome.
	OnDeliver func(tick uint64, m raft.Message)
}

// WithDefaults fills in the timing from RAFT_DESIGN.md §9. At a 10ms tick,
// 15 ticks is 150ms, so the randomized election timeout lands in the paper's
// 150–300ms band and heartbeats go out every 50ms.
func (c ClusterConfig) WithDefaults() ClusterConfig {
	if c.Nodes == 0 {
		c.Nodes = 3
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = 15
	}
	if c.HeartbeatTimeout == 0 {
		c.HeartbeatTimeout = 5
	}
	if c.Network == (NetworkConfig{}) {
		c.Network = DefaultNetwork()
	}
	return c
}

// Cluster is a whole Raft cluster in one goroutine, with simulated storage, a
// simulated network, and a simulated clock.
//
// There are no goroutines here and no sleeps anywhere. A test that fails does so
// at a specific tick, from a specific seed, and will do so again every time.
type Cluster struct {
	t   TB
	cfg ClusterConfig

	ids      []uint64 // sorted; invariant I3. Grows as nodes are added.
	founding []uint64 // the initial voters, passed to every founding node
	joined   map[uint64]bool
	master   *rand.Rand
	nodes    map[uint64]*raft.Node
	rngs     map[uint64]*rand.Rand

	net     *Network
	checker *Checker
	now     uint64

	// Simulated durable storage, one per node. Survives Crash.
	stores map[uint64]*storage.Mem

	// Simulated state machine: the entries each node has applied, in order.
	// The real KV store arrives with step 6 of RAFT_DESIGN.md §10; for
	// consensus tests, "what was applied and in what order" is the whole
	// question.
	applied map[uint64][]raft.Entry

	// The real KV state machine, one per node, fed by CommittedEntries.
	kv map[uint64]*store.Store

	// In-flight linearizable reads (reads.go).
	writes    map[writeKey]*writeOp
	reads     map[uint64]*readOp
	readOrder []uint64
	nextRead  uint64

	crashed map[uint64]bool
}

// NewCluster builds a cluster of Nodes members with IDs 1..N.
func NewCluster(t TB, cfg ClusterConfig) *Cluster {
	t.Helper()
	cfg = cfg.WithDefaults()

	// One master source per run. Every other source in the system descends from
	// it, so the entire run is a pure function of Seed (invariant I2).
	master := rand.New(rand.NewSource(cfg.Seed))

	c := &Cluster{
		t:       t,
		cfg:     cfg,
		nodes:   make(map[uint64]*raft.Node),
		rngs:    make(map[uint64]*rand.Rand),
		stores:  make(map[uint64]*storage.Mem),
		kv:      make(map[uint64]*store.Store),
		reads:   make(map[uint64]*readOp),
		writes:  make(map[writeKey]*writeOp),
		applied: make(map[uint64][]raft.Entry),
		crashed: make(map[uint64]bool),
		checker: NewChecker(),
		joined:  make(map[uint64]bool),
		master:  master,
		net:     NewNetwork(cfg.Network, rand.New(rand.NewSource(master.Int63()))),
	}

	for i := 1; i <= cfg.Nodes; i++ {
		c.ids = append(c.ids, uint64(i))
	}
	slices.Sort(c.ids)
	c.founding = slices.Clone(c.ids)

	for _, id := range c.ids {
		c.rngs[id] = rand.New(rand.NewSource(master.Int63()))
		c.stores[id] = storage.NewMem()
		c.kv[id] = store.New()
		n, err := raft.New(c.nodeConfig(id))
		if err != nil {
			t.Fatalf("harness: creating node %d: %v", id, err)
		}
		c.nodes[id] = n
	}
	return c
}

func (c *Cluster) nodeConfig(id uint64) raft.Config {
	return raft.Config{
		ID:               id,
		Peers:            slices.Clone(c.founding),
		Join:             c.joined[id],
		CheckQuorum:      c.cfg.CheckQuorum,
		MaxAppendBytes:   c.cfg.MaxAppendBytes,
		ElectionTimeout:  c.cfg.ElectionTimeout,
		HeartbeatTimeout: c.cfg.HeartbeatTimeout,
		Rand:             c.rngs[id],
	}
}

// Step advances the cluster by one tick: every live node ticks, due messages are
// delivered, every live node's driver loop runs, and the safety properties are
// asserted.
func (c *Cluster) Step() {
	c.t.Helper()
	c.now++

	for _, id := range c.ids {
		if !c.crashed[id] {
			c.nodes[id].Tick()
		}
	}

	for _, m := range c.net.Deliver(c.now) {
		if c.crashed[m.To] {
			continue // a crashed node is not listening
		}
		if c.cfg.OnDeliver != nil {
			c.cfg.OnDeliver(c.now, m)
		}
		if err := c.nodes[m.To].Step(m); err != nil {
			c.t.Fatalf("harness: tick %d: node %d rejected %s from %d: %v",
				c.now, m.To, m.Type, m.From, err)
		}
	}

	for _, id := range c.ids {
		if !c.crashed[id] {
			c.drive(id)
		}
	}

	c.checker.SetTick(c.now)
	if err := c.checker.Check(c.liveIDs(), c.nodes); err != nil {
		c.t.Fatalf("harness: tick %d, seed %d: %v", c.now, c.cfg.Seed, err)
	}
}

// drive is the driver loop from ARCHITECTURE.md §3.1. The ordering of the body
// is load-bearing: persist, then send, then apply.
func (c *Cluster) drive(id uint64) {
	c.t.Helper()
	n := c.nodes[id]

	rd := n.Ready()
	if rd.IsEmpty() {
		return
	}

	// 0. A snapshot received from the leader goes to disk first: everything else
	// in this Ready is positioned relative to it.
	if rd.Snapshot != nil {
		if err := c.stores[id].SaveSnapshot(*rd.Snapshot); err != nil {
			c.t.Fatalf("harness: node %d: persisting snapshot: %v", id, err)
		}
	}

	// 1 & 2. Persist. In the real implementation these are fsync'd writes to
	// hardstate and the log segments; here they are just maps, but they survive
	// Crash, which is the property that matters.
	if rd.HardState != nil {
		if err := c.stores[id].SetHardState(*rd.HardState); err != nil {
			c.t.Fatalf("harness: node %d: persisting hardstate: %v", id, err)
		}
	}
	if err := c.stores[id].Append(rd.Entries); err != nil {
		c.t.Fatalf("harness: node %d: persisting entries: %v", id, err)
	}

	// 3. Only now may messages go out. INVARIANT I5. If this line moved above
	// the two blocks over it, the cluster would still pass every happy-path
	// test and would lose data on crash.
	for _, m := range rd.Messages {
		c.assertDurable(id, m)
		c.net.Send(c.now, m)
	}

	c.recordReads(id, rd)

	// 4. Restore the state machine from the snapshot, then apply what follows it.
	if rd.Snapshot != nil {
		if err := c.checker.ObserveSnapshot(id, *rd.Snapshot); err != nil {
			c.t.Fatalf("harness: tick %d, seed %d: %v", c.now, c.cfg.Seed, err)
		}
		if err := c.kv[id].Restore(rd.Snapshot.Data); err != nil {
			c.t.Fatalf("harness: node %d: restoring snapshot: %v", id, err)
		}
	}
	for _, e := range rd.CommittedEntries {
		if err := c.checker.ObserveApply(id, e); err != nil {
			c.t.Fatalf("harness: tick %d, seed %d: %v", c.now, c.cfg.Seed, err)
		}
		c.applied[id] = append(c.applied[id], e)
		res := c.kv[id].Apply(e)
		c.completeWrite(id, e, res)
	}

	// 5.
	n.Advance()

	c.serveReads(id)
	c.maybeCompact(id)
}

// maybeCompact is the driver's snapshot policy: once enough entries have been
// applied past the last snapshot, serialise the state machine and let Raft
// discard the log behind it.
func (c *Cluster) maybeCompact(id uint64) {
	c.t.Helper()
	if c.cfg.SnapshotThreshold <= 0 {
		return
	}
	n := c.nodes[id]
	st := n.Status()
	if st.Applied < st.SnapIndex+uint64(c.cfg.SnapshotThreshold) {
		return
	}
	data, err := c.kv[id].Snapshot()
	if err != nil {
		c.t.Fatalf("harness: node %d: serialising state machine: %v", id, err)
	}
	snap, err := n.Compact(st.Applied, data)
	if err != nil {
		c.t.Fatalf("harness: node %d: compacting at %d: %v", id, st.Applied, err)
	}
	if err := c.stores[id].SaveSnapshot(snap); err != nil {
		c.t.Fatalf("harness: node %d: persisting snapshot: %v", id, err)
	}
}

// assertDurable enforces invariant I5 from the outside: a promise must already
// be on stable storage when the message making it leaves the node. If the
// driver ordering were ever broken, this fails at the exact step.
func (c *Cluster) assertDurable(id uint64, m raft.Message) {
	c.t.Helper()
	st := c.stores[id]
	switch {
	case m.Type == raft.MsgVoteResp && m.Success:
		// A Ready can batch several steps, so durable state may already have
		// moved on to a later term; what must never happen is durable state
		// that does NOT yet reflect the promise.
		hs := st.HardState()
		if hs.Term < m.Term || (hs.Term == m.Term && hs.Vote != m.To) {
			c.t.Fatalf("harness: tick %d, seed %d: I5 violated: node %d granted vote to %d in term %d but durable state is %+v",
				c.now, c.cfg.Seed, id, m.To, m.Term, hs)
		}
	case m.Type == raft.MsgAppResp && m.Success:
		// Within a term a follower's log only grows (the leader is append-only),
		// so the ack must be covered. A later term may have legitimately
		// rewritten the suffix since.
		if hs := st.HardState(); hs.Term == m.Term && st.LastIndex() < m.MatchIndex {
			c.t.Fatalf("harness: tick %d, seed %d: I5 violated: node %d acked index %d but durably holds only %d",
				c.now, c.cfg.Seed, id, m.MatchIndex, st.LastIndex())
		}
	}
}

// --- faults -----------------------------------------------------------------

// Crash kills a node. Volatile state is lost; the contents of its Storage
// survive, exactly as a SIGKILL would leave them.
func (c *Cluster) Crash(id uint64) {
	c.t.Helper()
	c.crashed[id] = true
	c.failReadsOn(id, ErrReadNodeDown)
	c.failWritesOn(id, ErrWriteNodeDown)
}

// Restart brings a crashed node back, rebuilding it from persisted state only.
func (c *Cluster) Restart(id uint64) {
	c.t.Helper()
	hs, snap, ents, err := c.stores[id].InitialState()
	if err != nil {
		c.t.Fatalf("harness: recovering node %d: %v", id, err)
	}
	n, err := raft.Restart(c.nodeConfig(id), hs, snap, ents)
	if err != nil {
		c.t.Fatalf("harness: restarting node %d: %v", id, err)
	}
	c.nodes[id] = n
	c.applied[id] = nil // the state machine is rebuilt by replaying the log
	c.kv[id] = store.New()
	if snap != nil {
		if err := c.kv[id].Restore(snap.Data); err != nil {
			c.t.Fatalf("harness: node %d: restoring snapshot on restart: %v", id, err)
		}
	}
	c.crashed[id] = false
}

// Partition isolates the listed groups from each other.
func (c *Cluster) Partition(groups ...[]uint64) { c.net.Partition(groups...) }

// Isolate cuts one node off from everyone else.
func (c *Cluster) Isolate(id uint64) {
	var rest []uint64
	for _, o := range c.ids {
		if o != id {
			rest = append(rest, o)
		}
	}
	c.net.Partition([]uint64{id}, rest)
}

// Heal removes all partitions.
func (c *Cluster) Heal() { c.net.Heal() }

// --- inspection -------------------------------------------------------------

func (c *Cluster) liveIDs() []uint64 {
	var out []uint64
	for _, id := range c.ids {
		if !c.crashed[id] {
			out = append(out, id)
		}
	}
	return out
}

// Leader returns the current leader if there is exactly one among live nodes.
func (c *Cluster) Leader() (uint64, bool) {
	var found []uint64
	for _, id := range c.liveIDs() {
		if c.nodes[id].Status().Role == raft.RoleLeader {
			found = append(found, id)
		}
	}
	if len(found) == 1 {
		return found[0], true
	}
	return 0, false
}

// RunUntilLeader steps until a single leader exists, or fails the test.
func (c *Cluster) RunUntilLeader(maxSteps int) uint64 {
	c.t.Helper()
	for i := 0; i < maxSteps; i++ {
		c.Step()
		if id, ok := c.Leader(); ok {
			return id
		}
	}
	c.t.Fatalf("harness: seed %d: no leader after %d steps%s", c.cfg.Seed, maxSteps, c.dump())
	return 0
}

// Run steps the cluster n times.
func (c *Cluster) Run(n int) {
	c.t.Helper()
	for i := 0; i < n; i++ {
		c.Step()
	}
}

// Propose submits a command to the current leader, failing if there isn't one.
func (c *Cluster) Propose(cmd []byte) uint64 {
	c.t.Helper()
	id, ok := c.Leader()
	if !ok {
		c.t.Fatalf("harness: seed %d: Propose with no leader%s", c.cfg.Seed, c.dump())
	}
	if err := c.nodes[id].Propose(cmd); err != nil {
		c.t.Fatalf("harness: proposing to node %d: %v", id, err)
	}
	return id
}

// ProposeTo submits a command to a specific node, returning whatever the node
// says. Used to write to a node that believes it is leader but may not be —
// which is the interesting case.
func (c *Cluster) ProposeTo(id uint64, cmd []byte) error {
	return c.nodes[id].Propose(cmd)
}

// Status returns a node's status.
func (c *Cluster) Status(id uint64) raft.Status { return c.nodes[id].Status() }

// Now is the current tick.
func (c *Cluster) Now() uint64 { return c.now }

// IDs returns the cluster's node IDs, sorted.
func (c *Cluster) IDs() []uint64 { return slices.Clone(c.ids) }

// IsCrashed reports whether a node is currently down.
func (c *Cluster) IsCrashed(id uint64) bool { return c.crashed[id] }

// LogOf returns a copy of a node's log, for rendering.
func (c *Cluster) LogOf(id uint64) []raft.Entry { return c.nodes[id].LogEntries() }

// Applied returns the commands a node's state machine has applied, no-op
// entries excluded — those are Raft's business, not the state machine's.
func (c *Cluster) Applied(id uint64) [][]byte {
	var out [][]byte
	for _, e := range c.applied[id] {
		if e.Data != nil {
			out = append(out, e.Data)
		}
	}
	return out
}

// Hash summarises the entire cluster's state in one number.
//
// This is what makes determinism checkable: run a seed twice, hash both, and any
// difference at all — a different election timeout, a different map iteration,
// a stray time.Now — shows up as a different number. Invariants I1 through I4
// are, in the end, enforced by this function.
func (c *Cluster) Hash() uint64 {
	h := fnv.New64a()
	for _, id := range c.ids {
		st := c.nodes[id].Status()
		fmt.Fprintf(h, "n%d r%d t%d v%d c%d a%d s%d|",
			st.ID, st.Role, st.Term, st.Vote, st.Commit, st.Applied, st.SnapIndex)
		for _, e := range c.nodes[id].LogEntries() {
			fmt.Fprintf(h, "%d@%d:%x,", e.Index, e.Term, e.Data)
		}
		// The state machine is part of the cluster's state too: a nondeterministic
		// Apply or snapshot encoding changes this even when every log is equal.
		h.Write(c.kv[id].Hash())
		h.Write([]byte(";"))
	}
	return h.Sum64()
}

// dump renders the cluster for a failure message. ARCHITECTURE.md §9 promises
// this will get used constantly, which is why it exists before it is needed.
func (c *Cluster) dump() string {
	s := fmt.Sprintf("\n  tick %d, %d in flight", c.now, c.net.InFlight())
	for _, id := range c.ids {
		st := c.nodes[id].Status()
		state := st.Role.String()
		if c.crashed[id] {
			state = "CRASHED"
		}
		s += fmt.Sprintf("\n  n%d %-9s term=%d vote=%d lead=%d commit=%d applied=%d last=%d",
			id, state, st.Term, st.Vote, st.Lead, st.Commit, st.Applied, st.LastIndex)
	}
	return s
}

// KV returns a node's state machine.
func (c *Cluster) KV(id uint64) *store.Store { return c.kv[id] }

// CheckKVConsistency asserts invariant I4 from the outside: two nodes that have
// applied the same prefix must hold byte-identical state. A nondeterministic
// Apply shows up here, looking exactly like a consensus bug.
func (c *Cluster) CheckKVConsistency() error {
	byApplied := make(map[uint64]uint64) // applied index -> node
	for _, id := range c.liveIDs() {
		idx := c.nodes[id].Status().Applied
		if other, ok := byApplied[idx]; ok {
			if string(c.kv[id].Hash()) != string(c.kv[other].Hash()) {
				return fmt.Errorf("I4 violated: nodes %d and %d both applied through index %d but their KV state differs", other, id, idx)
			}
			continue
		}
		byApplied[idx] = id
	}
	return nil
}

// AddNode creates a brand-new server that knows nothing and is not yet part of
// any configuration. It becomes a member only when the leader's log says so
// (ProposeConf). Returns the new node's ID.
func (c *Cluster) AddNode() uint64 {
	c.t.Helper()
	id := c.ids[len(c.ids)-1] + 1
	c.joined[id] = true
	c.rngs[id] = rand.New(rand.NewSource(c.master.Int63()))
	c.stores[id] = storage.NewMem()
	c.kv[id] = store.New()
	n, err := raft.New(c.nodeConfig(id))
	if err != nil {
		c.t.Fatalf("harness: creating joining node %d: %v", id, err)
	}
	c.nodes[id] = n
	c.ids = append(c.ids, id)
	return id
}

// ProposeConf submits a membership change to the current leader.
func (c *Cluster) ProposeConf(op raft.ConfOp, id uint64) error {
	c.t.Helper()
	leader, ok := c.Leader()
	if !ok {
		return fmt.Errorf("harness: no leader to propose %s %d to", op, id)
	}
	return c.nodes[leader].ProposeConfChange(op, id)
}

// Conf returns the configuration a node currently operates under.
func (c *Cluster) Conf(id uint64) raft.ConfState { return c.nodes[id].Conf() }

// Match is how far the leader knows a member's log matches its own.
func (c *Cluster) Match(id uint64) uint64 {
	leader, ok := c.Leader()
	if !ok {
		return 0
	}
	m, _ := c.nodes[leader].PeerMatch(id)
	return m
}
