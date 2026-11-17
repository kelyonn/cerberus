package raft

import (
	"cmp"
	"fmt"
	"math/rand"
	"slices"
)

// Config describes a node at construction. Everything the node needs is passed
// in; the node reaches for nothing global.
type Config struct {
	// ID of this node. Must be non-zero — zero means None.
	ID uint64

	// Peers is every voting member of the founding cluster, including ID itself.
	// After the first configuration entry is in the log, the log is the source
	// of truth and Peers only matters until then.
	Peers []uint64

	// Join starts the node with an EMPTY configuration, for a server being added
	// to a running cluster. It neither votes nor campaigns until the leader's log
	// tells it what the configuration is.
	Join bool

	// MaxAppendBytes bounds the entries in one AppendEntries message, so a far
	// behind follower is fed in pieces rather than one enormous message, and a
	// pipelined stream of messages has a natural window. 0 means 256 KiB.
	MaxAppendBytes int

	// CheckQuorum makes a leader step down if it has not heard from a quorum
	// within an election timeout, and makes it ignore vote requests while it has
	// (§6, "disruptive servers"). Without it a partitioned leader believes
	// itself leader indefinitely — which is exactly the situation ReadIndex
	// exists to be safe in.
	CheckQuorum bool

	// ElectionTimeout is the minimum number of ticks a follower waits without
	// hearing from a leader before starting an election. The actual timeout is
	// randomized in [ElectionTimeout, 2*ElectionTimeout) — randomization is what
	// breaks split votes, and a fixed value will hang the cluster in a
	// re-election loop (§5.2).
	ElectionTimeout int

	// HeartbeatTimeout is how many ticks a leader waits between heartbeats.
	// Must be well below ElectionTimeout: broadcastTime ≪ electionTimeout.
	HeartbeatTimeout int

	// Rand is the single source of randomness for this node.
	//
	// INVARIANT I2 (docs/INVARIANTS.md): no package-level rand anywhere. One seeded
	// *rand.Rand per run, threaded explicitly, so that a failing run reproduces
	// byte-for-byte from its seed. This field is why election timeouts do not
	// destroy reproducibility.
	Rand *rand.Rand
}

func (c Config) validate() error {
	switch {
	case c.ID == None:
		return fmt.Errorf("raft: node ID must be non-zero")
	case !c.Join && len(c.Peers) == 0:
		return fmt.Errorf("raft: Peers must be non-empty")
	case !c.Join && !slices.Contains(c.Peers, c.ID):
		return fmt.Errorf("raft: Peers must contain the node's own ID %d", c.ID)
	case c.ElectionTimeout <= 0:
		return fmt.Errorf("raft: ElectionTimeout must be positive")
	case c.HeartbeatTimeout <= 0:
		return fmt.Errorf("raft: HeartbeatTimeout must be positive")
	case c.HeartbeatTimeout >= c.ElectionTimeout:
		return fmt.Errorf("raft: HeartbeatTimeout %d must be well below ElectionTimeout %d",
			c.HeartbeatTimeout, c.ElectionTimeout)
	case c.Rand == nil:
		return fmt.Errorf("raft: Rand must be provided (invariant I2: no package-level rand)")
	}
	return nil
}

// Node is one Raft server: a pure state machine driven by Tick and Step.
type Node struct {
	id uint64

	// conf is the configuration in force: the last conf-change entry in the log,
	// adopted on append (config.go). baseConf is the configuration before any
	// entry still in the log — the founding Peers, or a snapshot's Conf.
	// Both are kept sorted; see invariant I3 below.
	conf     ConfState
	baseConf ConfState
	// pendingConf is the index of an uncommitted conf-change entry, 0 if none.
	pendingConf uint64

	checkQuorum  bool
	recentActive map[uint64]bool

	maxAppendBytes int
	// replicating[peer] is true once a follower has acknowledged our log: from
	// then on entries are streamed to it optimistically, without waiting for each
	// acknowledgement (pipelining). False means "probing": one message at a
	// time until we learn where its log matches ours.
	replicating map[uint64]bool
	// dirty: entries were appended since the last broadcast. Several proposals
	// in one driver iteration therefore cost one AppendEntries per follower and
	// one fsync, not one each (batching).
	dirty bool

	// Persistent state (Figure 2). currentTerm and votedFor reach disk via
	// Ready.HardState before any message that depends on them is sent.
	currentTerm uint64
	votedFor    uint64
	log         *raftLog

	role Role
	lead uint64

	// Leader-only, reinitialised on every election.
	//
	// nextIndex is a GUESS, corrected downward when a follower rejects.
	// matchIndex is KNOWLEDGE, and only ever moves up. The commit rule uses
	// matchIndex and never nextIndex — conflating them is the classic early bug
	// that commits entries a follower does not actually hold.
	nextIndex  map[uint64]uint64
	matchIndex map[uint64]uint64

	// Candidate-only: who has answered this election, and how.
	votes map[uint64]bool

	electionElapsed  int
	heartbeatElapsed int

	electionTimeout           int
	randomizedElectionTimeout int
	heartbeatTimeout          int

	rng *rand.Rand

	// Outbound messages accumulated since the last Advance.
	msgs []Message

	// prevHardState is the last HardState the driver was told to persist, so
	// Ready can report only genuine changes.
	prevHardState HardState

	// pending records what the most recent Ready reported, so Advance consumes
	// exactly that and no more. Without this, a Ready call that is not followed
	// by Advance (or a second Ready before Advance) would double-count entries.
	pending    Ready
	hasPending bool

	// snapshot is the latest snapshot this node holds, kept so a leader can send
	// it. Never mutated after assignment: messages share the pointer.
	snapshot *Snapshot
	// pendingSnap is a snapshot received from a leader that the driver has not
	// yet persisted and restored.
	pendingSnap *Snapshot

	// ReadIndex state (read.go). round numbers the leader's heartbeat rounds;
	// ackRound[peer] is the highest round that peer has echoed; reads are
	// requests awaiting a quorum of acks.
	round       uint64
	roundQueued bool
	ackRound    map[uint64]uint64
	reads       []readRequest
	readStates  []ReadState
	dropped     []uint64

	// ticks is the logical clock, used only to time out snapshot transfers.
	ticks uint64
	// snapSent[peer] is the tick a snapshot was sent, present only while in flight.
	snapSent map[uint64]uint64
}

// New creates a node in the follower role at term 0 with an empty log — the
// state every Raft server starts in, and the state a restarted server starts in
// before its persisted HardState and log are loaded back.
func New(c Config) (*Node, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}

	// INVARIANT I3 (docs/INVARIANTS.md): Go randomizes map iteration order
	// deliberately. Peers are held in a sorted slice and always iterated in that
	// order, so no behaviour can depend on hash order. This is the easiest
	// invariant in the project to violate by accident and it silently destroys
	// determinism when you do.
	base := ConfState{}
	if !c.Join {
		base = normalized(ConfState{Voters: c.Peers})
	}
	peers := base.Voters

	n := &Node{
		id:               c.ID,
		conf:             base,
		baseConf:         base,
		checkQuorum:      c.CheckQuorum,
		recentActive:     make(map[uint64]bool),
		replicating:      make(map[uint64]bool),
		maxAppendBytes:   cmp.Or(c.MaxAppendBytes, 256<<10),
		log:              newLog(),
		role:             RoleFollower,
		votedFor:         None,
		lead:             None,
		nextIndex:        make(map[uint64]uint64, len(peers)),
		matchIndex:       make(map[uint64]uint64, len(peers)),
		votes:            make(map[uint64]bool, len(peers)),
		snapSent:         make(map[uint64]uint64),
		ackRound:         make(map[uint64]uint64),
		electionTimeout:  c.ElectionTimeout,
		heartbeatTimeout: c.HeartbeatTimeout,
		rng:              c.Rand,
	}
	n.resetElectionTimer()
	return n, nil
}

// Restart rebuilds a node from state recovered off disk after a crash.
//
// currentTerm and votedFor come back exactly as they were, which is what makes
// the durability rule mean anything: a node that promised a vote before dying
// must still remember that promise, or it can vote twice in one term and elect
// two leaders.
//
// lastApplied deliberately does NOT come back — it restarts at zero and the log
// is replayed into the state machine. That is safe precisely because Apply is
// deterministic (invariant I4): replaying the same entries must produce the same
// state. It is also why a nondeterministic Apply is so dangerous here — the
// divergence it produces appears only after a restart and looks exactly like a
// consensus bug.
//
// snap, if non-nil, is the latest durable snapshot: the log restarts just after
// it, and the driver must restore the state machine from snap.Data before
// replaying the entries that follow.
func Restart(c Config, hs HardState, snap *Snapshot, entries []Entry) (*Node, error) {
	n, err := New(c)
	if err != nil {
		return nil, err
	}
	n.currentTerm = hs.Term
	n.votedFor = hs.Vote
	n.prevHardState = hs

	if snap != nil {
		cp := *snap
		n.snapshot = &cp
		n.log.restore(snap.Index, snap.Term)
		n.baseConf = normalized(snap.Conf)
	}
	if err := n.log.append(entries...); err != nil {
		return nil, err
	}
	n.log.stabled = n.log.lastIndex()
	n.log.commitTo(hs.Commit)
	// The configuration is whatever the log says it is (§8): replay it.
	n.recomputeConf()
	return n, nil
}

// ID returns this node's ID.
func (n *Node) ID() uint64 { return n.id }

// quorum is a strict majority: ⌊n/2⌋ + 1. Not "more than half the responses",
// not "all but one" — a strict majority of the configured cluster.
func (n *Node) quorum() int { return len(n.conf.Voters)/2 + 1 }

// resetElectionTimer picks a fresh randomized timeout from this node's own
// seeded source (invariant I2).
func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.randomizedElectionTimeout = n.electionTimeout + n.rng.Intn(n.electionTimeout)
}

// Tick advances the logical clock by one.
//
// This is the only notion of time in the core. There is no time.Now and no
// timer; a simulated hour costs a few hundred thousand cheap calls, which is
// what lets the harness explore rare interleavings (ADR-002).
func (n *Node) Tick() {
	n.ticks++
	if n.role == RoleLeader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.heartbeatTimeout {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		n.electionElapsed++
		if n.electionElapsed >= n.electionTimeout {
			n.electionElapsed = 0
			if n.checkQuorum && !n.quorumActive() {
				// We have not heard from a majority for a whole election
				// timeout: we may well have been deposed already. Stop acting
				// as leader rather than serve from a stale view.
				n.becomeFollower(n.currentTerm, None)
				return
			}
			n.recentActive = make(map[uint64]bool)
		}
		return
	}

	// A server that is not a voter — a learner, a removed server, or a joiner
	// that has not yet learned the configuration — never campaigns.
	if !n.isVoter(n.id) {
		n.electionElapsed = 0
		return
	}

	n.electionElapsed++
	if n.electionElapsed >= n.randomizedElectionTimeout {
		n.becomeCandidate()
	}
}

// quorumActive reports whether a majority of voters (counting ourselves) were
// heard from since the last check.
func (n *Node) quorumActive() bool {
	active := 0
	for _, p := range n.conf.Voters { // sorted: invariant I3
		if p == n.id || n.recentActive[p] {
			active++
		}
	}
	return active >= n.quorum()
}

// inLease reports whether this node has recently heard from a live leader (or is
// one). §6: while it has, it must neither update its term nor grant a vote on
// a RequestVote — otherwise a removed or partitioned server, whose term keeps
// climbing, can depose a healthy leader at will.
func (n *Node) inLease() bool {
	switch n.role {
	case RoleLeader:
		return n.checkQuorum
	case RoleFollower:
		return n.lead != None && n.electionElapsed < n.electionTimeout
	}
	return false
}

// Step feeds one inbound message into the state machine.
func (n *Node) Step(m Message) error {
	// §6, disruptive servers: ignore vote requests from within a live leader's
	// lease BEFORE touching the term. Reordering this after the term rule would
	// let the very request we are ignoring bump our term.
	if m.Type == MsgVote && n.inLease() {
		return nil
	}

	// The rule that applies to every role, checked FIRST, before any
	// type-specific handling (RAFT_DESIGN.md §2). Getting this ordering wrong is
	// a rich source of bugs: a stale leader must step down on seeing a higher
	// term even if the message is otherwise something it would ignore.
	switch {
	case m.Term > n.currentTerm:
		// Only a message FROM a leader names one. A vote request does not tell
		// us who the leader is, and certainly does not grant the vote — it only
		// moves us to the new term as a follower, and the vote decision happens
		// in handleVote after the up-to-date check. Responses carry no
		// leadership claim either.
		lead := None
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)

	case m.Term < n.currentTerm:
		// Stale message. Reply so the sender discovers the current term and
		// steps down — dropping it silently would leave a deposed leader
		// retrying forever.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Term: n.currentTerm, Success: false})
		case MsgApp:
			n.send(Message{Type: MsgAppResp, To: m.From, Term: n.currentTerm, Success: false})
		case MsgSnap:
			n.send(Message{Type: MsgSnapResp, To: m.From, Term: n.currentTerm, Success: false})
		}
		return nil
	}

	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgApp:
		return n.handleAppend(m)
	case MsgAppResp:
		n.handleAppendResp(m)
	case MsgSnap:
		return n.handleSnapshot(m)
	case MsgSnapResp:
		n.handleSnapshotResp(m)
	default:
		return fmt.Errorf("raft: unknown message type %d", m.Type)
	}
	return nil
}

// Propose submits a command for replication. Only a leader can; anyone else
// reports who to redirect to via ErrNotLeader.
func (n *Node) Propose(cmd []byte) error {
	if n.role != RoleLeader {
		return &NotLeaderError{Leader: n.lead}
	}
	return n.appendAndBroadcast(Entry{
		Term:  n.currentTerm,
		Index: n.log.lastIndex() + 1,
		Data:  cmd,
	})
}

// appendAndBroadcast appends one entry to the leader's own log. The broadcast is
// deferred to Ready (flushAppends), so every entry appended during one driver
// iteration goes out in a single message per follower.
func (n *Node) appendAndBroadcast(e Entry) error {
	if err := n.log.append(e); err != nil {
		return err
	}
	// The leader trivially holds what it just wrote. Recording it here keeps the
	// commit rule uniform: it counts matchIndex across all voters including self,
	// with no special case for the leader.
	n.matchIndex[n.id] = n.log.lastIndex()
	n.nextIndex[n.id] = n.log.lastIndex() + 1
	if e.Type == EntryConfChange {
		n.afterAppendConf(e)
	}
	n.dirty = true
	// With no other voter there is nobody to wait for.
	n.maybeCommit()
	return nil
}

// flushAppends sends pending entries. Called from Ready.
func (n *Node) flushAppends() {
	if n.dirty && n.role == RoleLeader {
		n.broadcastAppend()
	}
}

// NotLeaderError is returned by Propose on a non-leader. Leader is the node the
// client should retry against, or None if this node does not know one.
type NotLeaderError struct{ Leader uint64 }

func (e *NotLeaderError) Error() string {
	if e.Leader == None {
		return "raft: not leader, and no leader currently known"
	}
	return fmt.Sprintf("raft: not leader, try node %d", e.Leader)
}

// --- role transitions -------------------------------------------------------

func (n *Node) becomeFollower(term, lead uint64) {
	n.abandonReads()
	if term > n.currentTerm {
		n.currentTerm = term
		// A new term means the vote from the old term is meaningless. Clearing
		// it is what allows this node to vote in the new term.
		n.votedFor = None
	}
	n.role = RoleFollower
	n.lead = lead
	n.resetElectionTimer()
}

// becomeCandidate starts an election: §5.2.
func (n *Node) becomeCandidate() {
	n.currentTerm++
	n.role = RoleCandidate
	n.lead = None
	n.votedFor = n.id // a candidate always votes for itself
	n.resetElectionTimer()

	n.votes = map[uint64]bool{n.id: true}

	// A single-voter cluster is its own majority and wins immediately.
	if len(n.conf.Voters) == 1 {
		n.becomeLeader()
		return
	}

	for _, peer := range n.conf.Voters { // sorted: invariant I3
		if peer == n.id {
			continue
		}
		n.send(Message{
			Type:         MsgVote,
			To:           peer,
			Term:         n.currentTerm,
			LastLogIndex: n.log.lastIndex(),
			LastLogTerm:  n.log.lastTerm(),
		})
	}
}

// becomeLeader takes leadership and immediately appends a no-op entry.
//
// The no-op is not cosmetic. RAFT_DESIGN.md §5: a leader may not commit an entry
// from a previous term by counting replicas, so a fresh leader can commit
// nothing at all until it has an entry of its own term in the log. Appending one
// on election is what unblocks that, and it advances commitIndex past every
// inherited entry as a side effect — which is also what makes a read servable
// immediately after an election rather than after the next client write.
func (n *Node) becomeLeader() {
	n.role = RoleLeader
	n.lead = n.id
	n.heartbeatElapsed = 0

	// Leader state is rebuilt from scratch every election (Figure 2).
	// nextIndex starts optimistic and is corrected downward by rejections;
	// matchIndex starts at zero because the new leader knows nothing yet.
	n.nextIndex = make(map[uint64]uint64)
	n.matchIndex = make(map[uint64]uint64)
	for _, peer := range n.members() {
		n.nextIndex[peer] = n.log.lastIndex() + 1
		n.matchIndex[peer] = 0
	}
	n.recentActive = make(map[uint64]bool)
	n.electionElapsed = 0
	// An inherited conf entry may still be uncommitted; it blocks a new change
	// until it commits (§8: one change in flight).
	n.pendingConf = n.lastConfIndex()
	if n.pendingConf <= n.log.committed {
		n.pendingConf = 0
	}
	n.snapSent = make(map[uint64]uint64)
	n.ackRound = make(map[uint64]uint64)
	n.replicating = make(map[uint64]bool)
	n.reads, n.roundQueued = nil, false

	// appendAndBroadcast sets our own matchIndex and sends to everyone.
	_ = n.appendAndBroadcast(Entry{
		Term:  n.currentTerm,
		Index: n.log.lastIndex() + 1,
		Data:  nil, // nil Data == no-op
	})
}

// --- outbound ---------------------------------------------------------------

// send queues a message. It does not transmit anything: the core has no network
// (invariant I1). Messages leave in Ready.Messages, after the driver has
// persisted the HardState and entries in that same Ready.
func (n *Node) send(m Message) {
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.currentTerm
	}
	n.msgs = append(n.msgs, m)
}

// --- the Ready contract -----------------------------------------------------

func (n *Node) hardState() HardState {
	return HardState{Term: n.currentTerm, Vote: n.votedFor, Commit: n.log.committed}
}

// Ready returns the work the driver must now perform. It does not mutate
// progress state — the driver has not done the work yet. Calling Ready twice
// without an intervening Advance returns the same work twice, which is
// deliberate: it means a driver that crashes mid-cycle simply redoes it.
func (n *Node) Ready() Ready {
	n.flushAppends()
	rd := Ready{
		Snapshot:         n.pendingSnap,
		ReadStates:       slices.Clone(n.readStates),
		DroppedReads:     slices.Clone(n.dropped),
		Entries:          n.log.unstableEntries(),
		CommittedEntries: n.log.nextCommittedEntries(),
		Messages:         slices.Clone(n.msgs),
	}
	// Only Term and Vote force a HardState write. They are the promises Figure 2
	// says must survive a crash. Commit rides along whenever one is written, but
	// a change in commitIndex ALONE is not worth a write: it is re-derivable (a
	// restarted node relearns it from the leader), and persisting it costs a
	// full atomic file replace — three fsyncs — on every commit. ADR-010.
	if hs := n.hardState(); hs.Term != n.prevHardState.Term || hs.Vote != n.prevHardState.Vote {
		rd.HardState = &hs
	}
	n.pending, n.hasPending = rd, true
	return rd
}

// Advance acknowledges that everything in the most recent Ready has been
// persisted, sent, and applied, and moves the node's progress markers up to
// match.
func (n *Node) Advance() {
	if !n.hasPending {
		return
	}
	rd := n.pending

	if len(rd.Entries) > 0 {
		last := rd.Entries[len(rd.Entries)-1].Index
		if last > n.log.stabled {
			n.log.stabled = last
		}
	}
	if len(rd.CommittedEntries) > 0 {
		n.log.applied = rd.CommittedEntries[len(rd.CommittedEntries)-1].Index
	}
	if rd.HardState != nil {
		n.prevHardState = *rd.HardState
	}
	if rd.Snapshot != nil && n.pendingSnap == rd.Snapshot {
		n.pendingSnap = nil
	}
	// Drop exactly the messages that were handed out. Anything queued since the
	// Ready call stays put for the next cycle.
	n.msgs = n.msgs[len(rd.Messages):]
	n.readStates = n.readStates[len(rd.ReadStates):]
	n.dropped = n.dropped[len(rd.DroppedReads):]
	// Everything queued so far has now been handed out, so a later ReadIndex
	// needs a fresh round: its request arrived after those messages were sent.
	n.roundQueued = false

	n.pending, n.hasPending = Ready{}, false
}

// --- observability ----------------------------------------------------------
//
// ARCHITECTURE.md §9: build the state dump in week 1, you will use it
// constantly. The invariant checkers in the harness read the cluster through
// these, which is also why they are read-only copies.

// Status is a snapshot of the node's state for logging and assertions.
type Status struct {
	ID        uint64
	Role      Role
	Term      uint64
	Vote      uint64
	Lead      uint64
	Commit    uint64
	Applied   uint64
	LastIndex uint64

	// FirstIndex is the lowest entry still in the log; SnapIndex is the index the
	// latest snapshot covers (0 if none). FirstIndex == SnapIndex+1 always.
	FirstIndex uint64
	SnapIndex  uint64

	Conf ConfState
}

func (n *Node) Status() Status {
	return Status{
		ID:        n.id,
		Role:      n.role,
		Term:      n.currentTerm,
		Vote:      n.votedFor,
		Lead:      n.lead,
		Commit:    n.log.committed,
		Applied:   n.log.applied,
		LastIndex: n.log.lastIndex(),

		FirstIndex: n.log.firstIndex(),
		SnapIndex:  n.log.offset(),

		Conf: n.Conf(),
	}
}

// LogEntries returns a copy of every real entry in the log, for invariant
// checking. A copy, so a checker cannot perturb the run it is observing.
func (n *Node) LogEntries() []Entry {
	return n.log.slice(n.log.firstIndex(), n.log.lastIndex()+1)
}

// TermAt exposes the log's term lookup to the harness's S3 checker.
func (n *Node) TermAt(i uint64) (uint64, bool) { return n.log.termAt(i) }
