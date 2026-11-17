package raft

import "testing"

// exchange delivers messages between two nodes until quiescent, counting how many
// AppendEntries the leader sent.
func exchange(t *testing.T, leader, follower *Node, maxRounds int) (appends int) {
	t.Helper()
	for round := 0; round < maxRounds; round++ {
		moved := false
		for _, src := range []*Node{leader, follower} {
			dst := follower
			if src == follower {
				dst = leader
			}
			rd := src.Ready()
			for _, m := range rd.Messages {
				if m.To != dst.id {
					continue
				}
				if m.Type == MsgApp {
					appends++
				}
				if err := dst.Step(m); err != nil {
					t.Fatal(err)
				}
				moved = true
			}
			src.Advance()
		}
		if !moved {
			return appends
		}
	}
	t.Fatalf("no quiescence after %d rounds", maxRounds)
	return
}

// Fast backup: a follower with a long conflicting suffix converges in a handful
// of round trips, not one per conflicting entry (RAFT_DESIGN.md §4.1).
func TestFastBackupSkipsWholeConflictingTerm(t *testing.T) {
	leader := testNode(t, 1, []uint64{1, 2, 3})
	follower := testNode(t, 2, []uint64{1, 2, 3})

	for i := uint64(1); i <= 10; i++ {
		_ = leader.log.append(Entry{Index: i, Term: 1, Data: []byte{1}})
		_ = follower.log.append(Entry{Index: i, Term: 1, Data: []byte{1}})
	}
	for i := uint64(11); i <= 80; i++ { // follower: 70 entries of a deposed term 2
		_ = follower.log.append(Entry{Index: i, Term: 2, Data: []byte{2}})
	}
	for i := uint64(11); i <= 100; i++ { // leader: 90 entries of term 3
		_ = leader.log.append(Entry{Index: i, Term: 3, Data: []byte{3}})
	}
	leader.currentTerm, follower.currentTerm = 3, 3
	leader.role, leader.lead = RoleLeader, 1
	follower.lead = 1
	leader.matchIndex[1] = 100
	leader.nextIndex[2] = 101
	leader.nextIndex[3] = 101
	leader.sendAppend(2)

	appends := exchange(t, leader, follower, 100)
	if follower.log.lastIndex() != 100 {
		t.Fatalf("follower did not converge: last=%d", follower.log.lastIndex())
	}
	for i := uint64(1); i <= 100; i++ {
		lt, _ := leader.log.termAt(i)
		ft, _ := follower.log.termAt(i)
		if lt != ft {
			t.Fatalf("index %d: leader term %d, follower term %d", i, lt, ft)
		}
	}
	// One entry per round trip would be ~70. A term per round trip is a handful.
	if appends > 8 {
		t.Fatalf("took %d AppendEntries to resynchronise; fast backup is not skipping terms", appends)
	}
}

func TestSingleVoterCommitsWithoutAcks(t *testing.T) {
	n := testNode(t, 1, []uint64{1})
	for i := 0; i < 30 && n.role != RoleLeader; i++ {
		n.Tick()
	}
	if n.role != RoleLeader {
		t.Fatal("single node did not elect itself")
	}
	for _, c := range []string{"a", "b", "c"} {
		if err := n.Propose([]byte(c)); err != nil {
			t.Fatal(err)
		}
	}
	rd := n.Ready()
	if n.log.committed != 4 { // no-op + 3
		t.Fatalf("committed=%d, want 4: a lone voter must not wait for acknowledgements", n.log.committed)
	}
	if len(rd.CommittedEntries) != 4 {
		t.Fatalf("committed entries in Ready = %d", len(rd.CommittedEntries))
	}
}

// Several proposals in one driver iteration cost one AppendEntries per follower.
func TestProposalsAreBatched(t *testing.T) {
	n := leaderOf3(t)
	n.Ready()
	n.Advance()
	for i := 0; i < 10; i++ {
		_ = n.Propose([]byte{byte(i)})
	}
	rd := n.Ready()
	perPeer := map[uint64]int{}
	var carried int
	for _, m := range rd.Messages {
		if m.Type == MsgApp {
			perPeer[m.To]++
			if m.To == 2 {
				carried = len(m.Entries)
			}
		}
	}
	if perPeer[2] != 1 || perPeer[3] != 1 {
		t.Fatalf("AppendEntries per follower = %v, want exactly one each", perPeer)
	}
	if carried != 11 { // the election no-op, not yet acknowledged, plus the 10 proposals
		t.Fatalf("the batch carried %d entries, want 11", carried)
	}
}

func leaderOf3(t *testing.T) *Node {
	t.Helper()
	n := testNode(t, 1, []uint64{1, 2, 3})
	n.currentTerm = 1
	n.becomeLeader()
	n.Ready()
	n.Advance()
	return n
}

// Once a follower is replicating, successive messages are streamed without
// waiting for acknowledgements.
func TestPipeliningStreamsWithoutWaitingForAcks(t *testing.T) {
	n := leaderOf3(t)
	n.replicating[2] = true
	n.nextIndex[2] = n.log.lastIndex() + 1

	var prevs []uint64
	for i := 0; i < 3; i++ {
		_ = n.Propose([]byte{byte(i)})
		for _, m := range n.Ready().Messages {
			if m.Type == MsgApp && m.To == 2 {
				prevs = append(prevs, m.PrevLogIndex)
			}
		}
		n.Advance()
	}
	if len(prevs) != 3 || prevs[1] != prevs[0]+1 || prevs[2] != prevs[1]+1 {
		t.Fatalf("PrevLogIndex per message = %v; each should start where the last ended", prevs)
	}
}

// A message is bounded in size, yet always makes progress.
func TestAppendEntriesRespectsSizeLimit(t *testing.T) {
	n := testNode(t, 1, []uint64{1, 2, 3})
	for i := uint64(1); i <= 20; i++ {
		_ = n.log.append(Entry{Index: i, Term: 1, Data: make([]byte, 100)})
	}
	if got := len(n.log.sliceLimited(1, 21, 300)); got < 1 || got > 3 {
		t.Fatalf("limit 300 bytes returned %d entries", got)
	}
	if got := len(n.log.sliceLimited(1, 21, 1)); got != 1 {
		t.Fatalf("a tiny limit must still return one entry, got %d", got)
	}
	if got := len(n.log.sliceLimited(1, 21, 0)); got != 20 {
		t.Fatalf("no limit returned %d", got)
	}
}
