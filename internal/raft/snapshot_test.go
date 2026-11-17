package raft

import "testing"

func followerWithLog(t *testing.T, terms ...uint64) *Node {
	t.Helper()
	n := testNode(t, 2, []uint64{1, 2, 3})
	n.currentTerm = 5
	for i, term := range terms {
		if err := n.log.append(Entry{Index: uint64(i + 1), Term: term, Data: []byte{byte(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	return n
}

// §7 trap: a follower whose log already holds the snapshot's last entry keeps
// everything after it rather than being reset to the snapshot point.
func TestInstallSnapshotKeepsMatchingSuffix(t *testing.T) {
	n := followerWithLog(t, 1, 1, 1, 2, 2, 2) // indexes 1..6
	err := n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 5,
		Snapshot: &Snapshot{Index: 3, Term: 1, Data: []byte("s")}})
	if err != nil {
		t.Fatal(err)
	}
	if n.log.lastIndex() != 6 {
		t.Fatalf("log was truncated: lastIndex=%d, want 6", n.log.lastIndex())
	}
	if n.pendingSnap != nil {
		t.Fatal("matching snapshot must not be handed to the driver for restore")
	}
	if n.log.committed != 3 {
		t.Fatalf("committed=%d, want 3 (the snapshot proves the prefix committed)", n.log.committed)
	}
	if rd := n.Ready(); rd.Snapshot != nil {
		t.Fatal("Ready carries a snapshot for a matching install")
	}
}

func TestInstallSnapshotReplacesDivergedLog(t *testing.T) {
	n := followerWithLog(t, 1, 1, 3, 3) // our index 3 is term 3
	err := n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 5,
		Snapshot: &Snapshot{Index: 3, Term: 2, Data: []byte("s")}})
	if err != nil {
		t.Fatal(err)
	}
	if n.log.lastIndex() != 3 || n.log.offset() != 3 {
		t.Fatalf("log not reset to snapshot point: offset=%d last=%d", n.log.offset(), n.log.lastIndex())
	}
	rd := n.Ready()
	if rd.Snapshot == nil || rd.Snapshot.Index != 3 {
		t.Fatalf("Ready.Snapshot = %+v", rd.Snapshot)
	}
	if n.log.applied != 3 || n.log.committed != 3 {
		t.Fatalf("applied=%d committed=%d, want both 3", n.log.applied, n.log.committed)
	}
	n.Advance()
	if rd2 := n.Ready(); rd2.Snapshot != nil {
		t.Fatal("snapshot reported twice after Advance")
	}
}

func TestInstallSnapshotAlreadyCommittedIsAcknowledged(t *testing.T) {
	n := followerWithLog(t, 1, 1, 1, 1)
	n.log.commitTo(4)
	_ = n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 5, Snapshot: &Snapshot{Index: 2, Term: 1}})
	var resp *Message
	for i := range n.msgs {
		if n.msgs[i].Type == MsgSnapResp {
			resp = &n.msgs[i]
		}
	}
	if resp == nil || !resp.Success || resp.MatchIndex != 4 {
		t.Fatalf("want success with MatchIndex=4 so the leader moves on, got %+v", resp)
	}
}

func TestCompactMovesSentinelAndKeepsTermLookup(t *testing.T) {
	n := followerWithLog(t, 1, 1, 2, 2, 3)
	n.log.commitTo(5)
	n.log.applied = 5

	snap, err := n.Compact(3, []byte("state"))
	if err != nil {
		t.Fatal(err)
	}
	if snap.Index != 3 || snap.Term != 2 {
		t.Fatalf("snapshot = %+v", snap)
	}
	if n.log.firstIndex() != 4 || n.log.lastIndex() != 5 {
		t.Fatalf("first=%d last=%d", n.log.firstIndex(), n.log.lastIndex())
	}
	// prevLogTerm at the boundary must still resolve (RAFT_DESIGN.md §6).
	if term, ok := n.log.termAt(3); !ok || term != 2 {
		t.Fatalf("termAt(sentinel) = %d,%v", term, ok)
	}
	if _, ok := n.log.termAt(2); ok {
		t.Fatal("termAt below the sentinel must report 'compacted', not a term")
	}
	if _, err := n.Compact(2, nil); err == nil {
		t.Fatal("compacting backwards must fail")
	}
	n2 := followerWithLog(t, 1, 1, 1)
	if _, err := n2.Compact(3, nil); err == nil {
		t.Fatal("compacting past applied must fail")
	}
}

// A leader whose log is compacted past a follower's nextIndex falls back to
// InstallSnapshot instead of fabricating a prevLogTerm.
func TestLeaderSendsSnapshotWhenFollowerBehindCompaction(t *testing.T) {
	n := testNode(t, 1, []uint64{1, 2, 3})
	n.currentTerm = 2
	for i := uint64(1); i <= 6; i++ {
		_ = n.log.append(Entry{Index: i, Term: 2, Data: []byte{byte(i)}})
	}
	n.log.commitTo(6)
	n.log.applied = 6
	if _, err := n.Compact(5, []byte("s")); err != nil {
		t.Fatal(err)
	}
	n.role = RoleLeader
	n.nextIndex[3] = 2 // follower 3 needs entry 2, which is gone
	n.sendAppend(3)

	if len(n.msgs) != 1 || n.msgs[0].Type != MsgSnap || n.msgs[0].Snapshot.Index != 5 {
		t.Fatalf("msgs = %+v", n.msgs)
	}
	// While it is in flight, a heartbeat must not resend the whole snapshot.
	n.sendAppend(3)
	if len(n.msgs) != 1 {
		t.Fatalf("snapshot resent while in flight: %d msgs", len(n.msgs))
	}
}
