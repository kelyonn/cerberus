package wire

import (
	"math/rand"
	"reflect"
	"testing"

	"github.com/kelyonn/cerberus/internal/raft"
)

func TestMessageRoundTrip(t *testing.T) {
	cases := []raft.Message{
		{Type: raft.MsgVote, From: 1, To: 2, Term: 9, LastLogIndex: 4, LastLogTerm: 3},
		{Type: raft.MsgVoteResp, From: 2, To: 1, Term: 9, Success: true},
		{Type: raft.MsgApp, From: 1, To: 3, Term: 9, PrevLogIndex: 5, PrevLogTerm: 2, LeaderCommit: 4, Round: 7,
			Entries: []raft.Entry{
				{Term: 9, Index: 6},                                              // no-op: Data == nil
				{Term: 9, Index: 7, Data: []byte{}},                              // empty but non-nil command
				{Term: 9, Index: 8, Data: []byte("payload")},                     //
				{Term: 9, Index: 9, Type: raft.EntryConfChange, Data: []byte{1}}, //
			}},
		{Type: raft.MsgAppResp, From: 3, To: 1, Term: 9, Success: true, MatchIndex: 9, Round: 7},
		{Type: raft.MsgSnap, From: 1, To: 4, Term: 9, Snapshot: &raft.Snapshot{
			Index: 100, Term: 8, Conf: raft.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}, Data: []byte("state"),
		}},
		{Type: raft.MsgSnapResp, From: 4, To: 1, Term: 9, Success: true, MatchIndex: 100},
	}
	for _, m := range cases {
		got, err := DecodeMessage(EncodeMessage(m))
		if err != nil {
			t.Fatalf("%v: %v", m.Type, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("%v round trip:\n got  %+v\n want %+v", m.Type, got, m)
		}
	}
}

// Truncated input must be an error, never a panic or a silent short read.
func TestDecodeRejectsTruncation(t *testing.T) {
	m := raft.Message{Type: raft.MsgApp, Term: 1, Entries: []raft.Entry{{Term: 1, Index: 1, Data: []byte("abc")}},
		Snapshot: &raft.Snapshot{Index: 1, Data: []byte("x")}}
	b := EncodeMessage(m)
	for i := 0; i < len(b); i++ {
		if _, err := DecodeMessage(b[:i]); err == nil {
			t.Fatalf("decoding %d of %d bytes succeeded", i, len(b))
		}
	}
	if _, err := DecodeMessage(append(b, 0)); err == nil {
		t.Fatal("trailing byte accepted")
	}
}

func TestDecodeNeverPanicsOnGarbage(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 5000; i++ {
		b := make([]byte, rng.Intn(200))
		rng.Read(b)
		_, _ = DecodeMessage(b)
		_, _ = DecodeEntry(b)
	}
}
