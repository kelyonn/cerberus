package store

import (
	"bytes"
	"math/rand"
	"testing"

	"github.com/kelyonn/cerberus/internal/raft"
)

func put(c, seq uint64, k, v string) Command {
	return Command{ClientID: c, Seq: seq, Kind: KindPut, Key: k, Value: []byte(v)}
}

func TestCommandRoundTrip(t *testing.T) {
	cases := []Command{
		put(1, 1, "k", "v"),
		{ClientID: 2, Seq: 9, Kind: KindDelete, Key: "gone"},
		{ClientID: 3, Seq: 4, Kind: KindCAS, Key: "k", Value: []byte("new"), Expected: []byte("old")},
		{ClientID: 3, Seq: 5, Kind: KindCAS, Key: "k", Value: []byte("new"), ExpectNone: true},
		put(0, 0, "", ""),
	}
	for _, c := range cases {
		got, err := DecodeCommand(c.Encode())
		if err != nil {
			t.Fatalf("%+v: %v", c, err)
		}
		if got.ClientID != c.ClientID || got.Seq != c.Seq || got.Kind != c.Kind || got.Key != c.Key ||
			!bytes.Equal(got.Value, c.Value) || got.ExpectNone != c.ExpectNone || !bytes.Equal(got.Expected, c.Expected) {
			t.Fatalf("round trip: got %+v want %+v", got, c)
		}
	}
	if _, err := DecodeCommand([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected error on truncated input")
	}
}

// TESTING.md §7 scenario 6: same (clientID, seqNum) twice → one effect, identical responses.
func TestDuplicateRequest(t *testing.T) {
	s := New()
	r1 := s.ApplyCommand(put(7, 1, "x", "a"))
	// Another client overwrites between the original and the retry. A naive
	// state machine re-applies the retry and resurrects "a".
	s.ApplyCommand(put(8, 1, "x", "b"))
	r2 := s.ApplyCommand(put(7, 1, "x", "a"))

	if !r1.Equal(r2) {
		t.Fatalf("duplicate returned %+v, original %+v", r2, r1)
	}
	if v, _ := s.Get("x"); string(v) != "b" {
		t.Fatalf("duplicate was re-applied: x = %q, want b", v)
	}
}

func TestDuplicateCASReturnsCachedResult(t *testing.T) {
	s := New()
	s.ApplyCommand(put(1, 1, "k", "0"))
	cas := Command{ClientID: 2, Seq: 1, Kind: KindCAS, Key: "k", Expected: []byte("0"), Value: []byte("1")}
	first := s.ApplyCommand(cas)
	if !first.OK {
		t.Fatal("first CAS should succeed")
	}
	// A retry must report the ORIGINAL success, not "failed: value is now 1".
	if retry := s.ApplyCommand(cas); !retry.Equal(first) {
		t.Fatalf("retry %+v != original %+v", retry, first)
	}
}

func TestStaleSeqIsRejected(t *testing.T) {
	s := New()
	s.ApplyCommand(put(1, 5, "k", "v5"))
	if r := s.ApplyCommand(put(1, 3, "k", "old")); !r.Stale {
		t.Fatalf("want Stale, got %+v", r)
	}
	if v, _ := s.Get("k"); string(v) != "v5" {
		t.Fatalf("stale command mutated state: %q", v)
	}
}

func TestOperations(t *testing.T) {
	tests := []struct {
		name string
		cmds []Command
		key  string
		want string
		has  bool
		last Result
	}{
		{"put then get", []Command{put(1, 1, "a", "1")}, "a", "1", true, Result{OK: true}},
		{"overwrite", []Command{put(1, 1, "a", "1"), put(1, 2, "a", "2")}, "a", "2", true, Result{OK: true}},
		{"delete existing", []Command{put(1, 1, "a", "1"), {ClientID: 1, Seq: 2, Kind: KindDelete, Key: "a"}}, "a", "", false, Result{OK: true, Found: true}},
		{"delete missing is idempotent", []Command{{ClientID: 1, Seq: 1, Kind: KindDelete, Key: "a"}}, "a", "", false, Result{OK: true}},
		{"cas hit", []Command{put(1, 1, "a", "1"), {ClientID: 1, Seq: 2, Kind: KindCAS, Key: "a", Expected: []byte("1"), Value: []byte("2")}}, "a", "2", true, Result{OK: true, Found: true}},
		{"cas miss reports current", []Command{put(1, 1, "a", "1"), {ClientID: 1, Seq: 2, Kind: KindCAS, Key: "a", Expected: []byte("9"), Value: []byte("2")}}, "a", "1", true, Result{Found: true, Value: []byte("1")}},
		{"cas expect none on missing", []Command{{ClientID: 1, Seq: 1, Kind: KindCAS, Key: "a", ExpectNone: true, Value: []byte("n")}}, "a", "n", true, Result{OK: true}},
		{"cas expect none on present fails", []Command{put(1, 1, "a", "1"), {ClientID: 1, Seq: 2, Kind: KindCAS, Key: "a", ExpectNone: true, Value: []byte("n")}}, "a", "1", true, Result{Found: true, Value: []byte("1")}},
		{"cas expected empty vs absent", []Command{{ClientID: 1, Seq: 1, Kind: KindCAS, Key: "a", Expected: nil, Value: []byte("n")}}, "a", "", false, Result{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := New()
			var last Result
			for _, c := range tc.cmds {
				last = s.ApplyCommand(c)
			}
			v, ok := s.Get(tc.key)
			if ok != tc.has || string(v) != tc.want {
				t.Fatalf("get = %q,%v want %q,%v", v, ok, tc.want, tc.has)
			}
			if !last.Equal(tc.last) {
				t.Fatalf("last result %+v want %+v", last, tc.last)
			}
		})
	}
}

func TestApplySkipsNoopsAndConfEntries(t *testing.T) {
	s := New()
	s.Apply(raft.Entry{Index: 1, Term: 1}) // no-op
	s.Apply(raft.Entry{Index: 2, Term: 1, Type: raft.EntryConfChange, Data: put(1, 1, "k", "v").Encode()})
	if s.Len() != 0 {
		t.Fatal("no-op / conf entries must not touch the KV map")
	}
	s.Apply(raft.Entry{Index: 3, Term: 1, Data: put(1, 1, "k", "v").Encode()})
	if s.Len() != 1 {
		t.Fatal("normal entry not applied")
	}
}

func randomCmds(rng *rand.Rand, n int) []Command {
	var out []Command
	seq := map[uint64]uint64{}
	for i := 0; i < n; i++ {
		cl := uint64(rng.Intn(4) + 1)
		seq[cl]++
		k := string(rune('a' + rng.Intn(5)))
		v := string(rune('A' + rng.Intn(26)))
		switch rng.Intn(3) {
		case 0:
			out = append(out, Command{ClientID: cl, Seq: seq[cl], Kind: KindPut, Key: k, Value: []byte(v)})
		case 1:
			out = append(out, Command{ClientID: cl, Seq: seq[cl], Kind: KindDelete, Key: k})
		default:
			out = append(out, Command{ClientID: cl, Seq: seq[cl], Kind: KindCAS, Key: k, Expected: []byte(v), Value: []byte(v + v)})
		}
	}
	return out
}

// I4: same entries in, same state out.
func TestApplyDeterministic(t *testing.T) {
	for seed := int64(1); seed <= 50; seed++ {
		cmds := randomCmds(rand.New(rand.NewSource(seed)), 200)
		a, b := New(), New()
		for _, c := range cmds {
			ra, rb := a.ApplyCommand(c), b.ApplyCommand(c)
			if !ra.Equal(rb) {
				t.Fatalf("seed %d: results diverged on %+v", seed, c)
			}
		}
		if !bytes.Equal(a.Hash(), b.Hash()) {
			t.Fatalf("seed %d: states diverged", seed)
		}
	}
}

// The session table is part of the snapshot. After Restore a retried command
// must still be suppressed.
func TestSnapshotRestoreKeepsSessions(t *testing.T) {
	s := New()
	s.ApplyCommand(put(1, 1, "k", "v1"))
	s.ApplyCommand(put(2, 1, "k", "v2"))
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	r := New()
	if err := r.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(r.Hash(), s.Hash()) {
		t.Fatal("restored state differs")
	}
	// Client 1's request was applied before the snapshot; client 2 overwrote it.
	// Retrying client 1 must NOT resurrect v1.
	r.ApplyCommand(put(1, 1, "k", "v1"))
	if v, _ := r.Get("k"); string(v) != "v2" {
		t.Fatalf("duplicate re-applied after restore: k = %q", v)
	}
}

func TestSnapshotRestoreRoundTripRandom(t *testing.T) {
	for seed := int64(1); seed <= 30; seed++ {
		s := New()
		for _, c := range randomCmds(rand.New(rand.NewSource(seed)), 150) {
			s.ApplyCommand(c)
		}
		snap, _ := s.Snapshot()
		r := New()
		if err := r.Restore(snap); err != nil {
			t.Fatal(err)
		}
		snap2, _ := r.Snapshot()
		if !bytes.Equal(snap, snap2) {
			t.Fatalf("seed %d: snapshot not stable across restore", seed)
		}
	}
	if err := New().Restore([]byte{0, 0}); err == nil {
		t.Fatal("expected error for truncated snapshot")
	}
}

func TestSetAddrIsReplicatedStateAndSurvivesSnapshot(t *testing.T) {
	s := New()
	s.ApplyCommand(Command{Kind: KindSetAddr, Key: "4", Value: []byte("10.0.0.4:7000")})
	s.ApplyCommand(Command{Kind: KindSetAddr, Key: "not-a-number", Value: []byte("x")}) // ignored, deterministically
	if a, ok := s.Addr(4); !ok || a != "10.0.0.4:7000" {
		t.Fatalf("addr = %q, %v", a, ok)
	}
	snap, _ := s.Snapshot()
	r := New()
	if err := r.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if a, _ := r.Addr(4); a != "10.0.0.4:7000" {
		t.Fatalf("restored addr = %q", a)
	}
	if len(r.Addrs()) != 1 {
		t.Fatalf("addrs = %v", r.Addrs())
	}
}
