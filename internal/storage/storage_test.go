package storage

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/kelyonn/cerberus/internal/raft"
)

func ent(idx, term uint64, data string) raft.Entry {
	e := raft.Entry{Index: idx, Term: term}
	if data != "" {
		e.Data = []byte(data)
	}
	return e
}

type factory struct {
	name string
	// open returns a store plus a func that "crashes" and reopens it.
	open func(t *testing.T) (Storage, func() Storage)
}

func factories() []factory {
	return []factory{
		{"mem", func(t *testing.T) (Storage, func() Storage) {
			m := NewMem()
			return m, func() Storage { return m }
		}},
		{"file", func(t *testing.T) (Storage, func() Storage) {
			dir := t.TempDir()
			f, err := openFile(dir, 200) // tiny segments to exercise rolling
			if err != nil {
				t.Fatal(err)
			}
			cur := Storage(f)
			return f, func() Storage {
				cur.Close()
				g, err := openFile(dir, 200)
				if err != nil {
					t.Fatalf("reopen: %v", err)
				}
				cur = g
				return g
			}
		}},
	}
}

func TestStorageRoundTrip(t *testing.T) {
	for _, fc := range factories() {
		t.Run(fc.name, func(t *testing.T) {
			s, reopen := fc.open(t)
			hs := raft.HardState{Term: 3, Vote: 2, Commit: 1}
			if err := s.SetHardState(hs); err != nil {
				t.Fatal(err)
			}
			ents := []raft.Entry{ent(1, 1, ""), ent(2, 1, "a"), ent(3, 2, "bb")}
			if err := s.Append(ents); err != nil {
				t.Fatal(err)
			}
			got, snap, gents, err := reopen().InitialState()
			if err != nil {
				t.Fatal(err)
			}
			if got != hs || snap != nil || !reflect.DeepEqual(gents, ents) {
				t.Fatalf("got hs=%v snap=%v ents=%v", got, snap, gents)
			}
			// nil Data (no-op) must stay distinct from a command.
			if gents[0].Data != nil || gents[1].Data == nil {
				t.Fatal("nil vs non-nil Data not preserved")
			}
		})
	}
}

// §5.3: a conflicting suffix is replaced, and a replay must agree.
func TestAppendOverwritesConflictingSuffix(t *testing.T) {
	for _, fc := range factories() {
		t.Run(fc.name, func(t *testing.T) {
			s, reopen := fc.open(t)
			must(t, s.Append([]raft.Entry{ent(1, 1, "a"), ent(2, 1, "b"), ent(3, 1, "c"), ent(4, 1, "d")}))
			must(t, s.Append([]raft.Entry{ent(3, 2, "C"), ent(4, 2, "D")}))
			_, _, got, _ := reopen().InitialState()
			want := []raft.Entry{ent(1, 1, "a"), ent(2, 1, "b"), ent(3, 2, "C"), ent(4, 2, "D")}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %v want %v", got, want)
			}
		})
	}
}

func TestAppendRejectsGap(t *testing.T) {
	for _, fc := range factories() {
		t.Run(fc.name, func(t *testing.T) {
			s, _ := fc.open(t)
			if err := s.Append([]raft.Entry{ent(1, 1, "a")}); err != nil {
				t.Fatal(err)
			}
			if err := s.Append([]raft.Entry{ent(5, 1, "x")}); err == nil {
				t.Fatal("expected gap error")
			}
		})
	}
}

// §7: matching snapshot keeps the suffix; a non-matching one discards the log.
func TestSnapshotSuffixRetention(t *testing.T) {
	cases := []struct {
		name     string
		snap     raft.Snapshot
		wantIdxs []uint64
	}{
		{"matching term keeps suffix", raft.Snapshot{Index: 3, Term: 1, Data: []byte("s")}, []uint64{4, 5}},
		{"mismatched term discards log", raft.Snapshot{Index: 3, Term: 9, Data: []byte("s")}, nil},
		{"beyond the log discards log", raft.Snapshot{Index: 20, Term: 1, Data: []byte("s")}, nil},
	}
	for _, fc := range factories() {
		for _, tc := range cases {
			t.Run(fc.name+"/"+tc.name, func(t *testing.T) {
				s, reopen := fc.open(t)
				must(t, s.Append([]raft.Entry{ent(1, 1, "a"), ent(2, 1, "b"), ent(3, 1, "c"), ent(4, 1, "d"), ent(5, 1, "e")}))
				must(t, s.SaveSnapshot(tc.snap))
				_, snap, got, err := reopen().InitialState()
				if err != nil {
					t.Fatal(err)
				}
				if snap == nil || snap.Index != tc.snap.Index || string(snap.Data) != "s" {
					t.Fatalf("snapshot not recovered: %+v", snap)
				}
				var idxs []uint64
				for _, e := range got {
					idxs = append(idxs, e.Index)
				}
				if !reflect.DeepEqual(idxs, tc.wantIdxs) {
					t.Fatalf("entries after snapshot: got %v want %v", idxs, tc.wantIdxs)
				}
			})
		}
	}
}

// A discarded log must stay discarded across a replay even though stale records
// for the same indices are still on disk, and new entries must append after it.
func TestResetSurvivesReplay(t *testing.T) {
	for _, fc := range factories() {
		t.Run(fc.name, func(t *testing.T) {
			s, reopen := fc.open(t)
			must(t, s.Append([]raft.Entry{ent(1, 1, "a"), ent(2, 1, "b"), ent(3, 1, "c"), ent(4, 1, "d")}))
			must(t, s.SaveSnapshot(raft.Snapshot{Index: 2, Term: 7})) // term mismatch: reset
			must(t, s.Append([]raft.Entry{ent(3, 7, "new")}))
			_, _, got, _ := reopen().InitialState()
			want := []raft.Entry{ent(3, 7, "new")}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %v want %v", got, want)
			}
		})
	}
}

// Scenario 8 (TESTING.md §7): crash mid-fsync leaves a torn final record.
func TestTornWriteIsTruncated(t *testing.T) {
	dir := t.TempDir()
	f, err := openFile(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	must(t, f.Append([]raft.Entry{ent(1, 1, "a"), ent(2, 1, "b")}))
	f.Close()

	seg := filepath.Join(dir, "log", "000001.log")
	whole, _ := os.ReadFile(seg)

	for _, tc := range []struct {
		name string
		mut  func([]byte) []byte
	}{
		{"half a record", func(b []byte) []byte {
			return append(append([]byte(nil), b...), frame(append([]byte{recEntry}, encodeEntry(ent(3, 1, "c"))...))[:12]...)
		}},
		{"short header", func(b []byte) []byte { return append(append([]byte(nil), b...), 0, 0, 0) }},
		{"flipped crc", func(b []byte) []byte {
			full := append(append([]byte(nil), b...), frame(append([]byte{recEntry}, encodeEntry(ent(3, 1, "c"))...))...)
			full[len(full)-1] ^= 0xff
			return full
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			must(t, os.WriteFile(seg, tc.mut(whole), 0o644))
			g, err := openFile(dir, 1<<20)
			if err != nil {
				t.Fatalf("recovery failed: %v", err)
			}
			_, _, got, _ := g.InitialState()
			if len(got) != 2 {
				t.Fatalf("want the 2 durable entries, got %v", got)
			}
			// And the log must be appendable again afterwards.
			must(t, g.Append([]raft.Entry{ent(3, 1, "c")}))
			g.Close()
			h, err := openFile(dir, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			_, _, got, _ = h.InitialState()
			if len(got) != 3 {
				t.Fatalf("after re-append got %v", got)
			}
			h.Close()
			must(t, os.WriteFile(seg, whole, 0o644))
		})
	}
}

func TestCorruptionInOldSegmentIsAnError(t *testing.T) {
	dir := t.TempDir()
	f, _ := openFile(dir, 60)
	for i := uint64(1); i <= 6; i++ {
		must(t, f.Append([]raft.Entry{ent(i, 1, "payload")}))
	}
	f.Close()
	first := filepath.Join(dir, "log", "000001.log")
	b, _ := os.ReadFile(first)
	b[len(b)-1] ^= 0xff
	must(t, os.WriteFile(first, b, 0o644))
	if _, err := openFile(dir, 60); err == nil {
		t.Fatal("corruption in a finished segment must not be silently truncated")
	}
}

func TestSnapshotCompactsSegments(t *testing.T) {
	dir := t.TempDir()
	f, _ := openFile(dir, 60)
	for i := uint64(1); i <= 10; i++ {
		must(t, f.Append([]raft.Entry{ent(i, 1, "payload")}))
	}
	before, _ := f.listSegments()
	must(t, f.SaveSnapshot(raft.Snapshot{Index: 8, Term: 1, Data: []byte("x")}))
	after, _ := f.listSegments()
	if len(after) >= len(before) {
		t.Fatalf("expected old segments removed: before %v after %v", before, after)
	}
	f.Close()
	g, err := openFile(dir, 60)
	if err != nil {
		t.Fatal(err)
	}
	_, snap, ents, _ := g.InitialState()
	if snap.Index != 8 || len(ents) != 2 || ents[0].Index != 9 {
		t.Fatalf("snap=%+v ents=%v", snap, ents)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
