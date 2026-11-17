// Package linz checks the cluster for linearizability: that every history of
// client operations, however the network and the servers misbehaved, looks as if
// each operation took effect instantaneously somewhere between its invocation
// and its response.
//
// This is layer 3 of docs/DECISIONS.md ADR-007. The Raft invariant checkers
// catch internal corruption; this catches externally visible wrongness,
// including bugs that leave every Raft invariant intact — a broken session
// table, a stale ReadIndex, a state machine that diverges.
package linz

import (
	"fmt"
	"slices"

	"github.com/anishathalye/porcupine"
)

// OpKind is a client operation.
type OpKind uint8

const (
	OpPut OpKind = iota + 1
	OpGet
	OpDelete
	OpCAS
)

func (k OpKind) String() string {
	return [...]string{"?", "Put", "Get", "Delete", "CAS"}[k]
}

// Input is an operation's arguments.
type Input struct {
	Kind       OpKind
	Key        string
	Value      string // Put, CAS: the new value
	ExpectNone bool   // CAS: succeed only if absent
	Expected   string // CAS: expected current value
}

// Output is an operation's result.
type Output struct {
	OK    bool
	Found bool
	Value string
	// Unknown: the client never learned the outcome (timed out and gave up). The
	// operation may or may not have taken effect, at any point after its
	// invocation. Keeping these in the history, rather than dropping them, is
	// what lets the checker find bugs where a "failed" write quietly applied
	// (docs/TESTING.md §5).
	Unknown bool
}

// reg is the sequential state: one key's register.
type reg struct {
	present bool
	value   string
}

// apply is the sequential specification of the KV store — what a correct
// single-threaded implementation does. It mirrors store.Store.execute.
func (r reg) apply(in Input) (next reg, out Output) {
	switch in.Kind {
	case OpPut:
		return reg{true, in.Value}, Output{OK: true}
	case OpDelete:
		return reg{}, Output{OK: true, Found: r.present}
	case OpCAS:
		match := (in.ExpectNone && !r.present) || (!in.ExpectNone && r.present && r.value == in.Expected)
		if match {
			return reg{true, in.Value}, Output{OK: true, Found: r.present}
		}
		return r, Output{OK: false, Found: r.present, Value: r.value}
	case OpGet:
		return r, Output{Found: r.present, Value: r.value}
	}
	return r, Output{}
}

// Model is the Porcupine model. Histories are partitioned by key, which makes
// checking tractable: operations on different keys cannot interact.
//
// It is a NondeterministicModel because an Unknown operation has two possible
// futures: it never happened, or it happened.
var Model = func() porcupine.Model {
	nm := porcupine.NondeterministicModel{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byKey := map[string][]porcupine.Operation{}
			for _, op := range history {
				k := op.Input.(Input).Key
				byKey[k] = append(byKey[k], op)
			}
			keys := make([]string, 0, len(byKey))
			for k := range byKey {
				keys = append(keys, k)
			}
			slices.Sort(keys) // sorted: invariant I3
			out := make([][]porcupine.Operation, 0, len(keys))
			for _, k := range keys {
				out = append(out, byKey[k])
			}
			return out
		},
		Init: func() []interface{} { return []interface{}{reg{}} },
		Step: func(state, input, output interface{}) []interface{} {
			st, in, out := state.(reg), input.(Input), output.(Output)
			next, want := st.apply(in)
			if out.Unknown {
				if in.Kind == OpGet {
					return []interface{}{st}
				}
				return []interface{}{st, next} // didn't happen, or did
			}
			if want == out {
				return []interface{}{next}
			}
			return nil
		},
		Equal: func(a, b interface{}) bool { return a.(reg) == b.(reg) },
		Hash: func(s interface{}) uint64 {
			r := s.(reg)
			h := uint64(14695981039346656037)
			for _, b := range []byte(r.value) {
				h = (h ^ uint64(b)) * 1099511628211
			}
			if r.present {
				h ^= 0x9e3779b97f4a7c15
			}
			return h
		},
		DescribeOperation: func(input, output interface{}) string {
			in, out := input.(Input), output.(Output)
			var call string
			switch in.Kind {
			case OpPut:
				call = fmt.Sprintf("Put(%s, %q)", in.Key, in.Value)
			case OpGet:
				call = fmt.Sprintf("Get(%s)", in.Key)
			case OpDelete:
				call = fmt.Sprintf("Delete(%s)", in.Key)
			case OpCAS:
				if in.ExpectNone {
					call = fmt.Sprintf("CAS(%s, absent→%q)", in.Key, in.Value)
				} else {
					call = fmt.Sprintf("CAS(%s, %q→%q)", in.Key, in.Expected, in.Value)
				}
			}
			switch {
			case out.Unknown:
				return call + " → ??? (timed out)"
			case in.Kind == OpGet && out.Found:
				return fmt.Sprintf("%s → %q", call, out.Value)
			case in.Kind == OpGet:
				return call + " → absent"
			case in.Kind == OpCAS && !out.OK:
				return fmt.Sprintf("%s → failed (current %q)", call, out.Value)
			}
			return call + " → ok"
		},
		DescribeState: func(s interface{}) string {
			r := s.(reg)
			if !r.present {
				return "absent"
			}
			return fmt.Sprintf("%q", r.value)
		},
	}
	return nm.ToModel()
}()
