package harness

import (
	"errors"
	"fmt"
	"testing"

	"github.com/kelyonn/cerberus/internal/raft"
)

// runRead starts a read and steps until it finishes or maxSteps pass.
func runRead(t *testing.T, c *Cluster, node uint64, key string, maxSteps int) (ReadResult, bool) {
	t.Helper()
	id, err := c.StartRead(node, key)
	if err != nil {
		return ReadResult{Err: err}, true
	}
	for i := 0; i < maxSteps; i++ {
		c.Step()
		if r, ok := c.PollRead(id); ok {
			return r, true
		}
	}
	return ReadResult{}, false
}

func TestReadSeesCompletedWrite(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: seed})
			leader := c.RunUntilLeader(500)
			c.Run(40) // let the election no-op commit
			c.Propose(putCmd(1, 1, "x", "v1"))
			c.Run(30)

			res, done := runRead(t, c, leader, "x", 100)
			if !done || res.Err != nil {
				t.Fatalf("read did not complete: done=%v err=%v", done, res.Err)
			}
			if !res.Found || string(res.Value) != "v1" {
				t.Fatalf("read = %q found=%v, want v1", res.Value, res.Found)
			}
		})
	}
}

// §6.4: a fresh leader may not serve reads until it has committed an entry of
// its own term; its commitIndex could otherwise lag the cluster's.
func TestReadRefusedUntilLeaderCommitsInItsTerm(t *testing.T) {
	c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: 5})
	leader := c.RunUntilLeader(500)
	if _, err := c.StartRead(leader, "x"); !errors.Is(err, raft.ErrReadNotReady) {
		t.Fatalf("read right after election: err=%v, want ErrReadNotReady", err)
	}
	c.Run(40)
	if _, err := c.StartRead(leader, "x"); err != nil {
		t.Fatalf("read after the no-op committed: %v", err)
	}
}

func TestReadOnFollowerIsRefused(t *testing.T) {
	c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: 2})
	leader := c.RunUntilLeader(500)
	c.Run(40)
	for _, id := range c.IDs() {
		if id == leader {
			continue
		}
		var nl *raft.NotLeaderError
		if _, err := c.StartRead(id, "x"); !errors.As(err, &nl) {
			t.Fatalf("follower %d: err=%v, want NotLeaderError", id, err)
		}
	}
}

// TESTING.md §7 scenario 7: a deposed leader that has not noticed must not serve
// a stale read. This is the exact hazard ReadIndex exists for.
func TestStaleRead(t *testing.T) {
	for _, nodes := range []int{3, 5} {
		for seed := int64(1); seed <= 10; seed++ {
			t.Run(fmt.Sprintf("nodes=%d/seed=%d", nodes, seed), func(t *testing.T) {
				c := NewCluster(t, ClusterConfig{Nodes: nodes, Seed: seed})
				old := c.RunUntilLeader(500)
				c.Run(40)
				c.Propose(putCmd(1, 1, "x", "old"))
				c.Run(30)

				// Cut the leader off. It keeps believing it is leader.
				c.Isolate(old)
				c.Run(10)

				// The majority elects a new leader and commits a newer value.
				var newer uint64
				for i := 0; i < 600 && newer == 0; i++ {
					c.Step()
					for _, id := range c.IDs() {
						if id != old && c.Status(id).Role == raft.RoleLeader {
							newer = id
						}
					}
				}
				if newer == 0 {
					t.Fatal("majority never elected a new leader")
				}
				c.Run(40)
				if err := c.ProposeTo(newer, putCmd(2, 1, "x", "new")); err != nil {
					t.Fatal(err)
				}
				c.Run(60)

				if c.Status(old).Role != raft.RoleLeader {
					t.Skip("old leader already stepped down; scenario did not arise for this seed")
				}
				// The hazard: its own memory is stale.
				if v, _ := c.KV(old).Get("x"); string(v) != "old" {
					t.Fatalf("setup: old leader holds %q, expected the stale value", v)
				}

				// A ReadIndex read must NOT complete with the stale value. It
				// cannot confirm leadership with no majority reachable.
				res, done := runRead(t, c, old, "x", 300)
				if done && res.Err == nil {
					t.Fatalf("deposed leader served a read: %q (stale read, linearizability violated)", res.Value)
				}

				// After healing it learns the new term and the read is dropped
				// rather than answered.
				c.Heal()
				c.Run(200)
				if c.Status(old).Role == raft.RoleLeader {
					t.Fatal("old leader still leader after heal")
				}
			})
		}
	}
}

// Concurrent reads share heartbeat rounds rather than each costing a round.
func TestReadsAreBatched(t *testing.T) {
	apps := 0
	c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: 4, OnDeliver: func(_ uint64, m raft.Message) {
		if m.Type == raft.MsgApp {
			apps++
		}
	}})
	leader := c.RunUntilLeader(500)
	c.Run(60)
	c.Propose(putCmd(1, 1, "k", "v"))
	c.Run(30)

	base := apps
	var ids []uint64
	for i := 0; i < 20; i++ {
		id, err := c.StartRead(leader, "k")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	c.Run(30)
	for _, id := range ids {
		if r, ok := c.PollRead(id); !ok || r.Err != nil || string(r.Value) != "v" {
			t.Fatalf("read %d: %+v ok=%v", id, r, ok)
		}
	}
	// 20 unbatched reads would need 20 rounds of 2 MsgApp each = 40. One shared
	// round plus ordinary heartbeats stays well under that.
	if used := apps - base; used >= 40 {
		t.Fatalf("20 concurrent reads used %d AppendEntries; batching is not working", used)
	}
}
