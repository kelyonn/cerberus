package harness

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/kelyonn/cerberus/internal/raft"
)

// waitFor steps until cond holds or fails the test after max steps.
func waitFor(t *testing.T, c *Cluster, max int, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < max; i++ {
		if cond() {
			return
		}
		c.Step()
	}
	t.Fatalf("seed %d: timed out waiting for %s%s", c.cfg.Seed, what, c.dump())
}

// stableLeader runs until a leader exists and has committed in its own term.
func stableLeader(t *testing.T, c *Cluster) uint64 {
	t.Helper()
	l := c.RunUntilLeader(800)
	waitFor(t, c, 200, "leader to commit in its term", func() bool {
		id, ok := c.Leader()
		if !ok {
			return false
		}
		st := c.Status(id)
		return st.Commit > 0 && func() bool { term, _ := c.nodes[id].TermAt(st.Commit); return term == st.Term }()
	})
	l, _ = c.Leader()
	return l
}

func voters(c *Cluster, id uint64) []uint64 { return c.Conf(id).Voters }

// addVoter runs the full two-step join: learner first, promote once caught up.
func addVoter(t *testing.T, c *Cluster) uint64 {
	t.Helper()
	id := c.AddNode()
	waitFor(t, c, 300, "AddLearner accepted", func() bool {
		err := c.ProposeConf(raft.ConfAddLearner, id)
		if err == nil {
			return true
		}
		if errors.Is(err, raft.ErrConfChangePending) || errors.Is(err, raft.ErrConfNotReady) || c.Leader0() == 0 {
			return false
		}
		t.Fatalf("AddLearner: %v", err)
		return false
	})
	waitFor(t, c, 600, "learner to catch up", func() bool {
		l, ok := c.Leader()
		return ok && c.Match(id) >= c.Status(l).Commit && c.Status(l).Commit > 0
	})
	waitFor(t, c, 300, "Promote accepted", func() bool {
		err := c.ProposeConf(raft.ConfPromote, id)
		if err == nil {
			return true
		}
		if errors.Is(err, raft.ErrConfChangePending) || errors.Is(err, raft.ErrConfNotReady) || errors.Is(err, raft.ErrBadConfChange) {
			return false
		}
		t.Fatalf("Promote: %v", err)
		return false
	})
	return id
}

func (c *Cluster) Leader0() uint64 { id, _ := c.Leader(); return id }

func TestAddServerAsLearnerThenVoter(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: seed})
			stableLeader(t, c)
			for i := 1; i <= 5; i++ {
				c.Propose(putCmd(1, uint64(i), "k", fmt.Sprint(i)))
				c.Run(5)
			}
			id := addVoter(t, c)
			waitFor(t, c, 400, "everyone to see 4 voters", func() bool {
				for _, n := range c.IDs() {
					if len(voters(c, n)) != 4 {
						return false
					}
				}
				return true
			})
			c.Run(100)

			// The newcomer replicated everything and votes now.
			if v, _ := c.KV(id).Get("k"); string(v) != "5" {
				t.Fatalf("new node's state: k=%q, want 5", v)
			}
			c.Propose(putCmd(1, 6, "k", "6"))
			waitFor(t, c, 100, "write to commit on the new node", func() bool {
				v, _ := c.KV(id).Get("k")
				return string(v) == "6"
			})
		})
	}
}

// A learner is replicated to but never counted: it must not help commit and must
// not start elections, however long it is silent.
func TestLearnerDoesNotVoteOrCampaign(t *testing.T) {
	c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: 3})
	leader := stableLeader(t, c)
	id := c.AddNode()
	waitFor(t, c, 200, "AddLearner", func() bool { return c.ProposeConf(raft.ConfAddLearner, id) == nil })
	c.Run(300)

	if len(voters(c, leader)) != 3 || !slices.Contains(c.Conf(leader).Learners, id) {
		t.Fatalf("conf = %+v", c.Conf(leader))
	}
	if c.Status(id).Role != raft.RoleFollower {
		t.Fatalf("learner role = %v", c.Status(id).Role)
	}
	if c.Status(id).Term != c.Status(leader).Term {
		t.Fatalf("learner term %d != leader term %d: it campaigned", c.Status(id).Term, c.Status(leader).Term)
	}

	// Cut the two other voters off from the leader: the learner alone must not
	// let the leader commit.
	var others []uint64
	for _, n := range c.IDs() {
		if n != leader && n != id {
			others = append(others, n)
		}
	}
	c.Partition([]uint64{leader, id}, others)
	before := c.Status(leader).Commit
	_ = c.ProposeTo(leader, putCmd(1, 1, "x", "y"))
	c.Run(20) // less than checkQuorum would matter; CheckQuorum is off
	if c.Status(leader).Commit != before {
		t.Fatalf("a learner counted toward the commit quorum (commit %d -> %d)", before, c.Status(leader).Commit)
	}
}

func TestConfChangeRules(t *testing.T) {
	c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: 7})
	leader := c.RunUntilLeader(500)

	// Thesis §4.1: not before the leader has committed in its own term.
	id := c.AddNode()
	if err := c.ProposeConf(raft.ConfAddLearner, id); !errors.Is(err, raft.ErrConfNotReady) {
		t.Fatalf("conf change before first commit: %v, want ErrConfNotReady", err)
	}
	stableLeader(t, c)

	if err := c.ProposeConf(raft.ConfPromote, id); !errors.Is(err, raft.ErrBadConfChange) {
		t.Fatalf("promoting a non-member: %v", err)
	}
	if err := c.ProposeConf(raft.ConfAddLearner, leader); !errors.Is(err, raft.ErrBadConfChange) {
		t.Fatalf("adding an existing voter: %v", err)
	}
	if err := c.ProposeConf(raft.ConfAddLearner, id); err != nil {
		t.Fatal(err)
	}
	// One change in flight at a time (§8).
	id2 := c.AddNode()
	if err := c.ProposeConf(raft.ConfAddLearner, id2); !errors.Is(err, raft.ErrConfChangePending) {
		t.Fatalf("second change while first uncommitted: %v, want ErrConfChangePending", err)
	}
}

func TestRemoveFollower(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Nodes: 5, Seed: seed})
			leader := stableLeader(t, c)
			var victim uint64
			for _, id := range c.IDs() {
				if id != leader {
					victim = id
					break
				}
			}
			waitFor(t, c, 200, "RemoveServer accepted", func() bool { return c.ProposeConf(raft.ConfRemove, victim) == nil })
			waitFor(t, c, 300, "leader to see 4 voters", func() bool { return len(voters(c, leader)) == 4 })
			c.Crash(victim)
			// 4 voters, quorum 3: still makes progress with one more failure.
			var another uint64
			for _, id := range c.IDs() {
				if id != leader && id != victim {
					another = id
					break
				}
			}
			c.Crash(another)
			c.Run(20)
			c.Propose(putCmd(1, 1, "a", "b"))
			waitFor(t, c, 200, "commit with 3 of 4 voters", func() bool {
				v, _ := c.KV(leader).Get("a")
				return string(v) == "b"
			})
		})
	}
}

// §8: a leader that removes itself keeps leading until the removal commits and
// then steps down; the rest elect a new leader and carry on.
func TestRemoveLeaderStepsDown(t *testing.T) {
	for seed := int64(1); seed <= 15; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: seed})
			leader := stableLeader(t, c)
			c.Propose(putCmd(1, 1, "k", "before"))
			c.Run(20)

			if err := c.ProposeConf(raft.ConfRemove, leader); err != nil {
				t.Fatal(err)
			}
			waitFor(t, c, 300, "old leader to step down", func() bool {
				return c.Status(leader).Role != raft.RoleLeader
			})
			// The removed node must not have been counted in its own quorum, and
			// the others must get a new leader without it.
			waitFor(t, c, 800, "a new leader among the remaining", func() bool {
				l, ok := c.Leader()
				return ok && l != leader
			})
			newLeader, _ := c.Leader()
			c.Run(60)
			if got := len(voters(c, newLeader)); got != 2 {
				t.Fatalf("voters = %v", voters(c, newLeader))
			}
			c.Propose(putCmd(1, 2, "k", "after"))
			waitFor(t, c, 200, "write on the shrunken cluster", func() bool {
				v, _ := c.KV(newLeader).Get("k")
				return string(v) == "after"
			})
			// The removed leader never campaigns again.
			c.Run(500)
			if c.Status(leader).Role == raft.RoleLeader {
				t.Fatal("removed node became leader again")
			}
		})
	}
}

// §6, disruptive servers: a server that was removed without hearing about it
// keeps timing out with an ever-higher term. It must not be able to depose the
// leader or move anyone's term.
func TestRemovedServerCannotDisruptCluster(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Nodes: 5, Seed: seed, CheckQuorum: true})
			leader := stableLeader(t, c)
			var victim uint64
			for _, id := range c.IDs() {
				if id != leader {
					victim = id
					break
				}
			}
			c.Isolate(victim) // it will never hear the removal
			waitFor(t, c, 300, "remove accepted", func() bool { return c.ProposeConf(raft.ConfRemove, victim) == nil })
			waitFor(t, c, 300, "leader to adopt 4 voters", func() bool { return len(voters(c, leader)) == 4 })
			c.Run(60)

			term := c.Status(leader).Term
			c.Heal()
			c.Run(800)

			if got, ok := c.Leader(); !ok || got != leader {
				t.Fatalf("leadership changed: was %d, now %d (ok=%v)", leader, got, ok)
			}
			if c.Status(leader).Term != term {
				t.Fatalf("the removed server inflated the cluster's term: %d -> %d", term, c.Status(leader).Term)
			}
			if c.Status(victim).Term <= term {
				t.Log("note: removed server did not get far ahead; test is weaker for this seed")
			}
		})
	}
}

func TestJoinerCatchesUpFromSnapshot(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: seed, SnapshotThreshold: 8})
			stableLeader(t, c)
			for i := 1; i <= 60; i++ {
				c.Propose(putCmd(1, uint64(i), fmt.Sprintf("k%d", i%4), fmt.Sprint(i)))
				c.Run(4)
			}
			l, _ := c.Leader()
			if c.Status(l).SnapIndex == 0 {
				t.Fatal("leader did not compact")
			}
			id := addVoter(t, c)
			waitFor(t, c, 600, "joiner to hold 4 voters and converge", func() bool {
				return len(voters(c, id)) == 4 && c.Status(id).Applied == c.Status(l).Applied
			})
			if string(c.KV(id).Hash()) != string(c.KV(l).Hash()) {
				t.Fatal("joiner state differs from leader")
			}
		})
	}
}

// TESTING.md §7 scenario 10: add and remove servers while writes are in flight.
func TestMembershipUnderLoad(t *testing.T) {
	for seed := int64(1); seed <= 12; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{
				Nodes: 3, Seed: seed, SnapshotThreshold: 15, CheckQuorum: true,
				Network: NetworkConfig{MinDelay: 1, MaxDelay: 3, DropRate: 0.03, DupRate: 0.03},
			})
			stableLeader(t, c)

			seq := uint64(0)
			load := func(ticks int) {
				for i := 0; i < ticks; i++ {
					if i%3 == 0 {
						if _, ok := c.Leader(); ok {
							seq++
							c.Propose(putCmd(1, seq, fmt.Sprintf("k%d", seq%5), fmt.Sprint(seq)))
						}
					}
					c.Step()
				}
			}

			load(60)
			newID := c.AddNode()
			add := func(op raft.ConfOp, id uint64) {
				for i := 0; i < 600; i++ {
					err := c.ProposeConf(op, id)
					if err == nil {
						return
					}
					load(3)
				}
				t.Fatalf("conf change %s %d never accepted", op, id)
			}
			add(raft.ConfAddLearner, newID)
			load(120)
			add(raft.ConfPromote, newID)
			load(120)

			// Remove an original member, possibly the leader.
			add(raft.ConfRemove, 1)
			load(200)

			// Settle, then every remaining member must agree.
			c.Run(400)
			l, ok := c.Leader()
			if !ok {
				t.Fatalf("no leader after membership churn%s", c.dump())
			}
			conf := c.Conf(l)
			if slices.Contains(conf.Voters, 1) || !slices.Contains(conf.Voters, newID) {
				t.Fatalf("final conf = %+v", conf)
			}
			for _, v := range conf.Voters {
				if c.Status(v).Applied != c.Status(l).Applied {
					t.Fatalf("voter %d applied %d, leader %d", v, c.Status(v).Applied, c.Status(l).Applied)
				}
				if string(c.KV(v).Hash()) != string(c.KV(l).Hash()) {
					t.Fatalf("voter %d state differs from leader", v)
				}
			}
			// Writes made after the dust settled still commit.
			seq++
			c.Propose(putCmd(1, seq, "final", "ok"))
			c.Run(60)
			for _, v := range conf.Voters {
				if got, _ := c.KV(v).Get("final"); string(got) != "ok" {
					t.Fatalf("voter %d missing the final write", v)
				}
			}
		})
	}
}
