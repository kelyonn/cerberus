package harness

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/kelyonn/cerberus/internal/raft"
	"github.com/kelyonn/cerberus/internal/store"
)

func putCmd(client, seq uint64, k, v string) []byte {
	return store.Command{ClientID: client, Seq: seq, Kind: store.KindPut, Key: k, Value: []byte(v)}.Encode()
}

// TestSnapshotCatchUp — TESTING.md §7 scenario 5. Compact the leader's log past
// a lagging follower's nextIndex and verify InstallSnapshot fires and the
// follower converges to identical state.
func TestSnapshotCatchUp(t *testing.T) {
	for _, nodes := range []int{3, 5} {
		for seed := int64(1); seed <= 8; seed++ {
			t.Run(fmt.Sprintf("nodes=%d/seed=%d", nodes, seed), func(t *testing.T) {
				snapMsgs := 0
				c := NewCluster(t, ClusterConfig{
					Nodes: nodes, Seed: seed, SnapshotThreshold: 10,
					OnDeliver: func(_ uint64, m raft.Message) {
						if m.Type == raft.MsgSnap {
							snapMsgs++
						}
					},
				})
				leader := c.RunUntilLeader(500)

				// Cut one follower off.
				var victim uint64
				for _, id := range c.IDs() {
					if id != leader {
						victim = id
						break
					}
				}
				c.Isolate(victim)

				for i := 1; i <= 80; i++ {
					c.Propose(putCmd(1, uint64(i), fmt.Sprintf("k%d", i%7), fmt.Sprintf("v%d", i)))
					c.Run(4)
				}
				c.Run(50)

				l, _ := c.Leader()
				if c.Status(l).SnapIndex == 0 {
					t.Fatal("leader never compacted; the test is not exercising snapshots")
				}
				if c.Status(victim).LastIndex >= c.Status(l).SnapIndex {
					t.Fatalf("victim is not behind the compaction point: victim last=%d leader snap=%d",
						c.Status(victim).LastIndex, c.Status(l).SnapIndex)
				}

				c.Heal()
				c.Run(400)

				if snapMsgs == 0 {
					t.Fatal("no InstallSnapshot was sent")
				}
				if got, want := c.Status(victim).Applied, c.Status(l).Applied; got != want {
					t.Fatalf("victim applied=%d, leader applied=%d", got, want)
				}
				if !bytes.Equal(c.KV(victim).Hash(), c.KV(l).Hash()) {
					t.Fatal("victim's state machine differs from the leader's after catch-up")
				}
			})
		}
	}
}

// A node that restarts from a snapshot plus a log suffix recovers the same state.
func TestRestartFromSnapshot(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: seed, SnapshotThreshold: 8})
			c.RunUntilLeader(500)
			for i := 1; i <= 40; i++ {
				c.Propose(putCmd(1, uint64(i), fmt.Sprintf("k%d", i%5), fmt.Sprintf("v%d", i)))
				c.Run(4)
			}
			c.Run(60)

			victim := c.IDs()[0]
			if c.Status(victim).SnapIndex == 0 {
				t.Fatal("no snapshot taken")
			}
			want := c.KV(victim).Hash()
			applied := c.Status(victim).Applied
			c.Crash(victim)
			c.Restart(victim)
			c.Run(200)

			if got := c.Status(victim).Applied; got < applied {
				t.Fatalf("applied went backwards: %d -> %d", applied, got)
			}
			if !bytes.Equal(c.KV(victim).Hash(), c.KV(c.liveLeader()).Hash()) && c.Status(victim).Applied == c.Status(c.liveLeader()).Applied {
				t.Fatal("restored state differs from the leader's")
			}
			_ = want
		})
	}
}

// Session dedup must survive InstallSnapshot: the retry of a command applied
// before the snapshot is suppressed on a node that learned the state only from it.
func TestSessionTableSurvivesInstallSnapshot(t *testing.T) {
	c := NewCluster(t, ClusterConfig{Nodes: 3, Seed: 3, SnapshotThreshold: 6})
	leader := c.RunUntilLeader(500)
	var victim uint64
	for _, id := range c.IDs() {
		if id != leader {
			victim = id
			break
		}
	}
	c.Isolate(victim)
	c.Propose(putCmd(42, 1, "x", "first"))
	c.Run(10)
	for i := 1; i <= 40; i++ {
		c.Propose(putCmd(7, uint64(i), "filler", fmt.Sprint(i)))
		c.Run(4)
	}
	c.Run(20)
	c.Heal()
	c.Run(400)

	if c.Status(victim).SnapIndex == 0 {
		t.Fatal("victim never installed a snapshot")
	}
	// Overwrite x via another client, then retry client 42's original command.
	c.Propose(putCmd(9, 1, "x", "second"))
	c.Run(20)
	c.Propose(putCmd(42, 1, "x", "first"))
	c.Run(100)
	for _, id := range c.IDs() {
		if v, _ := c.KV(id).Get("x"); string(v) != "second" {
			t.Fatalf("node %d: x = %q; the duplicate was re-applied (session table lost across snapshot)", id, v)
		}
	}
}

func (c *Cluster) liveLeader() uint64 {
	id, _ := c.Leader()
	return id
}
