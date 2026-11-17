package harness

import (
	"math/rand"
	"slices"

	"github.com/kelyonn/cerberus/internal/raft"
)

// Faults injects randomized partitions, crashes, restarts and membership churn
// into a cluster. Shared by the invariant-checking chaos suite and the
// linearizability suite so both abuse the cluster the same way.
type Faults struct {
	// Churn also adds, promotes and removes servers.
	Churn bool
	// MaxNodes caps how many servers churn may create.
	MaxNodes int

	crashed map[uint64]bool
}

func NewFaults(churn bool, maxNodes int) *Faults {
	return &Faults{Churn: churn, MaxNodes: maxNodes, crashed: make(map[uint64]bool)}
}

// Inject performs one random fault.
func (f *Faults) Inject(c *Cluster, rng *rand.Rand) {
	ids := c.IDs()
	kinds := 4
	if f.Churn {
		kinds = 7
	}
	switch rng.Intn(kinds) {
	case 0: // split the cluster
		var a, b []uint64
		for _, id := range ids {
			if rng.Intn(2) == 0 {
				a = append(a, id)
			} else {
				b = append(b, id)
			}
		}
		if len(a) > 0 && len(b) > 0 {
			c.Partition(a, b)
		}

	case 1: // heal
		c.Heal()

	case 2: // kill a node, but never so many that safety becomes vacuous
		live := 0
		for _, id := range ids {
			if !f.crashed[id] {
				live++
			}
		}
		if live > len(ids)/2+1 {
			victim := ids[rng.Intn(len(ids))]
			if !f.crashed[victim] {
				c.Crash(victim)
				f.crashed[victim] = true
			}
		}

	case 3: // bring one back
		for _, id := range ids {
			if f.crashed[id] {
				c.Restart(id)
				f.crashed[id] = false
				break
			}
		}

	case 4: // a brand-new server appears and asks to join
		if len(ids) < f.MaxNodes {
			id := c.AddNode()
			_ = c.ProposeConf(raft.ConfAddLearner, id) // may be refused; the server then just sits there
		}

	case 5: // promote any learner (the core refuses unless it has caught up)
		if l, ok := c.Leader(); ok {
			for _, lr := range c.Conf(l).Learners {
				_ = c.ProposeConf(raft.ConfPromote, lr)
			}
		}

	case 6: // remove some member, leader included
		_ = c.ProposeConf(raft.ConfRemove, ids[rng.Intn(len(ids))])
	}
}

// Settle heals the network and restarts every crashed node, leaving the cluster
// free to converge.
func (f *Faults) Settle(c *Cluster) {
	c.Heal()
	for _, id := range slices.Sorted(keysOf(f.crashed)) { // sorted: invariant I3
		if f.crashed[id] {
			c.Restart(id)
			f.crashed[id] = false
		}
	}
}

func keysOf(m map[uint64]bool) func(yield func(uint64) bool) {
	return func(yield func(uint64) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}
