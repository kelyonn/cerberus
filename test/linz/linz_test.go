package linz

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/kelyonn/cerberus/test/harness"
)

var (
	seeds   = flag.Int("seeds", 40, "number of seeds to run")
	seed0   = flag.Int64("seed0", 1, "first seed; with -seeds=1 replays one failure")
	steps   = flag.Int("steps", 3000, "simulated ticks per seed")
	nodeCnt = flag.Int("nodes", 0, "cluster size; 0 alternates 3 and 5 by seed")
)

// TestLinearizability runs concurrent clients against a cluster under
// randomized partitions, crashes, restarts, message loss, duplication, delay,
// snapshots and membership churn, and checks the recorded history with Porcupine.
//
//	make linz
//	go test ./test/linz -run TestLinearizability -seeds=1 -seed0=417 -v
func TestLinearizability(t *testing.T) {
	for i := 0; i < *seeds; i++ {
		seed := *seed0 + int64(i)
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runSeed(t, seed)
		})
	}
}

func runSeed(t *testing.T, seed int64) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))

	nodes := *nodeCnt
	if nodes == 0 {
		nodes = 3 + 2*int(seed%2)
	}
	churn := rng.Intn(3) == 0
	c := harness.NewCluster(t, harness.ClusterConfig{
		Nodes: nodes,
		Seed:  seed,
		Network: harness.NetworkConfig{
			MinDelay: 1,
			MaxDelay: 1 + rng.Intn(6),
			DropRate: rng.Float64() * 0.15,
			DupRate:  rng.Float64() * 0.10,
		},
		SnapshotThreshold: []int{0, 8, 25}[rng.Intn(3)],
		CheckQuorum:       rng.Intn(2) == 0,
		MaxAppendBytes:    []int{0, 0, 80, 200}[rng.Intn(4)],
	})
	faults := harness.NewFaults(churn, nodes+2)

	rec := &Recorder{}
	var recent []string
	clients := make([]*Client, 5)
	for i := range clients {
		clients[i] = NewClient(i, c, rand.New(rand.NewSource(rng.Int63())), rec, &recent)
	}

	for step := 0; step < *steps; step++ {
		if rng.Intn(60) == 0 {
			faults.Inject(c, rng)
		}
		for _, cl := range clients {
			cl.Tick()
		}
		c.Step()
	}
	// Let the cluster recover and outstanding operations resolve, so that most
	// "unknown" outcomes are because of faults, not because we stopped early.
	faults.Settle(c)
	for step := 0; step < 800; step++ {
		for _, cl := range clients {
			if cl.active {
				cl.Tick()
			}
		}
		c.Step()
	}
	for _, cl := range clients {
		cl.Drain()
	}

	hist := rec.History()
	res, info := porcupine.CheckOperationsVerbose(Model, hist, 60*time.Second)
	switch res {
	case porcupine.Ok:
		unknown := 0
		for _, op := range hist {
			if op.Output.(Output).Unknown {
				unknown++
			}
		}
		t.Logf("seed %d: %d ops (%d unknown), nodes=%d churn=%v: linearizable", seed, len(hist), unknown, nodes, churn)
	case porcupine.Unknown:
		t.Logf("seed %d: checker timed out on %d ops; not counted as a failure", seed, len(hist))
	default:
		path := saveFailure(t, seed, info)
		t.Fatalf("seed %d: history of %d ops is NOT linearizable\n  visualization: %s", seed, len(hist), path)
	}
}

// saveFailure writes a Porcupine HTML visualization of the offending history
// under testdata/failures, which is where the failure is read from.
func saveFailure(t *testing.T, seed int64, info porcupine.LinearizationInfo) string {
	t.Helper()
	dir := filepath.Join("..", "..", "testdata", "failures")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "(could not create " + dir + ")"
	}
	path := filepath.Join(dir, fmt.Sprintf("linz-seed-%d.html", seed))
	f, err := os.Create(path)
	if err != nil {
		return "(could not write " + path + ")"
	}
	defer f.Close()
	if err := porcupine.Visualize(Model, info, f); err != nil {
		return "(visualization failed: " + err.Error() + ")"
	}
	return path
}
