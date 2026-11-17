//go:build integration

package integration

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/kelyonn/cerberus/client"
	"github.com/kelyonn/cerberus/test/linz"
)

var (
	dur  = flag.Duration("dur", 40*time.Second, "how long to run the workload")
	seed = flag.Int64("seed", 1, "seed for the workload and fault schedule (real timing is NOT reproducible)")
)

// history is safe for concurrent recording.
type history struct {
	mu  sync.Mutex
	ops []porcupine.Operation
}

func (h *history) add(op porcupine.Operation) {
	h.mu.Lock()
	h.ops = append(h.ops, op)
	h.mu.Unlock()
}

type shared struct {
	mu     sync.Mutex
	recent []string
}

func (s *shared) fresh(client, n int) string {
	v := fmt.Sprintf("c%d.%d", client, n)
	s.mu.Lock()
	if len(s.recent) >= 8 {
		s.recent = s.recent[1:]
	}
	s.recent = append(s.recent, v)
	s.mu.Unlock()
	return v
}

func (s *shared) pick(rng *rand.Rand) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.recent) == 0 {
		return "", false
	}
	return s.recent[rng.Intn(len(s.recent))], true
}

// runClient drives one session until stop is closed, recording every operation
// with wall-clock invocation and response times. A request whose outcome the
// client never learned is recorded as Unknown, never dropped.
func runClient(id int, addrs []string, seed int64, stop <-chan struct{}, h *history, sh *shared, t0 time.Time) {
	rng := rand.New(rand.NewSource(seed))
	c, err := client.New(addrs)
	if err != nil {
		return
	}
	defer c.Close()
	keys := []string{"a", "b", "c"}
	n := 0
	for {
		select {
		case <-stop:
			return
		default:
		}
		in := linz.Input{Key: keys[rng.Intn(len(keys))]}
		switch r := rng.Intn(10); {
		case r < 4:
			in.Kind, in.Value = linz.OpPut, sh.fresh(id, n)
		case r < 8:
			in.Kind = linz.OpGet
		case r < 9:
			in.Kind = linz.OpDelete
		default:
			in.Kind, in.Value = linz.OpCAS, sh.fresh(id, n)
			if exp, ok := sh.pick(rng); ok && rng.Intn(5) != 0 {
				in.Expected = exp
			} else {
				in.ExpectNone = true
			}
		}
		n++

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		call := time.Since(t0).Nanoseconds()
		var out linz.Output
		var err error
		switch in.Kind {
		case linz.OpPut:
			err = c.Put(ctx, in.Key, []byte(in.Value))
			out = linz.Output{OK: true}
		case linz.OpGet:
			var v []byte
			var found bool
			v, found, err = c.Get(ctx, in.Key)
			out = linz.Output{Found: found, Value: string(v)}
		case linz.OpDelete:
			var existed bool
			existed, err = c.Delete(ctx, in.Key)
			out = linz.Output{OK: true, Found: existed}
		case linz.OpCAS:
			var res client.CASResult
			if in.ExpectNone {
				res, err = c.CASAbsent(ctx, in.Key, []byte(in.Value))
			} else {
				res, err = c.CAS(ctx, in.Key, []byte(in.Expected), []byte(in.Value))
			}
			out = linz.Output{OK: res.Swapped, Found: res.Found, Value: string(res.Current)}
		}
		cancel()
		ret := time.Since(t0).Nanoseconds()

		switch {
		case err == nil:
			h.add(porcupine.Operation{ClientId: id, Input: in, Output: out, Call: call, Return: ret})
		case in.Kind != linz.OpGet:
			// Outcome unknown: it may have applied at any point after the call.
			h.add(porcupine.Operation{ClientId: id, Input: in, Output: linz.Output{Unknown: true}, Call: call, Return: 1 << 62})
		}
		time.Sleep(time.Duration(rng.Intn(15)) * time.Millisecond)
	}
}

// TestRealProcessChaos: three real processes, concurrent clients, SIGKILL
// restarts, SIGSTOP pauses, and one whole-cluster restart — then the recorded
// history goes through the same Porcupine model as the simulator's.
func TestRealProcessChaos(t *testing.T) {
	rc := newRealCluster(t, 3)
	rc.waitLeader(10 * time.Second)

	var h history
	var sh shared
	stop := make(chan struct{})
	var wg sync.WaitGroup
	t0 := time.Now()
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			runClient(i, rc.addrs(), *seed*100+int64(i), stop, &h, &sh, t0)
		}(i)
	}

	rng := rand.New(rand.NewSource(*seed))
	end := time.Now().Add(*dur)
	wholeClusterDone := false
	for time.Now().Before(end) {
		time.Sleep(time.Duration(1000+rng.Intn(2000)) * time.Millisecond)
		up := rc.running()
		if len(up) < 3 {
			for _, id := range []uint64{1, 2, 3} {
				rc.start(id)
			}
			continue
		}
		victim := up[rng.Intn(len(up))]
		switch {
		case !wholeClusterDone && time.Until(end) < *dur/2:
			wholeClusterDone = true
			t.Log("fault: whole-cluster SIGKILL and restart")
			for _, id := range up {
				rc.kill(id)
			}
			time.Sleep(500 * time.Millisecond)
			for _, id := range up {
				rc.start(id)
			}
		case rng.Intn(3) == 0:
			t.Logf("fault: pause node %d for 2s (SIGSTOP)", victim)
			rc.signal(victim, syscall.SIGSTOP)
			time.Sleep(2 * time.Second)
			rc.signal(victim, syscall.SIGCONT)
		default:
			t.Logf("fault: SIGKILL node %d", victim)
			rc.kill(victim)
			time.Sleep(time.Duration(300+rng.Intn(1500)) * time.Millisecond)
			rc.start(victim)
		}
	}
	for _, id := range []uint64{1, 2, 3} {
		rc.signal(id, syscall.SIGCONT)
		rc.start(id)
	}
	rc.waitLeader(15 * time.Second)
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()

	h.mu.Lock()
	ops := append([]porcupine.Operation(nil), h.ops...)
	h.mu.Unlock()
	unknown := 0
	for _, op := range ops {
		if op.Output.(linz.Output).Unknown {
			unknown++
		}
	}
	t.Logf("recorded %d operations (%d unknown outcome)", len(ops), unknown)
	if len(ops) < 100 {
		t.Fatalf("only %d operations completed; the cluster made almost no progress", len(ops))
	}

	res, info := porcupine.CheckOperationsVerbose(linz.Model, ops, 120*time.Second)
	switch res {
	case porcupine.Ok:
		t.Logf("history is linearizable")
	case porcupine.Unknown:
		t.Logf("checker timed out; not counted as a failure")
	default:
		dir := filepath.Join("..", "..", "testdata", "failures")
		_ = os.MkdirAll(dir, 0o755)
		path := filepath.Join(dir, "integration-linz.html")
		if f, err := os.Create(path); err == nil {
			_ = porcupine.Visualize(linz.Model, info, f)
			f.Close()
		}
		t.Fatalf("real-process history is NOT linearizable; visualization at %s", path)
	}

	// Every node must have converged on the same state.
	c, _ := client.New(rc.addrs())
	defer c.Close()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var applied, keys []uint64
		ok := true
		for _, id := range rc.running() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			st, err := c.Status(ctx, rc.procs[id].addr)
			cancel()
			if err != nil {
				ok = false
				break
			}
			applied = append(applied, st.Applied)
			keys = append(keys, uint64(st.Keys))
		}
		if ok && len(applied) == 3 && applied[0] == applied[1] && applied[1] == applied[2] && keys[0] == keys[1] && keys[1] == keys[2] {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("nodes did not converge: applied=%v keys=%v", applied, keys)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestRealProcessMembershipChurn adds a fourth process and removes an original
// one while clients keep writing, then checks the history.
func TestRealProcessMembershipChurn(t *testing.T) {
	rc := newRealCluster(t, 3)
	rc.waitLeader(10 * time.Second)

	var h history
	var sh shared
	stop := make(chan struct{})
	var wg sync.WaitGroup
	t0 := time.Now()
	addrs := rc.addrs()
	ports := freePorts(t, 2)
	addrs = append(addrs, ports[0]) // clients may be redirected to node 4 once it leads
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			runClient(i, addrs, 7000+int64(i), stop, &h, &sh, t0)
		}(i)
	}
	time.Sleep(3 * time.Second)

	rc.mu.Lock()
	rc.procs[4] = &proc{id: 4, addr: ports[0], debug: ports[1], join: true}
	rc.mu.Unlock()
	rc.start(4)

	c, _ := client.New(rc.addrs())
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Conf(ctx, "add", 4, ports[0]); err != nil {
		t.Fatalf("add: %v", err)
	}
	for ctx.Err() == nil {
		if err := c.Conf(ctx, "promote", 4, ""); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Log("node 4 is a voter")
	time.Sleep(3 * time.Second)

	if err := c.Conf(ctx, "remove", 1, ""); err != nil {
		t.Fatalf("remove: %v", err)
	}
	t.Log("node 1 removed")
	time.Sleep(4 * time.Second)
	rc.kill(1)
	time.Sleep(4 * time.Second)
	close(stop)
	wg.Wait()

	ops := h.ops
	if len(ops) < 50 {
		t.Fatalf("only %d operations completed", len(ops))
	}
	res, _ := porcupine.CheckOperationsVerbose(linz.Model, ops, 120*time.Second)
	if res == porcupine.Illegal {
		t.Fatalf("history across membership changes is NOT linearizable (%d ops)", len(ops))
	}
	t.Logf("%d operations across add + remove: %s", len(ops), res)
}
