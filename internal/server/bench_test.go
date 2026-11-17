package server

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/kelyonn/cerberus/client"
)

// Benchmarks against docs/PRD.md §6. They run real servers with real fsync, so
// the numbers are what a laptop-local 3-node cluster actually does.
//
//	make bench
//
// Targets: ≥5k writes/s, read p99 <10ms, election <1s, snapshot recovery <5s.

func benchCluster(b *testing.B, snapshotThreshold int) *testCluster {
	b.Helper()
	tc := &testCluster{dir: b.TempDir(), addrs: map[uint64]string{}, servers: map[uint64]*Server{}, thresh: snapshotThreshold}
	for i, a := range freeAddrsB(b, 3) {
		tc.addrs[uint64(i+1)] = a
	}
	for id := range tc.addrs {
		tc.startB(b, id)
	}
	b.Cleanup(func() {
		for _, s := range tc.servers {
			_ = s.Stop()
		}
	})
	return tc
}

func waitLeaderB(b *testing.B, tc *testCluster) {
	b.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := tc.leader(); ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.Fatal("no leader")
}

// BenchmarkWriteThroughput: PRD §6, ≥5k ops/sec on 3 nodes locally.
func BenchmarkWriteThroughput(b *testing.B) {
	for _, workers := range []int{32, 128, 512} {
		b.Run(fmt.Sprintf("clients=%d", workers), func(b *testing.B) { writeThroughput(b, workers) })
	}
}

func writeThroughput(b *testing.B, workers int) {
	tc := benchCluster(b, 0)
	waitLeaderB(b, tc)

	clients := make([]*client.Client, workers)
	for i := range clients {
		c, err := client.New(tc.clientAddrs())
		if err != nil {
			b.Fatal(err)
		}
		defer c.Close()
		clients[i] = c
	}
	val := []byte("0123456789abcdef0123456789abcdef") // a small, realistic value
	ctx := context.Background()
	if err := clients[0].Put(ctx, "warm", val); err != nil {
		b.Fatal(err)
	}

	var wg sync.WaitGroup
	next := make(chan int, b.N)
	for i := 0; i < b.N; i++ {
		next <- i
	}
	close(next)
	b.ResetTimer()
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(c *client.Client) {
			defer wg.Done()
			for i := range next {
				if err := c.Put(ctx, fmt.Sprintf("k%d", i%1000), val); err != nil {
					b.Error(err)
					return
				}
			}
		}(clients[w])
	}
	wg.Wait()
	b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "writes/s")
}

// BenchmarkReadLatency: PRD §6, p99 < 10 ms via ReadIndex.
func BenchmarkReadLatency(b *testing.B) {
	tc := benchCluster(b, 0)
	waitLeaderB(b, tc)
	ctx := context.Background()
	setup, _ := client.New(tc.clientAddrs())
	defer setup.Close()
	for i := 0; i < 100; i++ {
		if err := setup.Put(ctx, fmt.Sprintf("k%d", i), []byte("v")); err != nil {
			b.Fatal(err)
		}
	}

	const workers = 8
	var mu sync.Mutex
	var lat []time.Duration
	var wg sync.WaitGroup
	next := make(chan int, b.N)
	for i := 0; i < b.N; i++ {
		next <- i
	}
	close(next)
	b.ResetTimer()
	for w := 0; w < workers; w++ {
		c, _ := client.New(tc.clientAddrs())
		defer c.Close()
		wg.Add(1)
		go func() {
			defer wg.Done()
			var mine []time.Duration
			for i := range next {
				t0 := time.Now()
				if _, _, err := c.Get(ctx, fmt.Sprintf("k%d", i%100)); err != nil {
					b.Error(err)
					return
				}
				mine = append(mine, time.Since(t0))
			}
			mu.Lock()
			lat = append(lat, mine...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	b.StopTimer()
	slices.Sort(lat)
	if len(lat) > 0 {
		b.ReportMetric(float64(lat[len(lat)*50/100].Microseconds())/1000, "p50-ms")
		b.ReportMetric(float64(lat[len(lat)*99/100].Microseconds())/1000, "p99-ms")
	}
}

// BenchmarkLeaderFailover: PRD §6, a new leader serving writes < 1 s after the
// old one dies.
func BenchmarkLeaderFailover(b *testing.B) {
	var total, worst time.Duration
	for i := 0; i < b.N; i++ {
		tc := benchCluster(b, 0)
		waitLeaderB(b, tc)
		c, _ := client.New(tc.clientAddrs())
		ctx := context.Background()
		if err := c.Put(ctx, "k", []byte("v")); err != nil {
			b.Fatal(err)
		}
		lid, _ := tc.leader()
		b.StopTimer()
		time.Sleep(300 * time.Millisecond) // let heartbeats settle
		b.StartTimer()

		t0 := time.Now()
		_ = tc.servers[lid].Stop()
		delete(tc.servers, lid)
		// Time until a write is committed by the new leader.
		var err error
		for {
			cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			err = c.Put(cctx, "k2", []byte("v"))
			cancel()
			if err == nil || time.Since(t0) > 10*time.Second {
				break
			}
		}
		if err != nil {
			b.Fatal(err)
		}
		d := time.Since(t0)
		total += d
		worst = max(worst, d)
		c.Close()
		for _, s := range tc.servers {
			_ = s.Stop()
		}
	}
	b.ReportMetric(float64(total.Milliseconds())/float64(b.N), "avg-ms")
	b.ReportMetric(float64(worst.Milliseconds()), "worst-ms")
}

// BenchmarkSnapshotRecovery: PRD §6, a node restarting with a snapshot is
// serving again in < 5 s.
func BenchmarkSnapshotRecovery(b *testing.B) {
	tc := benchCluster(b, 2000)
	waitLeaderB(b, tc)
	ctx := context.Background()
	c, _ := client.New(tc.clientAddrs())
	defer c.Close()
	val := make([]byte, 100)

	var wg sync.WaitGroup
	for w := 0; w < 64; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cl, _ := client.New(tc.clientAddrs())
			defer cl.Close()
			for i := 0; i < 400; i++ {
				_ = cl.Put(ctx, fmt.Sprintf("w%d-%d", w, i%200), val)
			}
		}(w)
	}
	wg.Wait()

	victim := uint64(1)
	if lid, _ := tc.leader(); lid == 1 {
		victim = 2
	}
	var total time.Duration
	for i := 0; i < b.N; i++ {
		_ = tc.servers[victim].Stop()
		delete(tc.servers, victim)
		t0 := time.Now()
		tc.startB(b, victim)
		for {
			lid, _ := tc.leader()
			ls, _, _ := tc.servers[lid].Status()
			vs, _, keys := tc.servers[victim].Status()
			if keys > 0 && vs.Applied >= ls.Commit {
				break
			}
			if time.Since(t0) > 30*time.Second {
				b.Fatalf("node %d did not recover in 30s", victim)
			}
			time.Sleep(5 * time.Millisecond)
		}
		total += time.Since(t0)
	}
	b.ReportMetric(float64(total.Milliseconds())/float64(b.N), "recover-ms")
}
