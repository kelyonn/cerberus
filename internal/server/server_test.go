package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/kelyonn/cerberus/client"
	"github.com/kelyonn/cerberus/internal/api"
)

// These tests run real servers on localhost: real gRPC, real files, real fsync,
// real timers. They are slow and a little nondeterministic by nature; the
// deterministic simulator proves the algorithm, these prove the plumbing
// (TESTING.md §6, the last tier).

func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	var out []string
	var ls []net.Listener
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}

type testCluster struct {
	t       *testing.T
	dir     string
	addrs   map[uint64]string
	servers map[uint64]*Server
	thresh  int
}

func newCluster(t *testing.T, n int, snapshotThreshold int) *testCluster {
	t.Helper()
	tc := &testCluster{t: t, dir: t.TempDir(), addrs: map[uint64]string{}, servers: map[uint64]*Server{}, thresh: snapshotThreshold}
	for i, a := range freeAddrs(t, n) {
		tc.addrs[uint64(i+1)] = a
	}
	for id := range tc.addrs {
		tc.start(id, false)
	}
	t.Cleanup(func() {
		for _, s := range tc.servers {
			_ = s.Stop()
		}
	})
	return tc
}

func (tc *testCluster) start(id uint64, join bool) {
	tc.t.Helper()
	peers := map[uint64]string{}
	for k, v := range tc.addrs {
		peers[k] = v
	}
	s, err := New(Config{
		ID: id, Addr: tc.addrs[id], Peers: peers, Join: join, DataDir: tc.dir,
		SnapshotThreshold: tc.thresh, Seed: int64(id) * 101,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		tc.t.Fatalf("starting node %d: %v", id, err)
	}
	if err := s.Start(); err != nil {
		tc.t.Fatalf("starting node %d: %v", id, err)
	}
	tc.servers[id] = s
}

func (tc *testCluster) stop(id uint64) {
	tc.t.Helper()
	if err := tc.servers[id].Stop(); err != nil {
		tc.t.Fatalf("stopping node %d: %v", id, err)
	}
	delete(tc.servers, id)
}

func (tc *testCluster) clientAddrs() []string {
	var out []string
	for id := uint64(1); id <= uint64(len(tc.addrs)); id++ {
		if _, ok := tc.servers[id]; ok {
			out = append(out, tc.addrs[id])
		}
	}
	return out
}

func (tc *testCluster) leader() (uint64, bool) {
	for id, s := range tc.servers {
		if st, _, _ := s.Status(); st.Role.String() == "leader" {
			return id, true
		}
	}
	return 0, false
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

func TestPutGetDeleteCASOverRealNetwork(t *testing.T) {
	tc := newCluster(t, 3, 0)
	c, err := client.New(tc.clientAddrs())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cx := ctx(t)

	if err := c.Put(cx, "greeting", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if v, found, err := c.Get(cx, "greeting"); err != nil || !found || string(v) != "hello" {
		t.Fatalf("get = %q found=%v err=%v", v, found, err)
	}
	if r, err := c.CAS(cx, "greeting", []byte("nope"), []byte("x")); err != nil || r.Swapped || !r.Found || string(r.Current) != "hello" {
		t.Fatalf("failing CAS = %+v err:%v", r, err)
	}
	if r, err := c.CAS(cx, "greeting", []byte("hello"), []byte("world")); err != nil || !r.Swapped {
		t.Fatalf("CAS: %+v err=%v", r, err)
	}
	if r, err := c.CASAbsent(cx, "fresh", []byte("1")); err != nil || !r.Swapped {
		t.Fatalf("CASAbsent: %+v err=%v", r, err)
	}
	if existed, err := c.Delete(cx, "greeting"); err != nil || !existed {
		t.Fatalf("delete: existed=%v err=%v", existed, err)
	}
	if _, found, _ := c.Get(cx, "greeting"); found {
		t.Fatal("key still present after delete")
	}
}

// PRD §4.2 end to end: a retried request carrying the same (client, seq) must
// have exactly one effect.
func TestRetriedRequestIsAppliedOnce(t *testing.T) {
	tc := newCluster(t, 3, 0)
	c, _ := client.New(tc.clientAddrs())
	defer c.Close()
	cx := ctx(t)
	if err := c.Put(cx, "warmup", []byte("1")); err != nil {
		t.Fatal(err)
	}
	lid, _ := tc.leader()
	lc, _ := client.New([]string{tc.addrs[lid]})
	defer lc.Close()

	// Speak the raw protocol so we can resend the same request ourselves.
	s := tc.servers[lid]
	req := &api.WriteReq{ClientID: 99, Seq: 1, Kind: "put", Key: "k", Value: []byte("first")}
	r1 := s.handleWrite(cx, req).(*api.WriteResp)
	if r1.Code != api.CodeOK {
		t.Fatalf("first: %+v", r1)
	}
	if err := c.Put(cx, "k", []byte("second")); err != nil { // someone else overwrites
		t.Fatal(err)
	}
	r2 := s.handleWrite(cx, req).(*api.WriteResp) // the retry arrives late
	if r2.Code != api.CodeOK || !r2.OK {
		t.Fatalf("retry: %+v", r2)
	}
	if v, _, _ := c.Get(cx, "k"); string(v) != "second" {
		t.Fatalf("retry was applied again: k = %q", v)
	}
}

func TestSurvivesLeaderKillAndRestart(t *testing.T) {
	tc := newCluster(t, 3, 0)
	c, _ := client.New(tc.clientAddrs())
	defer c.Close()
	cx := ctx(t)
	for i := 0; i < 20; i++ {
		if err := c.Put(cx, fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}

	lid, ok := tc.leader()
	if !ok {
		t.Fatal("no leader")
	}
	tc.stop(lid)

	// The remaining two elect a leader and keep serving.
	for i := 20; i < 30; i++ {
		if err := c.Put(cx, fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("write after killing the leader: %v", err)
		}
	}

	// The old leader comes back from disk and catches up.
	tc.start(lid, false)
	deadline := time.Now().Add(15 * time.Second)
	for {
		st, _, keys := tc.servers[lid].Status()
		if keys == 30 && st.Applied == st.Commit {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node did not catch up: keys=%d applied=%d commit=%d", keys, st.Applied, st.Commit)
		}
		time.Sleep(50 * time.Millisecond)
	}
	for i := 0; i < 30; i++ {
		v, found, err := c.Get(cx, fmt.Sprintf("k%d", i))
		if err != nil || !found || string(v) != fmt.Sprint(i) {
			t.Fatalf("k%d = %q found=%v err=%v", i, v, found, err)
		}
	}
}

func TestWholeClusterRestartKeepsData(t *testing.T) {
	tc := newCluster(t, 3, 5) // tiny threshold: snapshots + log suffix on disk
	c, _ := client.New(tc.clientAddrs())
	cx := ctx(t)
	for i := 0; i < 40; i++ {
		if err := c.Put(cx, fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	c.Close()
	snaps := int64(0)
	for _, s := range tc.servers {
		snaps += s.Counters()["snapshots_taken"]
	}
	if snaps == 0 {
		t.Fatal("no snapshots were taken; the test would not exercise recovery from one")
	}

	for id := range tc.servers {
		tc.stop(id)
	}
	for id := range tc.addrs {
		tc.start(id, false)
	}
	c2, _ := client.New(tc.clientAddrs())
	defer c2.Close()
	cx2 := ctx(t)
	for i := 0; i < 40; i++ {
		v, found, err := c2.Get(cx2, fmt.Sprintf("k%d", i))
		if err != nil || !found || string(v) != fmt.Sprint(i) {
			t.Fatalf("after full restart k%d = %q found=%v err=%v", i, v, found, err)
		}
	}
}

func TestAddServerToRunningCluster(t *testing.T) {
	tc := newCluster(t, 3, 10)
	c, _ := client.New(tc.clientAddrs())
	defer c.Close()
	cx := ctx(t)
	for i := 0; i < 30; i++ {
		if err := c.Put(cx, fmt.Sprintf("k%d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	// Bring up node 4 empty, then register it.
	tc.addrs[4] = freeAddrs(t, 1)[0]
	seed := map[uint64]string{1: tc.addrs[1], 2: tc.addrs[2], 3: tc.addrs[3]}
	s4, err := New(Config{ID: 4, Addr: tc.addrs[4], Peers: seed, Join: true, DataDir: tc.dir,
		SnapshotThreshold: 10, Seed: 404, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	if err := s4.Start(); err != nil {
		t.Fatal(err)
	}
	tc.servers[4] = s4

	if err := c.Conf(cx, "add", 4, tc.addrs[4]); err != nil {
		t.Fatalf("add learner: %v", err)
	}
	for {
		if err := c.Conf(cx, "promote", 4, ""); err == nil {
			break
		}
		if cx.Err() != nil {
			t.Fatal("learner never caught up enough to promote")
		}
		time.Sleep(100 * time.Millisecond)
	}

	deadline := time.Now().Add(15 * time.Second)
	for {
		st, _, keys := s4.Status()
		if len(st.Conf.Voters) == 4 && keys == 30 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node 4: voters=%v keys=%d", st.Conf.Voters, keys)
		}
		time.Sleep(50 * time.Millisecond)
	}
	// And the 4-voter cluster still commits (quorum 3).
	if err := c.Put(cx, "after-join", []byte("ok")); err != nil {
		t.Fatal(err)
	}

	// Removing it again works.
	if err := c.Conf(cx, "remove", 4, ""); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := c.Put(cx, "after-remove", []byte("ok")); err != nil {
		t.Fatal(err)
	}
}

// testing.B variants of the helpers, for bench_test.go.
func freeAddrsB(b *testing.B, n int) []string {
	b.Helper()
	var out []string
	var ls []net.Listener
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}

func (tc *testCluster) startB(b *testing.B, id uint64) {
	b.Helper()
	peers := map[uint64]string{}
	for k, v := range tc.addrs {
		peers[k] = v
	}
	s, err := New(Config{
		ID: id, Addr: tc.addrs[id], Peers: peers, DataDir: tc.dir,
		SnapshotThreshold: tc.thresh, Seed: int64(id) * 101,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatalf("starting node %d: %v", id, err)
	}
	if err := s.Start(); err != nil {
		b.Fatalf("starting node %d: %v", id, err)
	}
	tc.servers[id] = s
}

// BUG-002: a write whose caller gives up must not leave its waiter behind. The
// leader here has lost its quorum, so the entry never commits; before the fix
// the waiter stayed in s.waiters forever, one leak per timed-out request.
func TestCancelledWriteDoesNotLeakWaiter(t *testing.T) {
	tc := newCluster(t, 3, 0)
	c, _ := client.New(tc.clientAddrs())
	defer c.Close()
	if err := c.Put(ctx(t), "warmup", []byte("1")); err != nil {
		t.Fatal(err)
	}
	lid, _ := tc.leader()
	for id := range tc.addrs {
		if id != lid {
			tc.stop(id)
		}
	}
	s := tc.servers[lid]

	short, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if r := s.handleWrite(short, &api.WriteReq{ClientID: 7, Seq: 1, Kind: "put", Key: "k", Value: []byte("v")}).(*api.WriteResp); r.OK {
		t.Fatalf("write without a quorum succeeded: %+v", r)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		var n int
		if err := s.do(ctx(t), func() error { n = len(s.waiters); return nil }); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d write waiter(s) leaked after the caller gave up", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// After the driver loop has exited, a caller whose context never fires must get
// an error back rather than hang: do() used to wait on ctx alone, and a queued
// op that nobody will ever run never answers.
func TestDoAfterStopReturnsErrStopped(t *testing.T) {
	tc := newCluster(t, 3, 0)
	s := tc.servers[1]
	tc.stop(1)

	errc := make(chan error, 1)
	go func() { errc <- s.do(context.Background(), func() error { return nil }) }()
	select {
	case err := <-errc:
		if !errors.Is(err, errStopped) {
			t.Fatalf("do after Stop = %v, want errStopped", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("do after Stop hung: the caller's context is the only way out")
	}
}
