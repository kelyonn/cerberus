//go:build integration

// Package integration runs real cerberusd processes: real gRPC, real files, real
// fsync, SIGKILL and SIGSTOP. It is the last tier of docs/TESTING.md §6 — the
// one that catches bugs in the parts the simulator REPLACES (torn writes, socket
// behaviour, driver-loop ordering), as opposed to the algorithm the simulator
// already proves.
package integration

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/kelyonn/cerberus/client"
)

var binDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "cerberus-bin-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	binDir = dir
	for _, b := range []string{"cerberusd", "cerberusctl"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(dir, b), "github.com/kelyonn/cerberus/cmd/"+b)
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			fmt.Fprintln(os.Stderr, "building", b, ":", err)
			os.Exit(1)
		}
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type proc struct {
	id      uint64
	addr    string
	debug   string
	join    bool
	cmd     *exec.Cmd
	logPath string
}

type realCluster struct {
	t     *testing.T
	dir   string
	procs map[uint64]*proc
	seed  string // -peers value for founding nodes
	mu    sync.Mutex
}

func freePorts(t *testing.T, n int) []string {
	t.Helper()
	var ls []net.Listener
	var out []string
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

func newRealCluster(t *testing.T, n int) *realCluster {
	t.Helper()
	rc := &realCluster{t: t, dir: t.TempDir(), procs: map[uint64]*proc{}}
	ports := freePorts(t, 2*n)
	var peers []string
	for i := 1; i <= n; i++ {
		id := uint64(i)
		rc.procs[id] = &proc{id: id, addr: ports[i-1], debug: ports[n+i-1]}
		peers = append(peers, fmt.Sprintf("%d=%s", id, ports[i-1]))
	}
	rc.seed = strings.Join(peers, ",")
	for id := range rc.procs {
		rc.start(id)
	}
	t.Cleanup(func() {
		for id := range rc.procs {
			rc.kill(id)
		}
		if t.Failed() {
			rc.dumpLogs()
		}
	})
	return rc
}

func (rc *realCluster) start(id uint64) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	p := rc.procs[id]
	if p.cmd != nil && p.cmd.Process != nil && p.cmd.ProcessState == nil {
		return // already running
	}
	args := []string{
		"-id", fmt.Sprint(id), "-addr", p.addr, "-peers", rc.seed,
		"-data", filepath.Join(rc.dir, "data"), "-debug-addr", p.debug,
		"-snapshot-threshold", "200",
	}
	if p.join {
		args = append(args, "-join")
	}
	p.logPath = filepath.Join(rc.dir, fmt.Sprintf("node%d.log", id))
	lf, err := os.OpenFile(p.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		rc.t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(binDir, "cerberusd"), args...)
	cmd.Stdout, cmd.Stderr = lf, lf
	if err := cmd.Start(); err != nil {
		rc.t.Fatalf("starting node %d: %v", id, err)
	}
	p.cmd = cmd
	go func() { _ = cmd.Wait(); lf.Close() }()
}

// kill is SIGKILL: no shutdown path, no flush — exactly what a crash looks like.
func (rc *realCluster) kill(id uint64) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	p := rc.procs[id]
	if p.cmd == nil || p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGKILL)
	for i := 0; i < 100 && p.cmd.ProcessState == nil; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	p.cmd = nil
}

// pause freezes a process (SIGSTOP): to its peers it is indistinguishable from a
// partition or a very long GC pause.
func (rc *realCluster) signal(id uint64, sig syscall.Signal) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if p := rc.procs[id]; p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Signal(sig)
	}
}

func (rc *realCluster) running() []uint64 {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	var out []uint64
	for id, p := range rc.procs {
		if p.cmd != nil {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (rc *realCluster) addrs() []string {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	var ids []uint64
	for id := range rc.procs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var out []string
	for _, id := range ids {
		out = append(out, rc.procs[id].addr)
	}
	return out
}

func (rc *realCluster) dumpLogs() {
	for id, p := range rc.procs {
		f, err := os.Open(p.logPath)
		if err != nil {
			continue
		}
		var lines []string
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			lines = append(lines, sc.Text())
		}
		f.Close()
		if len(lines) > 25 {
			lines = lines[len(lines)-25:]
		}
		rc.t.Logf("--- node %d log (tail) ---\n%s", id, strings.Join(lines, "\n"))
	}
}

// waitLeader blocks until some node reports itself leader.
func (rc *realCluster) waitLeader(d time.Duration) (uint64, string) {
	rc.t.Helper()
	c, _ := client.New(rc.addrs())
	defer c.Close()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		for _, id := range rc.running() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			st, err := c.Status(ctx, rc.procs[id].addr)
			cancel()
			if err == nil && st.Role == "leader" {
				return id, rc.procs[id].addr
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	rc.t.Fatalf("no leader within %v", d)
	return 0, ""
}
