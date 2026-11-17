// Command cerberusd runs one Cerberus node.
//
//	cerberusd -id 1 -addr :7001 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -data ./data
//
// To add a node to a running cluster, start it with -join and then register it
// with `cerberusctl add`.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kelyonn/cerberus/internal/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "cerberusd:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		id        = flag.Uint64("id", 0, "this node's ID (non-zero)")
		addr      = flag.String("addr", "", "listen address for peers and clients, e.g. :7001")
		peers     = flag.String("peers", "", "bootstrap peers as id=addr,id=addr (include this node)")
		data      = flag.String("data", "./data", "data directory")
		debug     = flag.String("debug-addr", "", "serve /raftstate, /metrics and /healthz here, e.g. :8001")
		join      = flag.Bool("join", false, "start with an empty configuration, to be added by `cerberusctl add`")
		snapEvery = flag.Int("snapshot-threshold", 10000, "compact the log after this many applied entries (negative disables)")
		tick      = flag.Duration("tick", 10*time.Millisecond, "logical clock tick")
		electTick = flag.Int("election-ticks", 15, "minimum election timeout, in ticks (actual is randomized up to 2x)")
		hbTick    = flag.Int("heartbeat-ticks", 5, "heartbeat interval, in ticks")
		noCQ      = flag.Bool("no-check-quorum", false, "disable leader quorum checking")
		verbose   = flag.Bool("v", false, "debug logging")
	)
	flag.Parse()

	if *id == 0 || *addr == "" {
		return fmt.Errorf("-id and -addr are required")
	}
	pm, err := parsePeers(*peers)
	if err != nil {
		return err
	}
	if _, ok := pm[*id]; !ok && !*join {
		return fmt.Errorf("-peers must include this node (id %d), or pass -join", *id)
	}

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	threshold := *snapEvery
	if threshold < 0 {
		threshold = 0
	}
	srv, err := server.New(server.Config{
		ID: *id, Addr: *addr, Peers: pm, Join: *join, DataDir: *data, DebugAddr: *debug,
		TickInterval: *tick, ElectionTicks: *electTick, HeartbeatTicks: *hbTick,
		SnapshotThreshold: threshold, DisableCheckQuorum: *noCQ, Logger: log,
	})
	if err != nil {
		return err
	}
	if err := srv.Start(); err != nil {
		return err
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Info("shutting down")
	return srv.Stop()
}

func parsePeers(s string) (map[uint64]string, error) {
	out := make(map[uint64]string)
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	for _, kv := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok {
			return nil, fmt.Errorf("bad -peers entry %q, want id=addr", kv)
		}
		id, err := strconv.ParseUint(k, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("bad node id %q in -peers", k)
		}
		out[id] = v
	}
	return out, nil
}
