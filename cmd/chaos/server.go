package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/cluster"
	"github.com/kaushik-3009/tenacity/internal/raft"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// runServer is the child-process server mode. The harness kills it with
// TerminateProcess/SIGKILL and restarts it on the same data dir.
func runServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	dataDir := fs.String("data-dir", "", "data dir")
	addr := fs.String("addr", "", "listen address")
	shards := fs.Int("shards", 0, "shard count (must match an existing dir)")
	wft := fs.Duration("workflow-task-timeout", 2*time.Second, "workflow task lease")
	sync := fs.String("synchronous", "FULL", "SQLite synchronous pragma")
	seed := fs.Int64("seed", 1, "jitter seed")
	nodeID := fs.Uint64("node-id", 0, "cluster mode: this node's ID (0 = single server)")
	peers := fs.String("peers", "", "cluster mode: id=host:port,...")
	deadAfter := fs.Duration("dead-after", time.Second, "cluster mode: node failure detection timeout")
	pgNS := fs.String("pg-namespace", "", "Postgres namespace (with )")
	_ = fs.Parse(args)

	cfg := server.DefaultConfig()
	cfg.PollTimeout = 5 * time.Second
	cfg.WorkflowTaskTimeout = *wft
	cfg.ReaperInterval = 100 * time.Millisecond
	cfg.Seed = *seed
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	if *nodeID != 0 {
		return runClusterNode(raft.NodeID(*nodeID), *peers, *dataDir, *shards, *sync, *deadAfter, cfg)
	}

	st, _, closeSt, err := store.Open(context.Background(), store.OpenOptions{Postgres: os.Getenv("TENACITY_POSTGRES"), PGNamespace: *pgNS,
		DataDir: *dataDir, NumShards: *shards, Synchronous: *sync})
	if err != nil {
		return err
	}
	defer closeSt()
	svc := server.New(st, clock.Real{}, cfg)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	// Rebuild the dispatch index before serving polls.
	if _, err := svc.ScanTasks(ctx); err != nil {
		return err
	}
	go svc.RunReaper(ctx)
	go svc.RunTaskScanner(ctx)
	go svc.RunTimers(ctx)
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: svc.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() { <-ctx.Done(); _ = srv.Close() }()
	if err := srv.Serve(ln); err != http.ErrServerClosed {
		return err
	}
	return nil
}

// runClusterNode is one node of a cluster (ADR-0014) on the shared data dir.
// Killed hard like the single server; restarted with the same ID and port.
func runClusterNode(id raft.NodeID, peerList, dataDir string, shards int, sync string, deadAfter time.Duration, cfg server.Config) error {
	peers, err := cluster.ParsePeers(peerList)
	if err != nil {
		return err
	}
	n, err := cluster.Start(cluster.Config{ID: id, Peers: peers, DataDir: dataDir, Shards: shards, Synchronous: sync,
		Server: cfg, MetaTick: 20 * time.Millisecond, OwnershipInterval: 100 * time.Millisecond, DeadAfter: deadAfter, Logger: cfg.Logger})
	if err != nil {
		return err
	}
	defer n.Close()
	ln, err := net.Listen("tcp", strings.TrimPrefix(peers[id], "http://"))
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	srv := &http.Server{Handler: n.Handler, ReadHeaderTimeout: 10 * time.Second}
	go func() { <-ctx.Done(); _ = srv.Close() }()
	if err := srv.Serve(ln); err != http.ErrServerClosed {
		return err
	}
	return nil
}
