package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"time"

	"tenacity/internal/clock"
	"tenacity/internal/server"
	"tenacity/internal/store"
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
	_ = fs.Parse(args)

	st, _, err := store.OpenCluster(*dataDir, *shards, store.SQLiteOptions{Synchronous: *sync})
	if err != nil {
		return err
	}
	defer store.CloseAll(st)
	cfg := server.DefaultConfig()
	cfg.PollTimeout = 5 * time.Second
	cfg.WorkflowTaskTimeout = *wft
	cfg.ReaperInterval = 100 * time.Millisecond
	cfg.Seed = *seed
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	svc := server.New(store.AsStores(st), clock.Real{}, cfg)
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
