package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/examples"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

// runDev runs a server and a worker with the example workflows in one
// process, on loopback, for trying Tenacity out.
func runDev(args []string) error {
	fs := flag.NewFlagSet("dev", flag.ExitOnError)
	dataDir := fs.String("data-dir", ".tenacity-dev", "data directory (SQLite); delete it to start over")
	addr := fs.String("addr", "127.0.0.1:7233", "listen address (loopback only)")
	noWorker := fs.Bool("no-worker", false, "run only the server (bring your own worker)")
	_ = fs.Parse(args)
	if !isLoopback(*addr) {
		return fmt.Errorf("dev listens on loopback only; use `tenacity server` for %s", *addr)
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	shards, meta, closeShards, err := store.Open(context.Background(),
		store.OpenOptions{DataDir: *dataDir, Synchronous: "NORMAL"})
	if err != nil {
		return err
	}
	defer closeShards()
	cfg := server.DefaultConfig()
	cfg.Logger = log
	svc := server.New(shards, clock.Real{}, cfg)

	ctx, cancel := signalContext()
	defer cancel()
	go svc.RunReaper(ctx)
	go svc.RunTaskScanner(ctx)
	go svc.RunTimers(ctx)
	go svc.RunTransfers(ctx)
	go svc.RunSchedules(ctx)

	errc := make(chan error, 1)
	go func() {
		insecure := false
		errc <- serve(ctx, log, listenFlags{addr: addr, keys: new(string), tlsCert: new(string), tlsKey: new(string), insecure: &insecure},
			svc.Handler(), []any{"data_dir", *dataDir, "shards", meta.NumShards})
	}()
	url := "http://" + *addr
	if err := waitHealthy(ctx, url); err != nil {
		cancel()
		return errors.Join(err, <-errc)
	}
	fmt.Fprintf(os.Stderr, `
Tenacity dev server: %s
  try:  tenacity start -type Greeting -input '"world"' -wait
        tenacity list
        tenacity history <workflow-id>
  data: %s (delete it to start over)

`, url, *dataDir)
	if !*noWorker {
		g := worker.NewGroup(url, worker.Options{TaskQueue: "default", WorkerID: "dev"}, examples.Register)
		go func() {
			if err := g.Run(ctx); err != nil && ctx.Err() == nil {
				log.Error("worker stopped", "err", err)
			}
		}()
	}
	return <-errc
}

func waitHealthy(ctx context.Context, url string) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url+"/healthz", nil)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return fmt.Errorf("server did not become healthy at %s", url)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// version is set at build time (-ldflags "-X main.version=v0.12.0").
var version = "dev"

// runHealth exits 0 when the server answers /healthz (for container health
// checks, where there is no curl).
func runHealth(args []string) error {
	fs := flag.NewFlagSet("health", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	_ = fs.Parse(args)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(*srv, "/")+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health: HTTP %d", resp.StatusCode)
	}
	fmt.Println("ok")
	return nil
}
