// Command fairbench measures cross-tenant fairness of task dispatch.
//
// A "noisy" tenant floods the queue with many workflows; shortly after, a
// "quiet" tenant submits a few. Worker capacity is deliberately limited so
// a backlog forms. The same workload runs once with FIFO dispatch and once
// with weighted round-robin (fair); the report compares each tenant's
// end-to-end workflow latency (WorkflowCompleted − WorkflowStarted commit).
//
// Server and workers run in one process without HTTP, to isolate the
// scheduling effect from transport noise.
//
//	go run ./cmd/fairbench -noisy 2000 -quiet 50
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/matching"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

type cfg struct {
	Noisy, Quiet        int
	QuietDelayMs        float64
	WorkMs              float64
	Shards              int
	WFPollers, ActPolls int
	Synchronous         string
}

type tenantStats struct {
	N        int     `json:"n"`
	P50Ms    float64 `json:"p50_ms"`
	P90Ms    float64 `json:"p90_ms"`
	P99Ms    float64 `json:"p99_ms"`
	MaxMs    float64 `json:"max_ms"`
	MeanMs   float64 `json:"mean_ms"`
	LastDone float64 `json:"last_completion_s"` // since t0
}

type modeResult struct {
	Mode       string                 `json:"mode"`
	DurationS  float64                `json:"duration_s"`
	Throughput float64                `json:"workflows_per_s"`
	Tenants    map[string]tenantStats `json:"tenants"`
}

func main() {
	var c cfg
	flag.IntVar(&c.Noisy, "noisy", 2000, "workflows from the noisy tenant (started at t0)")
	flag.IntVar(&c.Quiet, "quiet", 50, "workflows from the quiet tenant")
	quietDelay := flag.Duration("quiet-delay", 500*time.Millisecond, "when the quiet tenant starts")
	work := flag.Duration("work", 20*time.Millisecond, "activity duration")
	flag.IntVar(&c.Shards, "shards", 4, "shards")
	flag.IntVar(&c.WFPollers, "wf-pollers", 4, "workflow pollers (capacity)")
	flag.IntVar(&c.ActPolls, "act-pollers", 4, "activity pollers (capacity)")
	flag.StringVar(&c.Synchronous, "synchronous", "FULL", "SQLite synchronous pragma")
	modes := flag.String("modes", "fifo,fair", "comma-separated modes to run")
	out := flag.String("out", "", "write JSON report here")
	flag.Parse()
	c.QuietDelayMs = float64(*quietDelay) / 1e6
	c.WorkMs = float64(*work) / 1e6

	var results []modeResult
	for _, m := range strings.Split(*modes, ",") {
		mode := matching.Fair
		if m == "fifo" {
			mode = matching.FIFO
		}
		r, err := runMode(c, mode, *quietDelay, *work)
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		results = append(results, r)
		fmt.Printf("mode=%-4s duration=%.1fs throughput=%.0f wf/s\n", r.Mode, r.DurationS, r.Throughput)
		for _, t := range []string{"quiet", "noisy"} {
			s := r.Tenants[t]
			fmt.Printf("  %-5s n=%-5d p50=%7.0fms p90=%7.0fms p99=%7.0fms max=%7.0fms last_done=%.1fs\n", t, s.N, s.P50Ms, s.P90Ms, s.P99Ms, s.MaxMs, s.LastDone)
		}
	}
	if *out != "" {
		b, _ := json.MarshalIndent(map[string]any{
			"config": c, "results": results,
			"environment": map[string]any{"goos": runtime.GOOS, "num_cpu": runtime.NumCPU(), "go": runtime.Version()},
		}, "", "  ")
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
	}
}

func job(ctx workflow.Context, _ any) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	var r int
	err := workflow.ExecuteActivity(ctx, "Work", nil).Get(ctx, &r)
	return r, err
}

func runMode(c cfg, mode matching.Mode, quietDelay, work time.Duration) (modeResult, error) {
	dir, err := os.MkdirTemp("", "tenacity-fair-*")
	if err != nil {
		return modeResult{}, err
	}
	defer os.RemoveAll(dir)
	shards, _, err := store.OpenCluster(filepath.Join(dir, "data"), c.Shards, store.SQLiteOptions{Synchronous: c.Synchronous})
	if err != nil {
		return modeResult{}, err
	}
	defer store.CloseAll(shards)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	scfg := server.DefaultConfig()
	scfg.PollTimeout = time.Second
	scfg.Scheduling = mode
	scfg.Logger = quiet
	svc := server.New(store.AsStores(shards), clock.Real{}, scfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go svc.RunReaper(ctx)

	w := worker.New(svc, worker.Options{TaskQueue: "q", WorkerID: "w", WorkflowPollers: c.WFPollers, ActivityPollers: c.ActPolls, Logger: quiet})
	worker.RegisterWorkflow(w, "Job", job)
	worker.RegisterActivity(w, "Work", func(ctx context.Context, _ any) (int, error) {
		time.Sleep(work)
		return 1, nil
	})

	start := func(tenant string, n int) error {
		for i := 0; i < n; i++ {
			if _, err := svc.StartWorkflow(ctx, api.StartWorkflowRequest{
				WorkflowID: fmt.Sprintf("%s-%05d", tenant, i), WorkflowType: "Job", TaskQueue: "q", Tenant: tenant,
			}); err != nil {
				return err
			}
		}
		return nil
	}
	t0 := time.Now()
	if err := start("noisy", c.Noisy); err != nil {
		return modeResult{}, err
	}
	go func() { _ = w.Run(ctx) }()
	time.Sleep(time.Until(t0.Add(quietDelay)))
	if err := start("quiet", c.Quiet); err != nil {
		return modeResult{}, err
	}
	total := c.Noisy + c.Quiet
	for {
		l, err := svc.List(ctx, api.StatusCompleted, total)
		if err != nil {
			return modeResult{}, err
		}
		if len(l.Runs) == total {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	dur := time.Since(t0)
	cancel()

	l, err := svc.List(context.Background(), api.StatusCompleted, total)
	if err != nil {
		return modeResult{}, err
	}
	lat := map[string][]float64{}
	last := map[string]float64{}
	for _, r := range l.Runs {
		tenant := r.WorkflowID[:strings.IndexByte(r.WorkflowID, '-')]
		lat[tenant] = append(lat[tenant], float64(r.ClosedAt.Sub(r.CreatedAt))/1e6)
		last[tenant] = math.Max(last[tenant], r.ClosedAt.Sub(t0).Seconds())
	}
	res := modeResult{Mode: mode.String(), DurationS: dur.Seconds(), Throughput: float64(total) / dur.Seconds(), Tenants: map[string]tenantStats{}}
	for t, xs := range lat {
		sort.Float64s(xs)
		rank := func(p float64) float64 { return xs[max(int(math.Ceil(p*float64(len(xs))))-1, 0)] }
		sum := 0.0
		for _, x := range xs {
			sum += x
		}
		res.Tenants[t] = tenantStats{N: len(xs), P50Ms: rank(.5), P90Ms: rank(.9), P99Ms: rank(.99), MaxMs: xs[len(xs)-1], MeanMs: sum / float64(len(xs)), LastDone: last[t]}
	}
	return res, nil
}
