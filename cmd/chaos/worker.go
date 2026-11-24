package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/chaosapp"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

// crashExitCode marks a self-inflicted crash from a hook.
const crashExitCode = 137

// runWorker is the child-process mode: a normal worker plus crash hooks.
func runWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	srv := fs.String("server", "", "server URL")
	eff := fs.String("effector", "", "effector URL")
	id := fs.String("id", "", "worker id")
	seed := fs.Uint64("seed", 1, "crash RNG seed")
	pBefore := fs.Float64("p-before", 0, "probability to crash before running an activity")
	pAfter := fs.Float64("p-after", 0, "probability to crash after an activity ran but before reporting it (F3)")
	pWF := fs.Float64("p-wf", 0, "probability to crash before completing a workflow task")
	_ = fs.Parse(args)

	var mu sync.Mutex
	rng := rand.New(rand.NewPCG(*seed, 0x7e4ac17))
	maybe := func(p float64, point string, detail string) {
		if p <= 0 {
			return
		}
		mu.Lock()
		hit := rng.Float64() < p
		mu.Unlock()
		if hit {
			// One line the harness parses, then die without cleanup.
			fmt.Fprintf(os.Stderr, "CRASH point=%s at=%d %s\n", point, time.Now().UnixNano(), detail)
			os.Exit(crashExitCode)
		}
	}
	hooks := &worker.Hooks{
		BeforeActivity: func(t *api.ActivityTask) {
			maybe(*pBefore, "before_activity", fmt.Sprintf("task=%d activity=%s", t.TaskID, t.ActivityName))
		},
		AfterActivity: func(t *api.ActivityTask) {
			maybe(*pAfter, "after_activity", fmt.Sprintf("task=%d activity=%s", t.TaskID, t.ActivityName))
		},
		BeforeWorkflowComplete: func(t *api.WorkflowTask) {
			maybe(*pWF, "before_wf_complete", fmt.Sprintf("task=%d", t.TaskID))
		},
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	// -server may list every cluster node: one poller set per node.
	g := worker.NewGroup(*srv, worker.Options{
		TaskQueue: chaosapp.TaskQueue, WorkerID: *id, WorkflowPollers: 2, ActivityPollers: 8,
		Logger: log, Hooks: hooks,
	}, func(w *worker.Worker) { chaosapp.Register(w, *eff) })
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	return g.Run(ctx)
}
