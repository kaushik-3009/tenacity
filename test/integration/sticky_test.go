package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

func registerSteps(w *worker.Worker) {
	worker.RegisterWorkflow(w, "Steps", func(ctx workflow.Context, n int) (string, error) {
		acc := ""
		for i := 0; i < n; i++ {
			if err := workflow.ExecuteActivity(ctx, "Step", acc).Get(ctx, &acc); err != nil {
				return "", err
			}
		}
		return acc, nil
	})
	worker.RegisterActivity(w, "Step", func(_ context.Context, in string) (string, error) { return in + "x", nil })
}

// With a sticky cache, every workflow task after the first is served as a
// history tail and continued in memory, and the result is the same.
func TestStickyCacheServesTails(t *testing.T) {
	e := setup(t, registerSteps)
	const n = 20
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("steps-%d", i)
		if _, err := e.c.StartWorkflow(e.ctx, id, "Steps", "default", n); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("steps-%d", i)
		waitFor(t, func() bool {
			info, _ := e.c.Describe(e.ctx, id)
			return info.Status == api.StatusCompleted
		})
		info, _ := e.c.Describe(e.ctx, id)
		if string(info.Result) != fmt.Sprintf("%q", strings.Repeat("x", n)) {
			t.Fatalf("%s result %s", id, info.Result)
		}
	}
	ws, ss := e.w.StickyStats(), e.svc.StickyStats()
	t.Logf("worker %+v server %+v", ws, ss)
	// 5 runs x (n+1) workflow tasks: the first of each is a full replay.
	if ws.Hits < 5*n || ws.Replays != 5 || ws.Stale != 0 || ws.Fetches != 0 || ss.TailTasks != ws.Hits || ss.FullTasks != 5 {
		t.Fatalf("worker %+v server %+v", ws, ss)
	}
	if ss.Runs != 0 || ws.Cached != 0 {
		t.Fatalf("closed runs still tracked: worker %+v server %+v", ws, ss)
	}
	// Tails are small: on average a few events, not the whole history.
	if per := float64(ss.TailEvents) / float64(ss.TailTasks); per > 5 {
		t.Fatalf("%.1f events per tail", per)
	}
}

// Without a cache the worker does not ask for tails and replays everything.
func TestNoStickyCacheReplaysFullHistories(t *testing.T) {
	e := setup(t, registerSteps, func(o *worker.Options) { o.StickyCacheSize = -1 })
	if _, err := e.c.StartWorkflow(e.ctx, "steps-nc", "Steps", "default", 5); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		info, _ := e.c.Describe(e.ctx, "steps-nc")
		return info.Status == api.StatusCompleted
	})
	ws, ss := e.w.StickyStats(), e.svc.StickyStats()
	if ws.Hits != 0 || ws.Replays != 6 || ss.TailTasks != 0 || ss.FullTasks != 6 {
		t.Fatalf("worker %+v server %+v", ws, ss)
	}
}
