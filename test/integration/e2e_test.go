// Package integration runs the real server over HTTP with a real worker.
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/examples"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

type env struct {
	c      *client.Client
	ctx    context.Context
	cancel context.CancelFunc
	url    string
	svc    *server.Service
	w      *worker.Worker
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func setup(t *testing.T, register func(*worker.Worker), opts ...func(*worker.Options)) *env {
	t.Helper()
	// 3 shards so routing by workflow ID and task ID is exercised end to end.
	shards := openShards(t, 3)
	cfg := server.DefaultConfig()
	cfg.PollTimeout = 2 * time.Second
	cfg.WorkflowTaskRetry = api.RetryPolicy{InitialInterval: 50 * time.Millisecond, MaximumInterval: 200 * time.Millisecond}
	cfg.Logger = quiet
	svc := server.New(shards, clock.Real{}, cfg)
	ts := httptest.NewServer(svc.Handler())
	ctx, cancel := context.WithCancel(context.Background())
	go svc.RunReaper(ctx)
	go svc.RunTaskScanner(ctx)
	go svc.RunTimers(ctx)

	c := client.New(ts.URL)
	wo := worker.Options{TaskQueue: "default", WorkerID: "it-worker", Logger: quiet}
	for _, o := range opts {
		o(&wo)
	}
	w := worker.New(c, wo)
	register(w)
	done := make(chan struct{})
	go func() { _ = w.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		ts.Close()
	})
	return &env{c: c, ctx: ctx, cancel: cancel, url: ts.URL, svc: svc, w: w}
}

func (e *env) run(t *testing.T, id, typ string, input any) api.RunInfo {
	t.Helper()
	if _, err := e.c.StartWorkflow(e.ctx, id, typ, "default", input); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(e.ctx, 20*time.Second)
	defer cancel()
	info, err := e.c.WaitForClose(ctx, id, 20*time.Millisecond)
	if err != nil {
		t.Fatalf("wait %s: %v (last %+v)", id, err, info)
	}
	return info
}

func TestGreetingOverHTTP(t *testing.T) {
	e := setup(t, examples.Register)
	info := e.run(t, "greet-1", "Greeting", "Ada")
	if info.Status != api.StatusCompleted || string(info.Result) != `"HELLO, ADA!"` {
		t.Fatalf("info = %+v", info)
	}
	h, err := e.c.History(e.ctx, "greet-1")
	if err != nil {
		t.Fatal(err)
	}
	want := []api.EventType{
		api.EventWorkflowStarted,
		api.EventWorkflowTaskCompleted, api.EventActivityScheduled, api.EventActivityCompleted,
		api.EventWorkflowTaskCompleted, api.EventActivityScheduled, api.EventActivityCompleted,
		api.EventWorkflowTaskCompleted, api.EventWorkflowCompleted,
	}
	if len(h.Events) != len(want) {
		t.Fatalf("history has %d events, want %d", len(h.Events), len(want))
	}
	for i, ev := range h.Events {
		if ev.Type != want[i] {
			t.Fatalf("event %d = %s, want %s", i+1, ev.Type, want[i])
		}
	}
}

func TestRetriesWithBackoff(t *testing.T) {
	e := setup(t, examples.Register)
	info := e.run(t, "flaky-1", "Flaky", examples.FlakyInput{FailTimes: 2})
	if info.Status != api.StatusCompleted || string(info.Result) != `"succeeded on attempt 3"` {
		t.Fatalf("info = %+v", info)
	}
	h, _ := e.c.History(e.ctx, "flaky-1")
	var attemptFailed []api.Event
	for _, ev := range h.Events {
		if ev.Type == api.EventActivityAttemptFailed {
			attemptFailed = append(attemptFailed, ev)
		}
	}
	if len(attemptFailed) != 2 {
		t.Fatalf("attempt failures = %d", len(attemptFailed))
	}
	// Backoff: second retry waited ~2x the first (100ms, 200ms, ±20% jitter).
	gap := attemptFailed[1].Time.Sub(attemptFailed[0].Time)
	if gap < 80*time.Millisecond {
		t.Fatalf("retry gap %v shorter than minimum backoff", gap)
	}
}

func TestRetriesExhaustedFailsWorkflow(t *testing.T) {
	e := setup(t, examples.Register)
	info := e.run(t, "flaky-2", "Flaky", examples.FlakyInput{FailTimes: 99})
	if info.Status != api.StatusFailed || !strings.Contains(info.Failure.Message, "after 5 attempt(s)") {
		t.Fatalf("info = %+v failure=%+v", info, info.Failure)
	}
}

func TestNonRetryableFailsFast(t *testing.T) {
	e := setup(t, examples.Register)
	info := e.run(t, "flaky-3", "Flaky", examples.FlakyInput{NonRetrying: true})
	if info.Status != api.StatusFailed || !strings.Contains(info.Failure.Message, "after 1 attempt(s)") {
		t.Fatalf("info = %+v failure=%+v", info, info.Failure)
	}
}

func TestFanOut(t *testing.T) {
	e := setup(t, examples.Register)
	info := e.run(t, "fan-1", "FanOut", 10)
	if info.Status != api.StatusCompleted || string(info.Result) != "385" {
		t.Fatalf("info = %+v", info)
	}
}

// A deploy changes workflow code under a running workflow: the run must be
// blocked with a NonDeterminism task failure, not silently corrupted.
func TestNonDeterminismBlocksRun(t *testing.T) {
	gate := make(chan struct{})
	var version atomic.Int32
	version.Store(1)
	e := setup(t, func(w *worker.Worker) {
		worker.RegisterWorkflow(w, "Evolving", func(ctx workflow.Context, _ any) (string, error) {
			name := "StepV1"
			if version.Load() == 2 {
				name = "StepV2"
			}
			if err := workflow.ExecuteActivity(ctx, name, nil).Get(ctx, nil); err != nil {
				return "", err
			}
			return "done", nil
		})
		worker.RegisterActivity(w, "StepV1", func(ctx context.Context, _ any) (any, error) {
			<-gate // hold the activity until we have "deployed" v2
			return nil, nil
		})
	}, func(o *worker.Options) {
		// A real deploy restarts the worker, which empties its sticky cache;
		// flipping code inside one process only models that without the cache
		// (a cached execution keeps the code it started with, ADR-0023).
		o.StickyCacheSize = -1
	})
	if _, err := e.c.StartWorkflow(e.ctx, "evolve-1", "Evolving", "default", nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		h, _ := e.c.History(e.ctx, "evolve-1")
		return len(h.Events) >= 3
	})
	version.Store(2) // "deploy" incompatible code while the run is mid-flight
	close(gate)
	var info api.RunInfo
	waitFor(t, func() bool {
		info, _ = e.c.Describe(e.ctx, "evolve-1")
		return info.LastTaskFailure != nil
	})
	if info.Status != api.StatusRunning || info.LastTaskFailure.Type != api.FailureNonDeterminism {
		t.Fatalf("info = %+v", info)
	}
	if !strings.Contains(info.LastTaskFailure.Message, `name="StepV1"`) || !strings.Contains(info.LastTaskFailure.Message, `name="StepV2"`) {
		t.Fatalf("diff missing names:\n%s", info.LastTaskFailure.Message)
	}
	fmt.Println("non-determinism surfaced to describe:\n" + info.LastTaskFailure.Message)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestAPIErrors(t *testing.T) {
	e := setup(t, examples.Register)
	if _, err := e.c.Describe(e.ctx, "nope"); !api.IsCode(err, api.CodeNotFound) {
		t.Fatalf("want not_found, got %v", err)
	}
	if _, err := e.c.StartWorkflow(e.ctx, "", "Greeting", "default", nil); !api.IsCode(err, api.CodeBadRequest) {
		t.Fatalf("want bad_request, got %v", err)
	}
	raw, _ := json.Marshal("x")
	if _, err := e.c.StartWorkflow(e.ctx, "dup", "Greeting", "nobody-polls-this", json.RawMessage(raw)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.c.StartWorkflow(e.ctx, "dup", "Greeting", "nobody-polls-this", json.RawMessage(raw)); !api.IsCode(err, api.CodeAlreadyStarted) {
		t.Fatalf("want already_started, got %v", err)
	}
}

// A slow activity survives because the worker heartbeats automatically;
// without heartbeats its 300ms heartbeat timeout would expire repeatedly.
func TestAutomaticHeartbeatsKeepSlowActivityAlive(t *testing.T) {
	e := setup(t, func(w *worker.Worker) {
		worker.RegisterWorkflow(w, "Slow", func(ctx workflow.Context, _ any) (int, error) {
			ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
				StartToCloseTimeout: 10 * time.Second, HeartbeatTimeout: 300 * time.Millisecond,
				RetryPolicy: &api.RetryPolicy{MaximumAttempts: 1},
			})
			var attempt int
			err := workflow.ExecuteActivity(ctx, "SlowOp", nil).Get(ctx, &attempt)
			return attempt, err
		})
		worker.RegisterActivity(w, "SlowOp", func(ctx context.Context, _ any) (int, error) {
			select {
			case <-time.After(1200 * time.Millisecond):
			case <-ctx.Done():
				return 0, ctx.Err()
			}
			return activity.GetInfo(ctx).Attempt, nil
		})
	})
	info := e.run(t, "slow-1", "Slow", nil)
	if info.Status != api.StatusCompleted || string(info.Result) != "1" {
		t.Fatalf("info = %+v failure=%+v", info, info.Failure)
	}
}

// node is one server incarnation over a data dir, plus one worker.
type node struct {
	shards []*store.SQLite
	ts     *httptest.Server
	cancel context.CancelFunc
	done   chan struct{}
	c      *client.Client
}

func startNode(t *testing.T, dir string, register func(*worker.Worker)) *node {
	t.Helper()
	shards, _, err := store.OpenCluster(dir, 3, store.SQLiteOptions{Synchronous: "FULL"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := server.DefaultConfig()
	cfg.PollTimeout = time.Second
	cfg.Logger = quiet
	svc := server.New(store.AsStores(shards), clock.Real{}, cfg)
	ts := httptest.NewServer(svc.Handler())
	ctx, cancel := context.WithCancel(context.Background())
	go svc.RunReaper(ctx)
	go svc.RunTaskScanner(ctx)
	go svc.RunTimers(ctx)
	c := client.New(ts.URL)
	w := worker.New(c, worker.Options{TaskQueue: "default", WorkerID: "w", Logger: quiet})
	register(w)
	done := make(chan struct{})
	go func() { _ = w.Run(ctx); close(done) }()
	return &node{shards: shards, ts: ts, cancel: cancel, done: done, c: c}
}

func (n *node) stop() {
	n.cancel()
	<-n.done
	n.ts.Close()
	store.CloseAll(n.shards)
}

func TestDurableTimerSurvivesServerRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	register := func(w *worker.Worker) {
		worker.RegisterWorkflow(w, "Napper", func(ctx workflow.Context, _ any) (string, error) {
			if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
				return "", err
			}
			return "awake", nil
		})
	}
	n1 := startNode(t, dir, register)
	if _, err := n1.c.StartWorkflow(context.Background(), "nap-1", "Napper", "default", nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		h, _ := n1.c.History(context.Background(), "nap-1")
		return len(h.Events) >= 3 // TimerStarted committed
	})
	n1.stop() // whole server gone while the timer is pending

	time.Sleep(500 * time.Millisecond)
	n2 := startNode(t, dir, register)
	defer n2.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	info, err := n2.c.WaitForClose(ctx, "nap-1", 20*time.Millisecond)
	if err != nil || info.Status != api.StatusCompleted || string(info.Result) != `"awake"` {
		t.Fatalf("info=%+v err=%v", info, err)
	}
	h, _ := n2.c.History(context.Background(), "nap-1")
	var started, fired *api.Event
	for i := range h.Events {
		switch h.Events[i].Type {
		case api.EventTimerStarted:
			started = &h.Events[i]
		case api.EventTimerFired:
			fired = &h.Events[i]
		}
	}
	if started == nil || fired == nil || fired.Time.Before(*started.FireAt) {
		t.Fatalf("started=%+v fired=%+v", started, fired)
	}
	t.Logf("timer fired %v after fire_at, across a server restart", fired.Time.Sub(*started.FireAt))
}

func TestHumanApprovalOverHTTP(t *testing.T) {
	e := setup(t, func(w *worker.Worker) {
		worker.RegisterWorkflow(w, "Approval", func(ctx workflow.Context, timeout time.Duration) (string, error) {
			ch := workflow.GetSignalChannel(ctx, "approve")
			ok, err := workflow.AwaitWithTimeout(ctx, timeout, func() bool { return ch.Len() > 0 })
			if err != nil || !ok {
				return "timed out", err
			}
			var who string
			err = ch.Receive(ctx, &who)
			return "approved by " + who, err
		})
	})
	// Approved path: signal arrives while the workflow waits on a 1h timeout.
	if _, err := e.c.StartWorkflow(e.ctx, "appr-1", "Approval", "default", time.Hour); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		h, _ := e.c.History(e.ctx, "appr-1")
		return len(h.Events) >= 3 // TimerStarted: workflow is waiting
	})
	if err := e.c.SignalWorkflow(e.ctx, "appr-1", "approve", "ada"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(e.ctx, 10*time.Second)
	defer cancel()
	info, err := e.c.WaitForClose(ctx, "appr-1", 20*time.Millisecond)
	if err != nil || string(info.Result) != `"approved by ada"` {
		t.Fatalf("info=%+v err=%v", info, err)
	}
	// Timeout path: nobody approves within 300ms.
	info = e.run(t, "appr-2", "Approval", 300*time.Millisecond)
	if string(info.Result) != `"timed out"` {
		t.Fatalf("info=%+v", info)
	}
	if err := e.c.SignalWorkflow(e.ctx, "appr-2", "approve", "late"); !api.IsCode(err, api.CodeNotRunning) {
		t.Fatalf("signal after close: want not_running, got %v", err)
	}
}
