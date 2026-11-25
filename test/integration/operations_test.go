package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/debugger"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// collector is a fake OTLP/HTTP traces endpoint.
type collector struct {
	mu     sync.Mutex
	bodies []string
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	c.mu.Lock()
	c.bodies = append(c.bodies, string(b))
	c.mu.Unlock()
}

func (c *collector) all() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Join(c.bodies, "\n")
}

// holdWF runs Work until it finishes or the run is asked to stop; on a
// cancel it runs Release on a context that ignores the request, then stops.
func holdWF(ctx workflow.Context, _ string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, HeartbeatTimeout: 300 * time.Millisecond})
	var out string
	err := workflow.ExecuteActivity(ctx, "Work", nil).Get(ctx, &out)
	if errors.Is(err, workflow.ErrCanceled) {
		clean := workflow.WithoutCancel(ctx)
		if err := workflow.ExecuteActivity(clean, "Release", workflow.CancelReason(ctx)).Get(clean, nil); err != nil {
			return "", err
		}
	}
	return out, err
}

// TestOperationsEndToEnd drives cancel, terminate, metrics, live trace
// export and retention through a real server and worker (ADR-0029).
func TestOperationsEndToEnd(t *testing.T) {
	var started, stopped atomic.Int64
	var mu sync.Mutex
	var released []string
	register := func(w *worker.Worker) {
		worker.RegisterActivity(w, "Work", func(ctx context.Context, _ json.RawMessage) (string, error) {
			started.Add(1)
			<-ctx.Done() // runs until its lease is taken away
			stopped.Add(1)
			return "", ctx.Err()
		})
		worker.RegisterActivity(w, "Release", func(_ context.Context, reason string) (string, error) {
			mu.Lock()
			released = append(released, reason)
			mu.Unlock()
			return "released", nil
		})
		worker.RegisterWorkflow(w, "Hold", holdWF)
	}

	col := &collector{}
	colSrv := httptest.NewServer(col)
	defer colSrv.Close()

	cfg := server.DefaultConfig()
	cfg.PollTimeout = 2 * time.Second
	cfg.Logger = quiet
	cfg.Retention = 3 * time.Second
	cfg.RetentionInterval = 100 * time.Millisecond
	svc := server.New(openShards(t, 3), clock.Real{}, cfg)
	svc.EnableTraceExport(server.TraceExport{Endpoint: colSrv.URL + "/v1/traces", Service: "ops-test"})
	ts := httptest.NewServer(svc.Handler())
	defer ts.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, run := range []func(context.Context){svc.RunReaper, svc.RunTaskScanner, svc.RunTimers, svc.RunRetention, svc.RunTraceExport} {
		go run(ctx)
	}
	c := client.New(ts.URL)
	w := worker.New(c, worker.Options{TaskQueue: "default", WorkerID: "ops-worker", Logger: quiet})
	register(w)
	wdone := make(chan struct{})
	go func() { _ = w.Run(ctx); close(wdone) }()
	defer func() { cancel(); <-wdone }()

	waitWork := func(n int64) {
		t.Helper()
		waitFor(t, func() bool { return started.Load() >= n })
	}
	wait := func(id string) api.RunInfo {
		t.Helper()
		wctx, wcancel := context.WithTimeout(ctx, 20*time.Second)
		defer wcancel()
		info, err := c.WaitForClose(wctx, id, 20*time.Millisecond)
		if err != nil {
			t.Fatalf("wait %s: %v", id, err)
		}
		return info
	}

	// Cancel: the workflow cleans up and closes CANCELED; Work is stopped.
	if _, err := c.StartWorkflow(ctx, "hold-cancel", "Hold", "default", "x"); err != nil {
		t.Fatal(err)
	}
	waitWork(1)
	if err := c.CancelWorkflow(ctx, "hold-cancel", "user hit stop"); err != nil {
		t.Fatal(err)
	}
	info := wait("hold-cancel")
	if info.Status != api.StatusCanceled || info.Failure == nil || info.Failure.Type != api.FailureCanceled {
		t.Fatalf("cancel: %+v", info)
	}
	mu.Lock()
	gotReleased := append([]string(nil), released...)
	mu.Unlock()
	if len(gotReleased) != 1 || gotReleased[0] != "user hit stop" {
		t.Fatalf("released = %q", gotReleased)
	}
	waitFor(t, func() bool { return stopped.Load() == 1 })

	// Terminate: closes at once; no workflow code runs, Work is stopped.
	if _, err := c.StartWorkflow(ctx, "hold-term", "Hold", "default", "x"); err != nil {
		t.Fatal(err)
	}
	waitWork(2)
	if err := c.TerminateWorkflow(ctx, "hold-term", "runaway"); err != nil {
		t.Fatal(err)
	}
	if info := wait("hold-term"); info.Status != api.StatusTerminated || info.Failure.Message != "runaway" {
		t.Fatalf("terminate: %+v", info)
	}
	waitFor(t, func() bool { return stopped.Load() == 2 })
	mu.Lock()
	if len(released) != 1 {
		t.Errorf("Release ran %d times", len(released))
	}
	mu.Unlock()
	if err := c.CancelWorkflow(ctx, "hold-term", ""); !api.IsCode(err, api.CodeNotRunning) {
		t.Fatalf("cancel after terminate: %v", err)
	}

	// Both histories replay against the code (the deploy gate).
	for _, id := range []string{"hold-cancel", "hold-term"} {
		var out strings.Builder
		if err := debugger.Main([]string{id, "-server", ts.URL}, register, nil, &out); err != nil {
			t.Fatalf("replay %s: %v\n%s", id, err, out.String())
		}
	}

	// Metrics over HTTP.
	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, line := range []string{
		`tenacity_workflows_closed_total{status="CANCELED"} 1`,
		`tenacity_workflows_closed_total{status="TERMINATED"} 1`,
		"tenacity_cancel_requests_total 1",
		"tenacity_terminations_total 1",
		`tenacity_activity_attempts_total{outcome="completed"} 1`,
	} {
		if !strings.Contains(string(b), line+"\n") {
			t.Errorf("metrics lack %q", line)
		}
	}

	// Each closed run's trace reached the collector.
	waitFor(t, func() bool {
		s := col.all()
		return strings.Contains(s, `"canceled"`) && strings.Contains(s, `"terminated"`)
	})
	if s := col.all(); !strings.Contains(s, `"ops-test"`) || !strings.Contains(s, "cancel requested") {
		t.Errorf("collector got %s", s)
	}

	// Retention deletes both runs a few seconds after they closed.
	deadline := time.Now().Add(15 * time.Second)
	for {
		_, e1 := c.Describe(ctx, "hold-cancel")
		_, e2 := c.Describe(ctx, "hold-term")
		if api.IsCode(e1, api.CodeNotFound) && api.IsCode(e2, api.CodeNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("runs not deleted: %v, %v", e1, e2)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
