package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/examples"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/debugger"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

// TestCompositionEndToEnd drives child workflows, continue-as-new and a
// schedule through a real server (4 shards) and worker (ADR-0030).
func TestCompositionEndToEnd(t *testing.T) {
	cfg := server.DefaultConfig()
	cfg.PollTimeout = 2 * time.Second
	cfg.Logger = quiet
	cfg.ScheduleInterval = 100 * time.Millisecond
	svc := server.New(openShards(t, 4), clock.Real{}, cfg)
	ts := httptest.NewServer(svc.Handler())
	defer ts.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, run := range []func(context.Context){svc.RunReaper, svc.RunTaskScanner, svc.RunTimers, svc.RunTransfers, svc.RunSchedules} {
		go run(ctx)
	}
	c := client.New(ts.URL)
	w := worker.New(c, worker.Options{TaskQueue: "default", WorkerID: "comp-worker", Logger: quiet})
	examples.Register(w)
	wdone := make(chan struct{})
	go func() { _ = w.Run(ctx); close(wdone) }()
	defer func() { cancel(); <-wdone }()

	wait := func(id string) api.RunInfo {
		t.Helper()
		wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
		defer wcancel()
		info, err := c.WaitForClose(wctx, id, 20*time.Millisecond)
		if err != nil {
			t.Fatalf("wait %s: %v", id, err)
		}
		return info
	}
	replay := func(id string) {
		t.Helper()
		var out strings.Builder
		if err := debugger.Main([]string{id, "-server", ts.URL}, examples.Register, nil, &out); err != nil {
			t.Fatalf("replay %s: %v\n%s", id, err, out.String())
		}
	}

	// Child workflows: three Greeting children, results in order.
	if _, err := c.StartWorkflow(ctx, "greet-all", "GreetAll", "default", []string{"Ada", "Bob", "Cy"}); err != nil {
		t.Fatal(err)
	}
	info := wait("greet-all")
	if info.Status != api.StatusCompleted || string(info.Result) != `["HELLO, ADA!","HELLO, BOB!","HELLO, CY!"]` {
		t.Fatalf("greet-all = %+v", info)
	}
	h, err := c.History(ctx, "greet-all")
	if err != nil {
		t.Fatal(err)
	}
	var kids []string
	for _, ev := range h.Events {
		if ev.Type == api.EventChildWorkflowCompleted {
			kids = append(kids, ev.ChildWorkflowID)
		}
	}
	if len(kids) != 3 {
		t.Fatalf("child results in parent history: %v", kids)
	}
	for _, k := range kids {
		ki, err := c.Describe(ctx, k)
		if err != nil || ki.Parent == nil || ki.Parent.WorkflowID != "greet-all" || ki.Status != api.StatusCompleted {
			t.Fatalf("child %s = %+v, %v", k, ki, err)
		}
		replay(k)
	}
	replay("greet-all")

	// Continue-as-new: Countdown 4 runs as two runs (4,3,2 then 1).
	if _, err := c.StartWorkflow(ctx, "countdown", "Countdown", "default", 4); err != nil {
		t.Fatal(err)
	}
	info = wait("countdown")
	if info.Status != api.StatusCompleted || string(info.Result) != `"liftoff"` {
		t.Fatalf("countdown = %+v", info)
	}
	h, _ = c.History(ctx, "countdown")
	if h.Events[0].ContinuedFromRunID == "" || string(h.Events[0].Input) != "1" {
		t.Fatalf("final run started = %+v", h.Events[0])
	}
	l, _ := c.List(ctx, api.StatusContinuedAsNew, 10)
	if len(l.Runs) != 1 || l.Runs[0].WorkflowID != "countdown" || l.Runs[0].RunID != h.Events[0].ContinuedFromRunID {
		t.Fatalf("continued runs = %+v", l.Runs)
	}
	replay("countdown")

	// Schedule: every second; at least two runs, each marked with it.
	if _, err := c.CreateSchedule(ctx, api.Schedule{ScheduleID: "hello", WorkflowType: "Greeting", TaskQueue: "default",
		Spec: api.ScheduleSpec{Every: time.Second}, Input: json.RawMessage(`"Sched"`)}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	var sc api.Schedule
	for {
		sc, err = c.GetSchedule(ctx, "hello")
		if err != nil {
			t.Fatal(err)
		}
		if sc.Fires-sc.Skips >= 2 && sc.LastWorkflowID != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("schedule = %+v", sc)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := c.DeleteSchedule(ctx, "hello"); err != nil {
		t.Fatal(err)
	}
	if info := wait(sc.LastWorkflowID); info.Status != api.StatusCompleted || string(info.Result) != `"HELLO, SCHED!"` {
		t.Fatalf("scheduled run = %+v", info)
	}
	h, _ = c.History(ctx, sc.LastWorkflowID)
	if h.Events[0].ScheduleID != "hello" || !strings.HasPrefix(sc.LastWorkflowID, "hello-") {
		t.Fatalf("scheduled run %s started = %+v", sc.LastWorkflowID, h.Events[0])
	}

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, line := range []string{
		"tenacity_child_workflows_started_total 3",
		"tenacity_child_results_delivered_total 3",
		`tenacity_workflows_closed_total{status="CONTINUED_AS_NEW"} 1`,
	} {
		if !strings.Contains(string(b), line+"\n") {
			t.Errorf("metrics lack %q", line)
		}
	}
}
