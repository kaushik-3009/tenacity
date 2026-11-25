package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/store"
)

func (f *fixture) complete(wt *api.WorkflowTask, cmds ...api.Command) error {
	f.t.Helper()
	return f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: wt.History[len(wt.History)-1].ID, Commands: cmds,
	})
}

func (f *fixture) describe(id string) api.RunInfo {
	f.t.Helper()
	info, err := f.svc.Describe(f.ctx, id)
	if err != nil {
		f.t.Fatal(err)
	}
	return info
}

// TestCancelRequestIsAResultEvent: a cancel request appends one event and
// wakes the workflow; asking again changes nothing; the workflow returning
// Canceled closes the run as CANCELED.
func TestCancelRequestIsAResultEvent(t *testing.T) {
	f := newFixture(t)
	f.start("wf")
	f.startTimer(f.pollWF(), 1, time.Hour)
	if wt := f.pollWF(); wt != nil {
		t.Fatal("workflow task before the cancel request")
	}
	for range 2 {
		if err := f.svc.CancelWorkflow(f.ctx, "wf", api.CancelRequest{Reason: "user hit stop"}); err != nil {
			t.Fatal(err)
		}
	}
	h := f.history("wf")
	want := []api.EventType{api.EventWorkflowStarted, api.EventWorkflowTaskCompleted, api.EventTimerStarted, api.EventWorkflowCancelRequested}
	if !eq(types(h), want) {
		t.Fatalf("history = %v", types(h))
	}
	if r := h[3].Failure; r == nil || r.Message != "user hit stop" || r.Type != api.FailureCanceled {
		t.Fatalf("cancel event failure = %+v", r)
	}
	if f.svc.m.cancelRequests.Load() != 1 {
		t.Fatalf("cancel requests counted %d times", f.svc.m.cancelRequests.Load())
	}
	wt := f.pollWF()
	if wt == nil {
		t.Fatal("cancel request did not schedule a workflow task")
	}
	if err := f.complete(wt, api.Command{Type: api.CommandFailWorkflow, Failure: &api.Failure{Type: api.FailureCanceled, Message: "workflow canceled"}}); err != nil {
		t.Fatal(err)
	}
	if info := f.describe("wf"); info.Status != api.StatusCanceled {
		t.Fatalf("status = %s", info.Status)
	}
	if n, _ := f.st.CountTimers(f.ctx); n != 0 {
		t.Fatalf("%d timers left", n)
	}
	if err := f.svc.CancelWorkflow(f.ctx, "wf", api.CancelRequest{}); !api.IsCode(err, api.CodeNotRunning) {
		t.Fatalf("cancel of a closed run: %v", err)
	}
}

// TestCanceledFailureWithoutRequestIsFailed: returning the Canceled failure
// type without a cancel request is an ordinary failure.
func TestCanceledFailureWithoutRequestIsFailed(t *testing.T) {
	f := newFixture(t)
	f.start("wf")
	if err := f.complete(f.pollWF(), api.Command{Type: api.CommandFailWorkflow, Failure: &api.Failure{Type: api.FailureCanceled, Message: "x"}}); err != nil {
		t.Fatal(err)
	}
	if info := f.describe("wf"); info.Status != api.StatusFailed {
		t.Fatalf("status = %s", info.Status)
	}
}

// TestCompletionThatMissedTheCancelIsRejected: a workflow task that closes
// the run without having seen a cancel request is re-dispatched, like one
// that missed a signal.
func TestCompletionThatMissedTheCancelIsRejected(t *testing.T) {
	f := newFixture(t)
	f.start("wf")
	wt := f.pollWF()
	if err := f.svc.CancelWorkflow(f.ctx, "wf", api.CancelRequest{}); err != nil {
		t.Fatal(err)
	}
	err := f.complete(wt, api.Command{Type: api.CommandCompleteWorkflow, Result: json.RawMessage(`1`)})
	if !api.IsCode(err, api.CodeUnhandledEvents) {
		t.Fatalf("err = %v", err)
	}
	if f.pollWF() == nil {
		t.Fatal("task not re-dispatched")
	}
}

// TestTerminateClosesAtOnce: terminate closes the run, deletes its tasks and
// timers, and the in-flight activity attempt loses its lease.
func TestTerminateClosesAtOnce(t *testing.T) {
	f := newFixture(t)
	f.start("wf")
	wt := f.pollWF()
	if err := f.complete(wt,
		api.Command{Type: api.CommandScheduleActivity, Seq: 1, ActivityName: "A", HeartbeatTimeout: time.Minute, StartToCloseTimeout: time.Hour},
		api.Command{Type: api.CommandStartTimer, Seq: 2, TimerDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	at := f.pollAct()
	if err := f.svc.TerminateWorkflow(f.ctx, "wf", api.TerminateRequest{Reason: "runaway agent"}); err != nil {
		t.Fatal(err)
	}
	info := f.describe("wf")
	if info.Status != api.StatusTerminated || info.Failure == nil || info.Failure.Message != "runaway agent" || info.ClosedAt == nil {
		t.Fatalf("info = %+v", info)
	}
	h := f.history("wf")
	if last := h[len(h)-1]; last.Type != api.EventWorkflowTerminated {
		t.Fatalf("last event = %s", last.Type)
	}
	tasks, _ := f.st.ListTasks(f.ctx, store.TaskFilter{})
	timers, _ := f.st.CountTimers(f.ctx)
	if len(tasks) != 0 || timers != 0 {
		t.Fatalf("%d tasks, %d timers left", len(tasks), timers)
	}
	// The worker's heartbeat now tells it to stop; its completion is refused.
	if err := f.svc.RecordActivityHeartbeat(f.ctx, api.HeartbeatRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken}); !api.IsCode(err, api.CodeStaleLease) {
		t.Fatalf("heartbeat: %v", err)
	}
	if err := f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken}); !api.IsCode(err, api.CodeStaleLease) {
		t.Fatalf("completion: %v", err)
	}
	if err := f.svc.TerminateWorkflow(f.ctx, "wf", api.TerminateRequest{}); !api.IsCode(err, api.CodeNotRunning) {
		t.Fatalf("terminate twice: %v", err)
	}
	// The workflow ID can be reused.
	f.start("wf")
}

// TestRetentionDeletesOnlyExpiredClosedRuns.
func TestRetentionDeletesOnlyExpiredClosedRuns(t *testing.T) {
	f := newFixture(t)
	f.svc.cfg.Retention = 24 * time.Hour
	closeRun := func(id string) string {
		run := f.start(id)
		if err := f.complete(f.pollWF(), api.Command{Type: api.CommandCompleteWorkflow, Result: json.RawMessage(`1`)}); err != nil {
			t.Fatal(err)
		}
		return run
	}
	oldRun := closeRun("old")
	f.start("open-old") // still running: never deleted
	f.clk.Advance(23 * time.Hour)
	closeRun("young")
	if n, err := f.svc.DeleteExpiredRuns(f.ctx); err != nil || n != 0 {
		t.Fatalf("before expiry: deleted %d, %v", n, err)
	}
	f.clk.Advance(2 * time.Hour) // old closed 25h ago, young 2h ago
	n, err := f.svc.DeleteExpiredRuns(f.ctx)
	if err != nil || n != 1 {
		t.Fatalf("deleted %d, %v", n, err)
	}
	if _, err := f.svc.Describe(f.ctx, "old"); !api.IsCode(err, api.CodeNotFound) {
		t.Fatalf("old run still there: %v", err)
	}
	if evs, err := f.st.ReadHistory(f.ctx, oldRun); err != nil || len(evs) != 0 {
		t.Fatalf("old run history: %d events, %v", len(evs), err)
	}
	for _, id := range []string{"young", "open-old"} {
		if _, err := f.svc.Describe(f.ctx, id); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
	}
	if f.svc.m.runsDeleted.Load() != 1 {
		t.Fatalf("runs deleted = %d", f.svc.m.runsDeleted.Load())
	}
}

// TestRetentionDeletesHistoryInBatches: more expired runs than one batch.
func TestRetentionDeletesHistoryInBatches(t *testing.T) {
	f := newFixture(t)
	f.svc.cfg.Retention = time.Hour
	var runIDs []string
	for i := range retentionBatch + 5 {
		id := "r" + strings.Repeat("x", i%3) + string(rune('a'+i%26)) + time.Duration(i).String()
		runIDs = append(runIDs, f.start(id))
		if err := f.svc.TerminateWorkflow(f.ctx, id, api.TerminateRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	f.clk.Advance(2 * time.Hour)
	n, err := f.svc.DeleteExpiredRuns(f.ctx)
	if err != nil || n != retentionBatch+5 {
		t.Fatalf("deleted %d, %v", n, err)
	}
	for _, r := range runIDs[:3] {
		if evs, err := f.st.ReadHistory(f.ctx, r); err != nil || len(evs) != 0 {
			t.Fatalf("history of %s: %d events, %v", r, len(evs), err)
		}
	}
	if runs, _ := f.st.ListRuns(f.ctx, store.ListFilter{Limit: 1000}); len(runs) != 0 {
		t.Fatalf("%d runs left", len(runs))
	}
}

func scrape(t *testing.T, svc *Service) string {
	t.Helper()
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("content type %q", ct)
	}
	return string(b)
}

// TestMetricsCountWhatHappened drives a few runs and checks the exposition.
func TestMetricsCountWhatHappened(t *testing.T) {
	f := newFixture(t)
	f.start("a")
	f.scheduleOne(f.pollWF(), 1)
	at := f.pollAct()
	f.clk.Advance(0)
	if err := f.svc.FailActivityTask(f.ctx, api.FailActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Failure: api.Failure{Message: "flaky"}}); err != nil {
		t.Fatal(err)
	}
	f.clk.Advance(time.Minute)
	at = f.pollAct()
	if err := f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Result: json.RawMessage(`2`)}); err != nil {
		t.Fatal(err)
	}
	if err := f.complete(f.pollWF(), api.Command{Type: api.CommandCompleteWorkflow}); err != nil {
		t.Fatal(err)
	}
	f.start("b")
	if err := f.svc.TerminateWorkflow(f.ctx, "b", api.TerminateRequest{}); err != nil {
		t.Fatal(err)
	}
	f.start("c")
	f.startTimer(f.pollWF(), 1, time.Hour)

	out := scrape(t, f.svc)
	for _, line := range []string{
		"# TYPE tenacity_workflows_started_total counter",
		"tenacity_workflows_started_total 3",
		`tenacity_workflows_closed_total{status="COMPLETED"} 1`,
		`tenacity_workflows_closed_total{status="TERMINATED"} 1`,
		`tenacity_workflows_closed_total{status="FAILED"} 0`,
		"tenacity_terminations_total 1",
		`tenacity_tasks_dispatched_total{kind="workflow"} 3`,
		`tenacity_tasks_dispatched_total{kind="activity"} 2`,
		`tenacity_activity_attempts_total{outcome="completed"} 1`,
		`tenacity_activity_attempts_total{outcome="retried"} 1`,
		`tenacity_activity_attempts_total{outcome="failed"} 0`,
		"tenacity_activity_dispatch_latency_seconds_count 2",
		`tenacity_activity_dispatch_latency_seconds_bucket{le="+Inf"} 2`,
		"tenacity_timers_pending 1",
		`tenacity_store_transactions_total{op="terminate"} 1`,
		"tenacity_metrics_shard_errors 0",
	} {
		if !strings.Contains(out, line+"\n") {
			t.Errorf("missing %q", line)
		}
	}
	if strings.Contains(out, "tenacity_trace_exports_total") {
		t.Error("trace export metrics without export enabled")
	}
	if t.Failed() {
		t.Log(out)
	}
}

// TestHistogramBuckets: bucket counts are cumulative and the sum is seconds.
func TestHistogramBuckets(t *testing.T) {
	var h histogram
	for _, d := range []time.Duration{0, 3 * time.Millisecond, 3 * time.Millisecond, 2 * time.Second, time.Hour} {
		h.observe(d)
	}
	var b strings.Builder
	p := &promWriter{w: &b}
	var cum int64
	got := map[string]int64{}
	for i, le := range latencyBuckets {
		cum += h.counts[i].Load()
		got[formatFloat(le)] = cum
	}
	if got["0.001"] != 1 || got["0.005"] != 3 || got["2.5"] != 4 || got["30"] != 4 || h.counts[len(latencyBuckets)].Load() != 1 {
		t.Fatalf("buckets %v", got)
	}
	p.sample("x", []string{"a", "q\"\\\n"}, 0.25)
	if b.String() != "x{a=\"q\\\"\\\\\\n\"} 0.25\n" {
		t.Fatalf("sample = %q", b.String())
	}
}

// TestTraceExportOnClose: closed runs are exported to the collector, in a
// batch, with the configured headers; failures are retried, then counted.
func TestTraceExportOnClose(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	var auth []string
	fail := 1
	col := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if fail > 0 {
			fail--
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		bodies = append(bodies, m)
		auth = append(auth, r.Header.Get("X-Api-Key"))
	}))
	defer col.Close()

	f := newFixture(t)
	f.svc.EnableTraceExport(TraceExport{Endpoint: col.URL + "/v1/traces", Headers: map[string]string{"X-Api-Key": "k"}, Service: "svc"})
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { f.svc.RunTraceExport(ctx); close(done) }()

	f.start("a")
	if err := f.complete(f.pollWF(), api.Command{Type: api.CommandCompleteWorkflow}); err != nil {
		t.Fatal(err)
	}
	f.start("b")
	if err := f.svc.TerminateWorkflow(f.ctx, "b", api.TerminateRequest{Reason: "stop"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for f.svc.exp.exported.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if f.svc.exp.exported.Load() != 2 || f.svc.exp.failed.Load() != 0 {
		t.Fatalf("exported %d, failed %d", f.svc.exp.exported.Load(), f.svc.exp.failed.Load())
	}
	mu.Lock()
	b, _ := json.Marshal(bodies)
	gotAuth := append([]string(nil), auth...)
	mu.Unlock()
	s := string(b)
	for _, want := range []string{`"svc"`, `"tenacity.workflow.status"`, `"terminated"`, `"completed"`} {
		if !strings.Contains(s, want) {
			t.Errorf("payload lacks %s: %s", want, s)
		}
	}
	for _, a := range gotAuth {
		if a != "k" {
			t.Errorf("header = %q", a)
		}
	}
	out := scrape(t, f.svc)
	if !strings.Contains(out, `tenacity_trace_exports_total{result="exported"} 2`) {
		t.Errorf("metrics: %s", out)
	}
	cancel()
	<-done
}

// TestTraceExportQueueFullDrops: a full queue drops runs instead of
// blocking the transaction path.
func TestTraceExportQueueFullDrops(t *testing.T) {
	f := newFixture(t)
	f.svc.EnableTraceExport(TraceExport{Endpoint: "http://127.0.0.1:1/v1/traces", QueueSize: 1})
	for _, id := range []string{"a", "b", "c"} {
		f.start(id)
		if err := f.svc.TerminateWorkflow(f.ctx, id, api.TerminateRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	if f.svc.exp.dropped.Load() != 2 || len(f.svc.exp.queue) != 1 {
		t.Fatalf("dropped %d, queued %d", f.svc.exp.dropped.Load(), len(f.svc.exp.queue))
	}
}
