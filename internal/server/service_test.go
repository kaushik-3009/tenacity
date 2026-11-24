package server

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/matching"
	"github.com/kaushik-3009/tenacity/internal/store"
)

type fixture struct {
	t   *testing.T
	svc *Service
	st  *store.SQLite
	clk *clock.Fake
	ctx context.Context
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "s.db"), store.SQLiteOptions{Synchronous: "OFF"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	clk := clock.NewFake(time.Unix(1_700_000_000, 0))
	svc := New([]store.Store{st}, clk, Config{
		Seed: 1,
		DefaultRetry: api.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 10 * time.Second, MaximumAttempts: 3,
		},
	})
	return &fixture{t: t, svc: svc, st: st, clk: clk, ctx: context.Background()}
}

func (f *fixture) start(id string) string {
	f.t.Helper()
	resp, err := f.svc.StartWorkflow(f.ctx, api.StartWorkflowRequest{WorkflowID: id, WorkflowType: "T", TaskQueue: "q", Input: json.RawMessage(`1`)})
	if err != nil {
		f.t.Fatal(err)
	}
	return resp.RunID
}

func (f *fixture) pollWF() *api.WorkflowTask {
	f.t.Helper()
	wt, err := f.svc.PollWorkflowTask(f.ctx, api.PollRequest{TaskQueue: "q", WorkerID: "w"})
	if err != nil {
		f.t.Fatal(err)
	}
	return wt
}

func (f *fixture) pollAct() *api.ActivityTask {
	f.t.Helper()
	at, err := f.svc.PollActivityTask(f.ctx, api.PollRequest{TaskQueue: "q", WorkerID: "w"})
	if err != nil {
		f.t.Fatal(err)
	}
	return at
}

func (f *fixture) scheduleOne(wt *api.WorkflowTask, seq int64) {
	f.t.Helper()
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: wt.History[len(wt.History)-1].ID,
		Commands: []api.Command{{Type: api.CommandScheduleActivity, Seq: seq, ActivityName: "A", Input: json.RawMessage(`"x"`)}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) history(id string) []api.Event {
	f.t.Helper()
	h, err := f.svc.History(f.ctx, id)
	if err != nil {
		f.t.Fatal(err)
	}
	return h.Events
}

func types(evs []api.Event) []api.EventType {
	out := make([]api.EventType, len(evs))
	for i, e := range evs {
		out[i] = e.Type
	}
	return out
}

func eq(a, b []api.EventType) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestHappyPathAndIdempotencyKey(t *testing.T) {
	f := newFixture(t)
	runID := f.start("wf1")
	f.scheduleOne(f.pollWF(), 1)
	at := f.pollAct()
	if at == nil || at.Attempt != 1 {
		t.Fatalf("activity task = %+v", at)
	}
	if want := api.IdempotencyKey("wf1", runID, 1); at.IdempotencyKey != want {
		t.Fatalf("key = %q want %q", at.IdempotencyKey, want)
	}
	if err := f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Result: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	wt := f.pollWF()
	if wt == nil {
		t.Fatal("expected workflow task after activity completion")
	}
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: wt.History[len(wt.History)-1].ID,
		Commands: []api.Command{{Type: api.CommandCompleteWorkflow, Result: json.RawMessage(`"done"`)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []api.EventType{api.EventWorkflowStarted, api.EventWorkflowTaskCompleted, api.EventActivityScheduled,
		api.EventActivityCompleted, api.EventWorkflowTaskCompleted, api.EventWorkflowCompleted}
	if got := types(f.history("wf1")); !eq(got, want) {
		t.Fatalf("history = %v", got)
	}
	info, _ := f.svc.Describe(f.ctx, "wf1")
	if info.Status != api.StatusCompleted || string(info.Result) != `"done"` {
		t.Fatalf("describe = %+v", info)
	}
}

func TestStaleLeaseRejected(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	f.scheduleOne(f.pollWF(), 1)
	at := f.pollAct()
	// Worker 1 stalls past start-to-close (default 30s); lease is reaped.
	f.clk.Advance(31 * time.Second)
	if n, err := f.svc.ReapExpiredLeases(f.ctx); err != nil || n != 1 {
		t.Fatalf("reap = %d, %v", n, err)
	}
	// Late completion from worker 1 must be fenced off (I5).
	err := f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Result: json.RawMessage(`1`)})
	if !api.IsCode(err, api.CodeStaleLease) {
		t.Fatalf("want stale_lease, got %v", err)
	}
	// After backoff, worker 2 gets attempt 2 with a new token.
	f.clk.Advance(2 * time.Second)
	at2 := f.pollAct()
	if at2 == nil || at2.Attempt != 2 || at2.LeaseToken <= at.LeaseToken || at2.IdempotencyKey != at.IdempotencyKey {
		t.Fatalf("retry task = %+v (first %+v)", at2, at)
	}
	// Old token still rejected even though the task is leased again.
	err = f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken})
	if !api.IsCode(err, api.CodeStaleLease) {
		t.Fatalf("want stale_lease for old token, got %v", err)
	}
	if err := f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: at2.TaskID, LeaseToken: at2.LeaseToken, Result: json.RawMessage(`2`)}); err != nil {
		t.Fatal(err)
	}
	completed := 0
	for _, e := range f.history("wf1") {
		if e.Type == api.EventActivityCompleted {
			completed++
		}
	}
	if completed != 1 {
		t.Fatalf("ActivityCompleted count = %d (I3)", completed)
	}
}

func TestRetryBackoffAndExhaustion(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	f.scheduleOne(f.pollWF(), 1)
	for attempt := 1; attempt <= 3; attempt++ {
		at := f.pollAct()
		if at == nil || at.Attempt != attempt {
			t.Fatalf("attempt %d: task = %+v", attempt, at)
		}
		if err := f.svc.FailActivityTask(f.ctx, api.FailActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Failure: api.Failure{Message: "boom"}}); err != nil {
			t.Fatal(err)
		}
		if attempt < 3 {
			// Not visible before the backoff elapses.
			if f.pollAct() != nil {
				t.Fatalf("attempt %d: task visible before backoff", attempt)
			}
			f.clk.Advance(Backoff(f.svc.cfg.DefaultRetry, attempt, 1))
		}
	}
	want := []api.EventType{api.EventWorkflowStarted, api.EventWorkflowTaskCompleted, api.EventActivityScheduled,
		api.EventActivityAttemptFailed, api.EventActivityAttemptFailed, api.EventActivityFailed}
	if got := types(f.history("wf1")); !eq(got, want) {
		t.Fatalf("history = %v", got)
	}
	if f.pollWF() == nil {
		t.Fatal("final failure must schedule a workflow task")
	}
}

func TestNonRetryableFailsImmediately(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	f.scheduleOne(f.pollWF(), 1)
	at := f.pollAct()
	if err := f.svc.FailActivityTask(f.ctx, api.FailActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Failure: api.Failure{Message: "bad input", NonRetryable: true}}); err != nil {
		t.Fatal(err)
	}
	h := f.history("wf1")
	if h[len(h)-1].Type != api.EventActivityFailed {
		t.Fatalf("history = %v", types(h))
	}
}

func TestBackoffMath(t *testing.T) {
	p := api.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 5 * time.Second}
	cases := []struct {
		attempt int
		jitter  float64
		want    time.Duration
	}{
		{1, 0.5, time.Second},
		{2, 0.5, 2 * time.Second},
		{3, 0.5, 4 * time.Second},
		{4, 0.5, 5 * time.Second}, // capped
		{1000, 0.5, 5 * time.Second},
		{1, 0, 800 * time.Millisecond},
		{1, 1, 1200 * time.Millisecond},
	}
	for _, c := range cases {
		if got := Backoff(p, c.attempt, c.jitter); got != c.want {
			t.Errorf("Backoff(attempt=%d, jitter=%v) = %v want %v", c.attempt, c.jitter, got, c.want)
		}
	}
}

// A result that arrives while a workflow task is in flight must cause the
// task to be re-dispatched, otherwise the workflow would never see it.
func TestResultDuringInflightWorkflowTaskRedispatches(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	wt := f.pollWF()
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: 1,
		Commands: []api.Command{
			{Type: api.CommandScheduleActivity, Seq: 1, ActivityName: "A"},
			{Type: api.CommandScheduleActivity, Seq: 2, ActivityName: "B"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	a1, a2 := f.pollAct(), f.pollAct()
	_ = f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: a1.TaskID, LeaseToken: a1.LeaseToken})
	wt2 := f.pollWF() // sees A's result
	seen := wt2.History[len(wt2.History)-1].ID
	// B completes while wt2 is in flight.
	_ = f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: a2.TaskID, LeaseToken: a2.LeaseToken})
	if err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{TaskID: wt2.TaskID, LeaseToken: wt2.LeaseToken, SeenEventID: seen}); err != nil {
		t.Fatal(err)
	}
	wt3 := f.pollWF()
	if wt3 == nil {
		t.Fatal("workflow task was not re-dispatched for the result that arrived in flight")
	}
	if wt3.History[len(wt3.History)-1].Type != api.EventWorkflowTaskCompleted {
		t.Fatalf("unexpected tail %v", types(wt3.History))
	}
}

func TestWorkflowTaskLeaseExpiryRedispatches(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	wt := f.pollWF()
	if f.pollWF() != nil {
		t.Fatal("workflow task leased twice")
	}
	f.clk.Advance(11 * time.Second)
	if _, err := f.svc.ReapExpiredLeases(f.ctx); err != nil {
		t.Fatal(err)
	}
	wt2 := f.pollWF()
	if wt2 == nil || wt2.TaskID != wt.TaskID || wt2.LeaseToken == wt.LeaseToken {
		t.Fatalf("re-lease = %+v", wt2)
	}
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: 1})
	if !api.IsCode(err, api.CodeStaleLease) {
		t.Fatalf("stale workflow completion accepted: %v", err)
	}
}

func TestTerminalClosesRunAndDropsTasks(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	wt := f.pollWF()
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: 1,
		Commands: []api.Command{
			{Type: api.CommandScheduleActivity, Seq: 1, ActivityName: "A"},
			{Type: api.CommandCompleteWorkflow, Result: json.RawMessage(`0`)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if f.pollAct() != nil {
		t.Fatal("activity task survived workflow completion")
	}
	h := f.history("wf1")
	if !api.IsTerminal(h[len(h)-1].Type) {
		t.Fatalf("terminal event not last: %v (I2)", types(h))
	}
	// Starting again with the same workflow ID now succeeds (new run).
	if _, err := f.svc.StartWorkflow(f.ctx, api.StartWorkflowRequest{WorkflowID: "wf1", WorkflowType: "T", TaskQueue: "q"}); err != nil {
		t.Fatal(err)
	}
}

func TestCommandsAfterTerminalRejected(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	wt := f.pollWF()
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: 1,
		Commands: []api.Command{
			{Type: api.CommandCompleteWorkflow},
			{Type: api.CommandScheduleActivity, Seq: 1, ActivityName: "A"},
		},
	})
	if !api.IsCode(err, api.CodeBadRequest) {
		t.Fatalf("want bad_request, got %v", err)
	}
	if len(f.history("wf1")) != 1 {
		t.Fatal("rejected completion must not append anything")
	}
}

func TestDuplicateStartRejected(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	_, err := f.svc.StartWorkflow(f.ctx, api.StartWorkflowRequest{WorkflowID: "wf1", WorkflowType: "T", TaskQueue: "q"})
	if !api.IsCode(err, api.CodeAlreadyStarted) {
		t.Fatalf("want already_started, got %v", err)
	}
}

func (f *fixture) scheduleHB(wt *api.WorkflowTask, stc, hb time.Duration) {
	f.t.Helper()
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: wt.History[len(wt.History)-1].ID,
		Commands: []api.Command{{Type: api.CommandScheduleActivity, Seq: 1, ActivityName: "A", StartToCloseTimeout: stc, HeartbeatTimeout: hb}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) reap() int {
	f.t.Helper()
	n, err := f.svc.ReapExpiredLeases(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	return n
}

func lastFailure(t *testing.T, h []api.Event) *api.Failure {
	t.Helper()
	for i := len(h) - 1; i >= 0; i-- {
		if h[i].Failure != nil {
			return h[i].Failure
		}
	}
	t.Fatalf("no failure in %v", types(h))
	return nil
}

func TestHeartbeatExtendsLeaseAndMissedHeartbeatExpires(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	f.scheduleHB(f.pollWF(), 30*time.Second, 2*time.Second)
	at := f.pollAct()
	if at.HeartbeatTimeout != 2*time.Second {
		t.Fatalf("task heartbeat timeout = %v", at.HeartbeatTimeout)
	}
	f.clk.Advance(1500 * time.Millisecond)
	if err := f.svc.RecordActivityHeartbeat(f.ctx, api.HeartbeatRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken}); err != nil {
		t.Fatal(err)
	}
	f.clk.Advance(1500 * time.Millisecond) // t=3s: without the heartbeat the lease would have expired at 2s
	if n := f.reap(); n != 0 {
		t.Fatalf("heartbeated lease reaped (%d)", n)
	}
	f.clk.Advance(time.Second) // t=4s > 1.5s+2s
	if n := f.reap(); n != 1 {
		t.Fatalf("missed heartbeat not reaped (%d)", n)
	}
	if fl := lastFailure(t, f.history("wf1")); fl.Type != api.FailureHeartbeat {
		t.Fatalf("failure = %+v", fl)
	}
	err := f.svc.RecordActivityHeartbeat(f.ctx, api.HeartbeatRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken})
	if !api.IsCode(err, api.CodeStaleLease) {
		t.Fatalf("heartbeat after expiry: want stale_lease, got %v", err)
	}
}

func TestHeartbeatCannotExceedStartToClose(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	f.scheduleHB(f.pollWF(), 5*time.Second, 2*time.Second)
	at := f.pollAct()
	for i := 0; i < 4; i++ {
		f.clk.Advance(time.Second)
		if f.reap() != 0 {
			t.Fatalf("reaped early at t=%ds", i+1)
		}
		_ = f.svc.RecordActivityHeartbeat(f.ctx, api.HeartbeatRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken})
	}
	f.clk.Advance(time.Second) // t=5s: start-to-close reached despite heartbeats
	if n := f.reap(); n != 1 {
		t.Fatalf("start-to-close not enforced (%d)", n)
	}
	if fl := lastFailure(t, f.history("wf1")); fl.Type != api.FailureTimeout {
		t.Fatalf("failure = %+v", fl)
	}
}

func TestLeasedTasksByOwner(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	f.scheduleOne(f.pollWF(), 1)
	at := f.pollAct()
	lt, err := f.svc.LeasedTasks(f.ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	if len(lt) != 1 || lt[0].TaskID != at.TaskID || lt[0].Seq != 1 || lt[0].Kind != "ACTIVITY" {
		t.Fatalf("leased = %+v", lt)
	}
	if lt, _ := f.svc.LeasedTasks(f.ctx, "nobody"); len(lt) != 0 {
		t.Fatalf("other owner sees %+v", lt)
	}
}

// A workflow task recovered from a dead worker must not queue behind tasks
// that became visible after it.
func TestReapedWorkflowTaskKeepsQueuePosition(t *testing.T) {
	f := newFixture(t)
	f.start("old")
	stuck := f.pollWF() // worker dies holding it
	f.clk.Advance(5 * time.Second)
	f.start("new") // visible later than "old"
	f.clk.Advance(6 * time.Second)
	if f.reap() != 1 {
		t.Fatal("expected the stuck workflow task to be reaped")
	}
	next := f.pollWF()
	if next == nil || next.WorkflowID != "old" || next.TaskID != stuck.TaskID {
		t.Fatalf("recovered task lost its place in the queue: got %+v", next)
	}
}

func TestShardRoutingAndGlobalTaskIDs(t *testing.T) {
	var stores []store.Store
	for i := 0; i < 4; i++ {
		st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "s.db"), store.SQLiteOptions{Synchronous: "OFF"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		stores = append(stores, st)
	}
	clk := clock.NewFake(time.Unix(1_700_000_000, 0))
	svc := New(stores, clk, Config{Seed: 1})
	ctx := context.Background()
	const n = 40
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("wf-%d", i)
		if _, err := svc.StartWorkflow(ctx, api.StartWorkflowRequest{WorkflowID: id, WorkflowType: "T", TaskQueue: "q"}); err != nil {
			t.Fatal(err)
		}
		// The run lives in exactly the shard its ID hashes to.
		for sh, st := range stores {
			_, err := st.GetRunByWorkflowID(ctx, id)
			if (sh == store.ShardOf(id, 4)) != (err == nil) {
				t.Fatalf("%s: shard %d lookup err=%v (want shard %d)", id, sh, err, store.ShardOf(id, 4))
			}
		}
	}
	// Polls drain every shard; completions route by the global task ID.
	seen := map[string]bool{}
	usedShards := map[int]bool{}
	for {
		wt, err := svc.PollWorkflowTask(ctx, api.PollRequest{TaskQueue: "q", WorkerID: "w"})
		if err != nil {
			t.Fatal(err)
		}
		if wt == nil {
			break
		}
		shard, _, err := svc.splitTaskID(wt.TaskID)
		if err != nil || shard != store.ShardOf(wt.WorkflowID, 4) {
			t.Fatalf("task %d for %s decodes to shard %d (%v)", wt.TaskID, wt.WorkflowID, shard, err)
		}
		usedShards[shard] = true
		seen[wt.WorkflowID] = true
		if err := svc.CompleteWorkflowTask(ctx, api.CompleteWorkflowTaskRequest{
			TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: 1,
			Commands: []api.Command{{Type: api.CommandCompleteWorkflow}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != n || len(usedShards) != 4 {
		t.Fatalf("drained %d workflows over shards %v", len(seen), usedShards)
	}
	if l, _ := svc.List(ctx, api.StatusCompleted, 1000); len(l.Runs) != n {
		t.Fatalf("list across shards returned %d", len(l.Runs))
	}
	// A task ID naming a shard outside the cluster is rejected, not misrouted.
	err := svc.CompleteActivityTask(ctx, api.CompleteActivityTaskRequest{TaskID: TaskID(7, 1), LeaseToken: 1})
	if !api.IsCode(err, api.CodeBadRequest) {
		t.Fatalf("want bad_request for foreign shard, got %v", err)
	}
}

// After a restart the in-memory dispatch index is empty; the startup scan
// rebuilds it from the shards, so no durable task is stranded.
func TestRestartRebuildsDispatchIndexFromShards(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	restarted := New([]store.Store{f.st}, f.clk, Config{Seed: 2})
	poll := api.PollRequest{TaskQueue: "q", WorkerID: "w"}
	if wt, _ := restarted.PollWorkflowTask(f.ctx, poll); wt != nil {
		t.Fatal("empty index served a task without a scan (test premise broken)")
	}
	n, err := restarted.ScanTasks(f.ctx)
	if err != nil || n != 1 {
		t.Fatalf("scan added %d (%v)", n, err)
	}
	if wt, _ := restarted.PollWorkflowTask(f.ctx, poll); wt == nil || wt.WorkflowID != "wf1" {
		t.Fatalf("task not dispatched after scan: %+v", wt)
	}
	if n, _ := restarted.ScanTasks(f.ctx); n != 0 {
		t.Fatalf("scan re-added a leased task (%d)", n)
	}
}

func startTenant(t *testing.T, svc *Service, tenant string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		_, err := svc.StartWorkflow(context.Background(), api.StartWorkflowRequest{
			WorkflowID: fmt.Sprintf("%s-%d", tenant, i), WorkflowType: "T", TaskQueue: "q", Tenant: tenant,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func pollOrder(t *testing.T, svc *Service, n int) string {
	t.Helper()
	var b []byte
	for i := 0; i < n; i++ {
		wt, err := svc.PollWorkflowTask(context.Background(), api.PollRequest{TaskQueue: "q", WorkerID: "w"})
		if err != nil || wt == nil {
			t.Fatalf("poll %d: %v %v", i, wt, err)
		}
		b = append(b, wt.WorkflowID[0])
	}
	return string(b)
}

func TestFairSchedulingAcrossTenantsThroughService(t *testing.T) {
	f := newFixture(t)
	startTenant(t, f.svc, "noisy", 6)
	startTenant(t, f.svc, "quiet", 2)
	if got := pollOrder(t, f.svc, 8); got != "nqnqnnnn" {
		t.Fatalf("fair dispatch order = %q", got)
	}
}

func TestFIFOModeBaseline(t *testing.T) {
	f := newFixture(t)
	svc := New([]store.Store{f.st}, f.clk, Config{Seed: 1, Scheduling: matching.FIFO})
	startTenant(t, svc, "noisy", 6)
	f.clk.Advance(time.Millisecond) // quiet arrives strictly later
	startTenant(t, svc, "quiet", 2)
	if got := pollOrder(t, svc, 8); got != "nnnnnnqq" {
		t.Fatalf("fifo dispatch order = %q", got)
	}
}

// A poll whose lease transaction fails (here: the caller's context is
// cancelled, as when a worker dies mid-poll) must put the ref back.
// Otherwise the task stays unleased in the shard but invisible to the
// matcher until the next repair scan (found in chaos: a ~9s recovery tail).
func TestFailedLeaseAttemptKeepsTaskDispatchable(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	dead, cancel := context.WithCancel(f.ctx)
	cancel()
	if wt, _ := f.svc.PollWorkflowTask(dead, api.PollRequest{TaskQueue: "q", WorkerID: "dying"}); wt != nil {
		t.Fatalf("cancelled poll leased a task: %+v", wt)
	}
	if wt := f.pollWF(); wt == nil || wt.WorkflowID != "wf1" {
		t.Fatalf("task lost after a failed lease attempt: %+v", wt)
	}
}

func (f *fixture) startTimer(wt *api.WorkflowTask, seq int64, d time.Duration) {
	f.t.Helper()
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: wt.History[len(wt.History)-1].ID,
		Commands: []api.Command{{Type: api.CommandStartTimer, Seq: seq, TimerDuration: d}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
}

func TestTimerFiresAtFireTimeAndSurvivesRestart(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	f.startTimer(f.pollWF(), 1, 10*time.Second)
	f.clk.Advance(9 * time.Second)
	if n, _ := f.svc.FireDueTimers(f.ctx); n != 0 {
		t.Fatalf("fired %d timers early", n)
	}
	// "Restart": a new service over the same shard; pending timers are rows.
	restarted := New([]store.Store{f.st}, f.clk, Config{Seed: 3})
	f.clk.Advance(time.Second)
	if n, err := restarted.FireDueTimers(f.ctx); n != 1 || err != nil {
		t.Fatalf("fired %d (%v)", n, err)
	}
	if n, _ := restarted.FireDueTimers(f.ctx); n != 0 {
		t.Fatal("timer fired twice")
	}
	h := f.history("wf1")
	last := h[len(h)-1]
	if last.Type != api.EventTimerFired || last.Seq != 1 {
		t.Fatalf("history tail = %v", types(h))
	}
	started := h[len(h)-2]
	if started.Type != api.EventTimerStarted || started.FireAt == nil || last.Time.Before(*started.FireAt) {
		t.Fatalf("fired before fire_at: started=%+v fired=%+v", started, last)
	}
	if wt, _ := restarted.PollWorkflowTask(f.ctx, api.PollRequest{TaskQueue: "q", WorkerID: "w"}); wt == nil {
		t.Fatal("firing did not schedule a workflow task")
	}
}

func TestClosingRunDeletesPendingTimers(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	wt := f.pollWF()
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: 1,
		Commands: []api.Command{
			{Type: api.CommandStartTimer, Seq: 1, TimerDuration: time.Hour},
			{Type: api.CommandCompleteWorkflow},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := f.st.CountTimers(f.ctx); n != 0 {
		t.Fatalf("%d timers left after the run closed", n)
	}
}

func TestSignalDeliveryAndClosedWorkflow(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	f.startTimer(f.pollWF(), 1, time.Hour) // workflow now waits
	if err := f.svc.SignalWorkflow(f.ctx, "wf1", api.SignalRequest{Name: "approve", Payload: json.RawMessage(`"ada"`)}); err != nil {
		t.Fatal(err)
	}
	h := f.history("wf1")
	if last := h[len(h)-1]; last.Type != api.EventSignalReceived || last.SignalName != "approve" || string(last.Input) != `"ada"` {
		t.Fatalf("tail = %+v", last)
	}
	wt := f.pollWF()
	if wt == nil {
		t.Fatal("signal did not schedule a workflow task")
	}
	if err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: wt.History[len(wt.History)-1].ID,
		Commands: []api.Command{{Type: api.CommandCompleteWorkflow}},
	}); err != nil {
		t.Fatal(err)
	}
	err := f.svc.SignalWorkflow(f.ctx, "wf1", api.SignalRequest{Name: "approve"})
	if !api.IsCode(err, api.CodeNotRunning) {
		t.Fatalf("signal to closed workflow: want not_running, got %v", err)
	}
	if err := f.svc.SignalWorkflow(f.ctx, "nope", api.SignalRequest{Name: "x"}); !api.IsCode(err, api.CodeNotFound) {
		t.Fatalf("signal to unknown workflow: want not_found, got %v", err)
	}
}

// A workflow task that tries to complete the workflow without having seen
// a signal that arrived meanwhile is rejected and re-dispatched, so the
// signal is never silently dropped.
func TestCompletionWithUnseenSignalIsRejected(t *testing.T) {
	f := newFixture(t)
	f.start("wf1")
	wt := f.pollWF() // history = [WorkflowStarted]
	if err := f.svc.SignalWorkflow(f.ctx, "wf1", api.SignalRequest{Name: "late"}); err != nil {
		t.Fatal(err)
	}
	err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: 1,
		Commands: []api.Command{{Type: api.CommandCompleteWorkflow}},
	})
	if !api.IsCode(err, api.CodeUnhandledEvents) {
		t.Fatalf("want unhandled_events, got %v", err)
	}
	if got := types(f.history("wf1")); !eq(got, []api.EventType{api.EventWorkflowStarted, api.EventSignalReceived}) {
		t.Fatalf("rejected completion changed history: %v", got)
	}
	wt2 := f.pollWF()
	if wt2 == nil || wt2.History[len(wt2.History)-1].Type != api.EventSignalReceived {
		t.Fatalf("task not re-dispatched with the signal: %+v", wt2)
	}
	if err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt2.TaskID, LeaseToken: wt2.LeaseToken, SeenEventID: 2,
		Commands: []api.Command{{Type: api.CommandCompleteWorkflow}},
	}); err != nil {
		t.Fatalf("completion after seeing the signal: %v", err)
	}
}

func TestStoreStatsCountCommits(t *testing.T) {
	f := newFixture(t)
	f.start("a")
	f.start("b")
	st := f.svc.StoreStats()
	if len(st.Shards) != 1 || st.Shards[0].Txs < 2 || st.Shards[0].Batches < 1 || st.Shards[0].Batches > st.Shards[0].Txs || st.Ops["start"] != 2 {
		t.Fatalf("stats %+v", st)
	}
}

// ADR-0023: the worker that completed a run's last workflow task gets only
// the history after the event it saw; anyone else gets everything, and a
// leased task's full history can be fetched with its lease token.
func TestStickyHistoryTails(t *testing.T) {
	f := newFixture(t)
	f.start("s1")
	poll := func(worker string, sticky bool) *api.WorkflowTask {
		wt, err := f.svc.PollWorkflowTask(f.ctx, api.PollRequest{TaskQueue: "q", WorkerID: worker, Sticky: sticky})
		if err != nil || wt == nil {
			t.Fatal(wt, err)
		}
		return wt
	}
	complete := func(wt *api.WorkflowTask, worker string, cmd api.Command) {
		err := f.svc.CompleteWorkflowTask(f.ctx, api.CompleteWorkflowTaskRequest{TaskID: wt.TaskID, LeaseToken: wt.LeaseToken,
			WorkerID: worker, SeenEventID: wt.History[len(wt.History)-1].ID, Commands: []api.Command{cmd}})
		if err != nil {
			t.Fatal(err)
		}
	}
	runAct := func() {
		at := f.pollAct()
		if err := f.svc.CompleteActivityTask(f.ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Result: json.RawMessage(`1`)}); err != nil {
			t.Fatal(err)
		}
	}
	sched := func(seq int64) api.Command {
		return api.Command{Type: api.CommandScheduleActivity, Seq: seq, ActivityName: "A", Input: json.RawMessage(`"x"`)}
	}

	wt := poll("w1", true)
	if wt.HistoryStart != 0 || len(wt.History) != 1 {
		t.Fatalf("first task: start %d, %d events", wt.HistoryStart, len(wt.History))
	}
	complete(wt, "w1", sched(1))
	runAct()

	// Same worker, sticky: the tail after event 1 (its completion onwards).
	wt = poll("w1", true)
	full := f.history("s1")
	if wt.HistoryStart != 2 || !reflect.DeepEqual(wt.History, full[1:]) || wt.History[0].Type != api.EventWorkflowTaskCompleted {
		t.Fatalf("tail: start %d, %+v", wt.HistoryStart, types(wt.History))
	}
	got, err := f.svc.WorkflowTaskHistory(f.ctx, api.TaskHistoryRequest{TaskID: wt.TaskID, LeaseToken: wt.LeaseToken})
	if err != nil || !reflect.DeepEqual(got.Events, full) {
		t.Fatalf("fetch: %v %+v", err, types(got.Events))
	}
	if _, err := f.svc.WorkflowTaskHistory(f.ctx, api.TaskHistoryRequest{TaskID: wt.TaskID, LeaseToken: wt.LeaseToken + 1}); !api.IsCode(err, api.CodeStaleLease) {
		t.Fatalf("fetch with a stale token: %v", err)
	}
	complete(wt, "w1", sched(2))
	runAct()

	// Another worker, or a worker without a cache, gets the full history.
	wt = poll("w2", true)
	if wt.HistoryStart != 0 || len(wt.History) != len(f.history("s1")) {
		t.Fatalf("other worker: start %d, %d events", wt.HistoryStart, len(wt.History))
	}
	complete(wt, "w2", api.Command{Type: api.CommandCompleteWorkflow, Result: json.RawMessage(`"ok"`)})
	if st := f.svc.StickyStats(); st.Runs != 0 || st.TailTasks != 1 || st.FullTasks != 2 || st.Fetches != 2 {
		t.Fatalf("stats %+v", st)
	}
}
