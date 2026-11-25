package server

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// Continue-as-new closes the run and starts the next one atomically; the
// next run inherits the parent, so the child's final result still arrives.
func TestContinueAsNew(t *testing.T) {
	s := newSharded(t)
	child := idOnOtherShard("parent", "child")
	cshard := s.stores[store.ShardOf(child, 4)]
	s.start("parent", "Parent")
	s.mustComplete(s.poll("parent"), startChild(1, child))
	s.drain()
	wt := s.poll(child)
	first := wt.RunID
	s.mustComplete(wt, api.Command{Type: api.CommandStartTimer, Seq: 1, TimerDuration: time.Hour})
	if err := s.svc.SignalWorkflow(s.ctx, child, api.SignalRequest{Name: "more"}); err != nil {
		t.Fatal(err)
	}
	s.mustComplete(s.poll(child), api.Command{Type: api.CommandContinueAsNew, Input: json.RawMessage(`5`)})

	old, err := cshard.ListRuns(s.ctx, store.ListFilter{Status: api.StatusContinuedAsNew})
	if err != nil || len(old) != 1 || old[0].RunID != first {
		t.Fatalf("continued runs = %+v, %v", old, err)
	}
	if n, _ := cshard.CountTimers(s.ctx); n != 0 {
		t.Fatalf("%d timers left on the old run", n)
	}
	info, _ := s.svc.Describe(s.ctx, child)
	if info.Status != api.StatusRunning || info.RunID == first || info.Parent == nil || info.Parent.WorkflowID != "parent" {
		t.Fatalf("next run = %+v", info)
	}
	oldHist, _ := cshard.ReadHistory(s.ctx, first)
	if last := oldHist[len(oldHist)-1]; last.Type != api.EventWorkflowContinuedAsNew || last.NewRunID != info.RunID || last.WorkflowType != "Child" {
		t.Fatalf("old run's last event = %+v", last)
	}
	h := s.history(child)
	if len(h) != 1 || h[0].ContinuedFromRunID != first || string(h[0].Input) != `5` || h[0].Parent == nil {
		t.Fatalf("next run history = %+v", h)
	}
	s.drain()
	if ph := s.history("parent"); ph[len(ph)-1].Type != api.EventChildWorkflowStarted {
		t.Fatalf("continue-as-new told the parent: %v", types(ph))
	}
	s.mustComplete(s.poll(child), api.Command{Type: api.CommandCompleteWorkflow, Result: json.RawMessage(`"done"`)})
	s.drain()
	ph := s.history("parent")
	if ev := ph[len(ph)-1]; ev.Type != api.EventChildWorkflowCompleted || ev.ChildRunID != info.RunID || string(ev.Result) != `"done"` {
		t.Fatalf("parent's last event = %+v", ev)
	}
	if got := s.svc.m.closed[4].Load(); got != 1 {
		t.Fatalf("CONTINUED_AS_NEW closes counted %d", got)
	}
}

// A run cannot continue as new past a signal it has not seen.
func TestContinueAsNewWaitsForUnseenSignals(t *testing.T) {
	s := newSharded(t)
	s.start("loop", "Loop")
	wt := s.poll("loop")
	if err := s.svc.SignalWorkflow(s.ctx, "loop", api.SignalRequest{Name: "late"}); err != nil {
		t.Fatal(err)
	}
	err := s.complete(wt, api.Command{Type: api.CommandContinueAsNew, Input: json.RawMessage(`1`)})
	if !api.IsCode(err, api.CodeUnhandledEvents) {
		t.Fatalf("err = %v", err)
	}
	if info, _ := s.svc.Describe(s.ctx, "loop"); info.Status != api.StatusRunning || info.RunID != wt.RunID {
		t.Fatalf("run = %+v", info)
	}
}

func TestSchedules(t *testing.T) {
	s := newSharded(t)
	ctx := s.ctx
	for _, bad := range []api.Schedule{
		{ScheduleID: "x", WorkflowType: "T", TaskQueue: "q"},
		{ScheduleID: "x", WorkflowType: "T", TaskQueue: "q", Spec: api.ScheduleSpec{Cron: "61 * * * *"}},
		{ScheduleID: "x", WorkflowType: "T", TaskQueue: "q", Spec: api.ScheduleSpec{Every: time.Minute}, Overlap: "sometimes"},
		{WorkflowType: "T", TaskQueue: "q", Spec: api.ScheduleSpec{Every: time.Minute}},
	} {
		if _, err := s.svc.CreateSchedule(ctx, bad); !api.IsCode(err, api.CodeBadRequest) {
			t.Errorf("%+v: %v", bad, err)
		}
	}
	sc, err := s.svc.CreateSchedule(ctx, api.Schedule{ScheduleID: "tick", WorkflowType: "T", TaskQueue: "q",
		Spec: api.ScheduleSpec{Every: time.Minute}, Input: json.RawMessage(`{"n":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 11, 25, 10, 1, 0, 0, time.UTC)
	if sc.NextFireAt == nil || !sc.NextFireAt.Equal(t0) || sc.Overlap != api.OverlapSkip {
		t.Fatalf("created = %+v", sc)
	}
	if _, err := s.svc.CreateSchedule(ctx, sc); !api.IsCode(err, api.CodeAlreadyStarted) {
		t.Fatalf("duplicate: %v", err)
	}
	if n, _ := s.svc.FireDueSchedules(ctx); n != 0 {
		t.Fatalf("fired %d before due", n)
	}

	// Due: one run, named after the fire time, marked with the schedule.
	s.clk.Advance(time.Minute)
	if n, _ := s.svc.FireDueSchedules(ctx); n != 1 {
		t.Fatalf("fired %d", n)
	}
	s.drain()
	id1 := "tick-20261125T100100Z"
	h := s.history(id1)
	if h[0].ScheduleID != "tick" || string(h[0].Input) != `{"n":1}` {
		t.Fatalf("scheduled run started = %+v", h[0])
	}
	got, _ := s.svc.GetSchedule(ctx, "tick")
	if got.Fires != 1 || got.LastWorkflowID != id1 || !got.NextFireAt.Equal(t0.Add(time.Minute)) {
		t.Fatalf("after first fire = %+v", got)
	}

	// Due again 3 minutes later while the run is open: one fire (missed ones
	// collapse), skipped by the overlap policy.
	s.clk.Advance(3 * time.Minute)
	if n, _ := s.svc.FireDueSchedules(ctx); n != 1 {
		t.Fatalf("fired %d after a gap", n)
	}
	s.drain()
	got, _ = s.svc.GetSchedule(ctx, "tick")
	if got.Fires != 2 || got.Skips != 1 || got.LastWorkflowID != id1 || !got.NextFireAt.Equal(t0.Add(4*time.Minute)) {
		t.Fatalf("after skipped fire = %+v", got)
	}
	if _, err := s.svc.Describe(ctx, "tick-20261125T100200Z"); !api.IsCode(err, api.CodeNotFound) {
		t.Fatalf("skipped fire started a run: %v", err)
	}

	// Paused: nothing fires. Resumed and triggered after the run closed: runs.
	if err := s.svc.PauseSchedule(ctx, "tick", true); err != nil {
		t.Fatal(err)
	}
	s.clk.Advance(5 * time.Minute)
	if n, _ := s.svc.FireDueSchedules(ctx); n != 0 {
		t.Fatalf("paused schedule fired %d", n)
	}
	s.mustComplete(s.poll(id1), api.Command{Type: api.CommandCompleteWorkflow})
	if err := s.svc.PauseSchedule(ctx, "tick", false); err != nil {
		t.Fatal(err)
	}
	id2, err := s.svc.TriggerSchedule(ctx, "tick")
	if err != nil {
		t.Fatal(err)
	}
	s.drain()
	if info, err := s.svc.Describe(ctx, id2); err != nil || info.Status != api.StatusRunning {
		t.Fatalf("triggered run %s = %+v, %v", id2, info, err)
	}
	if l, _ := s.svc.ListSchedules(ctx); len(l) != 1 || l[0].LastWorkflowID != id2 || l[0].Fires != 3 {
		t.Fatalf("list = %+v", l)
	}
	if err := s.svc.DeleteSchedule(ctx, "tick"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.svc.GetSchedule(ctx, "tick"); !api.IsCode(err, api.CodeNotFound) {
		t.Fatalf("get after delete: %v", err)
	}
	if s.svc.m.scheduleFires.Load() != 2 || s.svc.m.scheduleSkips.Load() != 1 {
		t.Fatalf("metrics: fires %d skips %d", s.svc.m.scheduleFires.Load(), s.svc.m.scheduleSkips.Load())
	}
}

// Cron schedules fire at the expression's times; "allow" starts runs even
// while the previous one is open.
func TestCronScheduleAllowOverlap(t *testing.T) {
	s := newSharded(t)
	if _, err := s.svc.CreateSchedule(s.ctx, api.Schedule{ScheduleID: "q15", WorkflowType: "T", TaskQueue: "q",
		Spec: api.ScheduleSpec{Cron: "*/15 * * * *"}, Overlap: api.OverlapAllow}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		s.clk.Advance(15 * time.Minute)
		if _, err := s.svc.FireDueSchedules(s.ctx); err != nil {
			t.Fatal(err)
		}
		s.drain()
	}
	for _, id := range []string{"q15-20261125T101500Z", "q15-20261125T103000Z"} {
		if info, err := s.svc.Describe(s.ctx, id); err != nil || info.Status != api.StatusRunning {
			t.Fatalf("%s = %+v, %v", id, info, err)
		}
	}
}

// Cluster mode refuses schedules and fails child starts at once.
func TestCompositionInClusterMode(t *testing.T) {
	s := newSharded(t)
	s.svc.EnableCluster(nil)
	for i := range s.stores {
		if err := s.svc.SetServing(s.ctx, i, true); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.svc.CreateSchedule(s.ctx, api.Schedule{ScheduleID: "x", WorkflowType: "T", TaskQueue: "q",
		Spec: api.ScheduleSpec{Every: time.Minute}}); !api.IsCode(err, api.CodeBadRequest) {
		t.Fatalf("schedule in cluster mode: %v", err)
	}
	s.start("parent", "Parent")
	s.mustComplete(s.poll("parent"), startChild(1, "kid"))
	h := s.history("parent")
	if ev := h[len(h)-1]; ev.Type != api.EventChildWorkflowFailed || ev.Failure.Type != api.FailureChildStart {
		t.Fatalf("last event = %+v", ev)
	}
	if n := len(s.transfers()); n != 0 {
		t.Fatalf("%d transfers in cluster mode", n)
	}
	s.poll("parent") // woken to see the failure
}

// A transfer whose loop died mid-step is released by the reaper.
func TestReaperReleasesTransfer(t *testing.T) {
	s := newSharded(t)
	s.start("parent", "Parent")
	s.mustComplete(s.poll("parent"), startChild(1, idOnOtherShard("parent", "child")))
	shard := store.ShardOf("parent", 4)
	err := s.stores[shard].Tx(s.ctx, func(tx store.Tx) error {
		_, err := tx.LeaseNextTask(store.KindTransfer, transferQueue, "dead", s.clk.Now(), s.clk.Now().Add(transferLease))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := s.svc.ProcessTransfers(s.ctx, shard); n != 0 {
		t.Fatalf("processed %d leased transfers", n)
	}
	s.clk.Advance(transferLease + time.Second)
	if n, err := s.svc.ReapExpiredLeases(s.ctx); n != 1 || err != nil {
		t.Fatalf("reaped %d, %v", n, err)
	}
	if n, _ := s.svc.ReapExpiredLeases(s.ctx); n != 0 {
		t.Fatalf("reaped the same lease again: %d", n)
	}
	s.drain()
	if h := s.history("parent"); h[len(h)-1].Type != api.EventChildWorkflowStarted {
		t.Fatalf("parent = %v", types(h))
	}
}
