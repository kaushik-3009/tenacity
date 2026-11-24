package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// stubSvc records what the worker reports and serves full histories.
type stubSvc struct {
	full      []api.Event
	fetchErr  error
	completed []api.CompleteWorkflowTaskRequest
	failed    []api.FailWorkflowTaskRequest
	fetches   int
}

func (s *stubSvc) PollWorkflowTask(context.Context, api.PollRequest) (*api.WorkflowTask, error) {
	return nil, nil
}
func (s *stubSvc) CompleteWorkflowTask(_ context.Context, r api.CompleteWorkflowTaskRequest) error {
	s.completed = append(s.completed, r)
	return nil
}
func (s *stubSvc) FailWorkflowTask(_ context.Context, r api.FailWorkflowTaskRequest) error {
	s.failed = append(s.failed, r)
	return nil
}
func (s *stubSvc) WorkflowTaskHistory(context.Context, api.TaskHistoryRequest) (api.HistoryResponse, error) {
	s.fetches++
	return api.HistoryResponse{Events: s.full}, s.fetchErr
}
func (s *stubSvc) PollActivityTask(context.Context, api.PollRequest) (*api.ActivityTask, error) {
	return nil, nil
}
func (s *stubSvc) CompleteActivityTask(context.Context, api.CompleteActivityTaskRequest) error {
	return nil
}
func (s *stubSvc) FailActivityTask(context.Context, api.FailActivityTaskRequest) error { return nil }
func (s *stubSvc) RecordActivityHeartbeat(context.Context, api.HeartbeatRequest) error {
	return nil
}

type hist struct{ evs []api.Event }

func (h *hist) add(ev api.Event) *hist {
	ev.ID = int64(len(h.evs) + 1)
	ev.Time = time.Unix(1_700_000_000+ev.ID, 0).UTC()
	h.evs = append(h.evs, ev)
	return h
}

func twoSteps(w *Worker) {
	RegisterWorkflow(w, "Two", func(ctx workflow.Context, _ any) (string, error) {
		var a, b string
		if err := workflow.ExecuteActivity(ctx, "A", "x").Get(ctx, &a); err != nil {
			return "", err
		}
		if err := workflow.ExecuteActivity(ctx, "B", a).Get(ctx, &b); err != nil {
			return "", err
		}
		return b, nil
	})
}

func TestTailWithoutCacheFetchesThenContinues(t *testing.T) {
	svc := &stubSvc{}
	w := New(svc, Options{TaskQueue: "q", WorkerID: "w", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	twoSteps(w)
	h := (&hist{}).add(api.Event{Type: api.EventWorkflowStarted, Input: json.RawMessage(`null`)}).
		add(api.Event{Type: api.EventWorkflowTaskCompleted, SeenEventID: 1}).
		add(api.Event{Type: api.EventActivityScheduled, Seq: 1, ActivityName: "A", Input: json.RawMessage(`"x"`)}).
		add(api.Event{Type: api.EventActivityCompleted, Seq: 1, Result: json.RawMessage(`"a"`)})
	svc.full = h.evs
	task := func(start int64) *api.WorkflowTask {
		return &api.WorkflowTask{TaskID: 1, LeaseToken: 7, RunID: "r", WorkflowID: "wf", WorkflowType: "Two",
			History: append([]api.Event(nil), h.evs[start-1:]...), HistoryStart: start}
	}
	// A tail, but this worker has no execution for the run (e.g. restarted).
	if err := w.ProcessWorkflowTask(context.Background(), task(2)); err != nil {
		t.Fatal(err)
	}
	if svc.fetches != 1 || len(svc.completed) != 1 || svc.completed[0].Commands[0].ActivityName != "B" {
		t.Fatalf("fetches %d completed %+v", svc.fetches, svc.completed)
	}
	// The next task continues the cached execution from its tail.
	h.add(api.Event{Type: api.EventWorkflowTaskCompleted, SeenEventID: 4}).
		add(api.Event{Type: api.EventActivityScheduled, Seq: 2, ActivityName: "B", Input: json.RawMessage(`"a"`)}).
		add(api.Event{Type: api.EventActivityCompleted, Seq: 2, Result: json.RawMessage(`"b"`)})
	if err := w.ProcessWorkflowTask(context.Background(), task(5)); err != nil {
		t.Fatal(err)
	}
	st := w.StickyStats()
	last := svc.completed[len(svc.completed)-1]
	if svc.fetches != 1 || st.Hits != 1 || st.Replays != 1 || st.Fetches != 1 || last.Commands[0].Type != api.CommandCompleteWorkflow {
		t.Fatalf("stats %+v fetches %d last %+v", st, svc.fetches, last)
	}
	if st.Cached != 0 {
		t.Fatalf("a closed run stays cached: %+v", st)
	}
}

func TestFailedFetchDropsTheTask(t *testing.T) {
	svc := &stubSvc{fetchErr: api.Errorf(api.CodeStaleLease, "gone")}
	w := New(svc, Options{TaskQueue: "q", WorkerID: "w", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	twoSteps(w)
	tail := []api.Event{{ID: 2, Type: api.EventWorkflowTaskCompleted, SeenEventID: 1}}
	err := w.ProcessWorkflowTask(context.Background(), &api.WorkflowTask{TaskID: 1, LeaseToken: 7, RunID: "r",
		WorkflowType: "Two", History: tail, HistoryStart: 2})
	if err != nil || len(svc.failed) != 0 || len(svc.completed) != 0 {
		t.Fatalf("err %v failed %+v completed %+v", err, svc.failed, svc.completed)
	}
}

func TestGroupSharesOneCache(t *testing.T) {
	g := NewGroup("http://127.0.0.1:1,http://127.0.0.1:2", Options{TaskQueue: "q", WorkerID: "w"}, func(*Worker) {})
	if len(g) != 2 || g[0].cache == nil || g[0].cache != g[1].cache || !g[0].shared || !g[1].shared {
		t.Fatalf("members do not share a cache: %+v %+v", g[0].cache, g[1].cache)
	}
	solo := NewGroup("http://127.0.0.1:1", Options{TaskQueue: "q", WorkerID: "w"}, func(*Worker) {})
	if solo[0].shared {
		t.Fatal("a single worker's cache is marked shared")
	}
}
