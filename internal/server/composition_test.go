package server

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// sharded is a 4-shard service on a fake clock (ADR-0030 tests).
type sharded struct {
	t      *testing.T
	svc    *Service
	stores []store.Store
	clk    *clock.Fake
	ctx    context.Context
}

func newSharded(t *testing.T) *sharded {
	t.Helper()
	var stores []store.Store
	for i := 0; i < 4; i++ {
		st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "s.db"), store.SQLiteOptions{Synchronous: "OFF"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		stores = append(stores, st)
	}
	clk := clock.NewFake(time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC))
	return &sharded{t: t, svc: New(stores, clk, Config{Seed: 1}), stores: stores, clk: clk, ctx: context.Background()}
}

// idOnOtherShard returns an ID with prefix that lives on another shard than id.
func idOnOtherShard(id, prefix string) string {
	for i := 0; ; i++ {
		c := fmt.Sprintf("%s-%d", prefix, i)
		if store.ShardOf(c, 4) != store.ShardOf(id, 4) {
			return c
		}
	}
}

func (s *sharded) start(id, typ string) {
	s.t.Helper()
	if _, err := s.svc.StartWorkflow(s.ctx, api.StartWorkflowRequest{WorkflowID: id, WorkflowType: typ, TaskQueue: "q", Input: json.RawMessage(`1`)}); err != nil {
		s.t.Fatal(err)
	}
}

// poll returns the workflow task of id (failing if another run's comes first).
func (s *sharded) poll(id string) *api.WorkflowTask {
	s.t.Helper()
	wt, err := s.svc.PollWorkflowTask(s.ctx, api.PollRequest{TaskQueue: "q", WorkerID: "w"})
	if err != nil {
		s.t.Fatal(err)
	}
	if wt == nil || wt.WorkflowID != id {
		s.t.Fatalf("polled %+v, want a task of %s", wt, id)
	}
	return wt
}

func (s *sharded) complete(wt *api.WorkflowTask, cmds ...api.Command) error {
	return s.svc.CompleteWorkflowTask(s.ctx, api.CompleteWorkflowTaskRequest{
		TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, WorkerID: "w", SeenEventID: wt.History[len(wt.History)-1].ID, Commands: cmds})
}

func (s *sharded) mustComplete(wt *api.WorkflowTask, cmds ...api.Command) {
	s.t.Helper()
	if err := s.complete(wt, cmds...); err != nil {
		s.t.Fatal(err)
	}
}

// drain runs every shard's transfers until none are left.
func (s *sharded) drain() {
	s.t.Helper()
	for {
		n := 0
		for sh := range s.stores {
			k, err := s.svc.ProcessTransfers(s.ctx, sh)
			if err != nil {
				s.t.Fatal(err)
			}
			n += k
		}
		if n == 0 {
			return
		}
	}
}

func (s *sharded) history(id string) []api.Event {
	s.t.Helper()
	h, err := s.svc.History(s.ctx, id)
	if err != nil {
		s.t.Fatal(err)
	}
	return h.Events
}

func (s *sharded) transfers() []store.Task {
	var out []store.Task
	for _, st := range s.stores {
		l, _ := st.ListTasks(s.ctx, store.TaskFilter{})
		for _, t := range l {
			if t.Kind == store.KindTransfer {
				out = append(out, t)
			}
		}
	}
	return out
}

func startChild(seq int64, id string) api.Command {
	return api.Command{Type: api.CommandStartChildWorkflow, Seq: seq, ChildWorkflowID: id, WorkflowType: "Child", Input: json.RawMessage(`"in"`)}
}

// A parent starts a child on another shard; the child's result comes back
// to the parent as a result event, exactly once even if delivered twice.
func TestChildWorkflowAcrossShards(t *testing.T) {
	s := newSharded(t)
	child := idOnOtherShard("parent", "child")
	s.start("parent", "Parent")
	s.mustComplete(s.poll("parent"), startChild(1, child))
	if n := len(s.transfers()); n != 1 {
		t.Fatalf("%d transfer tasks after the command", n)
	}
	s.drain()
	info, err := s.svc.Describe(s.ctx, child)
	if err != nil || info.Parent == nil || info.Parent.WorkflowID != "parent" || info.Parent.Seq != 1 || info.WorkflowType != "Child" {
		t.Fatalf("child = %+v, %v", info, err)
	}
	ch := s.history(child)
	if ch[0].Parent == nil || string(ch[0].Input) != `"in"` || ch[0].TaskQueue != "q" {
		t.Fatalf("child WorkflowStarted = %+v", ch[0])
	}
	want := []api.EventType{api.EventWorkflowStarted, api.EventWorkflowTaskCompleted, api.EventChildWorkflowScheduled, api.EventChildWorkflowStarted}
	if h := s.history("parent"); !eq(types(h), want) || h[3].ChildRunID != info.RunID {
		t.Fatalf("parent history = %v", types(h))
	}

	// The child completes; the result is a transfer on the child's shard.
	s.mustComplete(s.poll(child), api.Command{Type: api.CommandCompleteWorkflow, Result: json.RawMessage(`"out"`)})
	tr := s.transfers()
	if len(tr) != 1 {
		t.Fatalf("%d transfer tasks after the child closed", len(tr))
	}
	// Deliver it twice by hand (a crash after the parent's commit), then
	// let the loop finish it.
	for range 2 {
		if err := s.svc.doTransfer(s.ctx, store.ShardOf(child, 4), tr[0]); err != nil {
			t.Fatal(err)
		}
	}
	s.drain()
	h := s.history("parent")
	if !eq(types(h), append(want, api.EventChildWorkflowCompleted)) {
		t.Fatalf("parent history = %v", types(h))
	}
	if ev := h[4]; ev.Seq != 1 || string(ev.Result) != `"out"` || ev.ChildStatus != api.StatusCompleted || ev.ChildWorkflowID != child {
		t.Fatalf("result event = %+v", ev)
	}
	if n := len(s.transfers()); n != 0 {
		t.Fatalf("%d transfer tasks left", n)
	}
	s.poll("parent") // the result woke the parent
	if s.svc.m.childrenStarted.Load() != 1 || s.svc.m.childResults.Load() != 1 {
		t.Fatalf("metrics: started %d, results %d", s.svc.m.childrenStarted.Load(), s.svc.m.childResults.Load())
	}
}

// A child whose ID has an open run fails to start; the parent hears so.
func TestChildStartConflict(t *testing.T) {
	s := newSharded(t)
	s.start("busy", "Other")
	s.poll("busy")
	s.start("parent", "Parent")
	s.mustComplete(s.poll("parent"), startChild(1, "busy"))
	s.drain()
	h := s.history("parent")
	ev := h[len(h)-1]
	if ev.Type != api.EventChildWorkflowFailed || ev.Failure == nil || ev.Failure.Type != api.FailureChildStart || ev.ChildStatus != "" {
		t.Fatalf("last parent event = %+v", ev)
	}
	s.poll("parent")
}

// A closed parent abandons its children: the child keeps running and its
// result is dropped.
func TestClosedParentAbandonsChild(t *testing.T) {
	s := newSharded(t)
	child := idOnOtherShard("parent", "child")
	s.start("parent", "Parent")
	s.mustComplete(s.poll("parent"), startChild(1, child), api.Command{Type: api.CommandCompleteWorkflow})
	s.drain()
	if info, err := s.svc.Describe(s.ctx, child); err != nil || info.Status != api.StatusRunning {
		t.Fatalf("child = %+v, %v (a recorded start still starts)", info, err)
	}
	if err := s.svc.TerminateWorkflow(s.ctx, child, api.TerminateRequest{Reason: "ops"}); err != nil {
		t.Fatal(err)
	}
	s.drain()
	if h := s.history("parent"); h[len(h)-1].Type != api.EventWorkflowCompleted {
		t.Fatalf("closed parent got %s", h[len(h)-1].Type)
	}
	if n := len(s.transfers()); n != 0 {
		t.Fatalf("%d transfer tasks left", n)
	}
}

// Terminating a child delivers a TERMINATED failure to a waiting parent.
func TestTerminatedChildFailsParentFuture(t *testing.T) {
	s := newSharded(t)
	child := idOnOtherShard("parent", "child")
	s.start("parent", "Parent")
	s.mustComplete(s.poll("parent"), startChild(1, child))
	s.drain()
	s.poll(child)
	if err := s.svc.TerminateWorkflow(s.ctx, child, api.TerminateRequest{Reason: "runaway"}); err != nil {
		t.Fatal(err)
	}
	s.drain()
	h := s.history("parent")
	ev := h[len(h)-1]
	if ev.Type != api.EventChildWorkflowFailed || ev.ChildStatus != api.StatusTerminated || ev.Failure.Message != "runaway" {
		t.Fatalf("last parent event = %+v", ev)
	}
}
