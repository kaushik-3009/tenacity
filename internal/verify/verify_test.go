package verify

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

func oneActivityWF(ctx workflow.Context, _ json.RawMessage) (any, error) {
	var r string
	err := workflow.ExecuteActivity(ctx, "A", "x").Get(ctx, &r)
	return r, err
}

// setup drives one workflow to completion through the real service.
func setup(t *testing.T) (*store.SQLite, string) {
	t.Helper()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "v.db"), store.SQLiteOptions{Synchronous: "OFF"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	svc := server.New([]store.Store{st}, clock.NewFake(time.Unix(1_700_000_000, 0)), server.Config{Seed: 1})
	ctx := context.Background()
	resp, err := svc.StartWorkflow(ctx, api.StartWorkflowRequest{WorkflowID: "wf", WorkflowType: "one", TaskQueue: "q"})
	if err != nil {
		t.Fatal(err)
	}
	poll := api.PollRequest{TaskQueue: "q", WorkerID: "w"}
	step := func() {
		wt, _ := svc.PollWorkflowTask(ctx, poll)
		res, err := workflow.Replay(oneActivityWF, workflow.Info{WorkflowID: "wf", RunID: resp.RunID}, wt.History)
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.CompleteWorkflowTask(ctx, api.CompleteWorkflowTaskRequest{TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: res.SeenEventID, Commands: res.Commands}); err != nil {
			t.Fatal(err)
		}
	}
	step()
	at, _ := svc.PollActivityTask(ctx, poll)
	if err := svc.CompleteActivityTask(ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Result: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	step()
	return st, resp.RunID
}

var opts = Options{Workflows: map[string]workflow.Func{"one": oneActivityWF}, Quiescent: true}

func TestCleanHistoryPasses(t *testing.T) {
	st, _ := setup(t)
	rep, err := Check(context.Background(), []store.Store{st}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.OK() || rep.Runs != 1 || rep.Replayed != 1 || rep.ByStatus[api.StatusCompleted] != 1 {
		t.Fatalf("report = %+v", rep)
	}
}

func expectViolation(t *testing.T, st store.Store, inv, substr string) {
	t.Helper()
	rep, err := Check(context.Background(), []store.Store{st}, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range rep.Violations {
		if v.Invariant == inv && strings.Contains(v.Detail, substr) {
			return
		}
	}
	t.Fatalf("expected %s violation containing %q, got %+v", inv, substr, rep.Violations)
}

func TestDetectsEventAfterTerminal(t *testing.T) {
	st, runID := setup(t)
	_ = st.Tx(context.Background(), func(tx store.Tx) error {
		_, err := tx.AppendEvents(runID, time.Now(), []api.Event{{Type: api.EventActivityCompleted, Seq: 1}})
		return err
	})
	expectViolation(t, st, "I2", "after terminal")
	expectViolation(t, st, "I3", "already has outcome")
}

func TestDetectsStatusMismatchAndStuckRun(t *testing.T) {
	st, _ := setup(t)
	ctx := context.Background()
	// A second run that is RUNNING with no tasks: stuck at quiescence.
	_ = st.Tx(ctx, func(tx store.Tx) error {
		r := store.Run{RunID: "r2", WorkflowID: "wf2", Tenant: "d", WorkflowType: "one", TaskQueue: "q", Status: api.StatusRunning, NextEventID: 1, CreatedAt: time.Now()}
		if err := tx.InsertRun(r); err != nil {
			return err
		}
		_, err := tx.AppendEvents("r2", time.Now(), []api.Event{{Type: api.EventWorkflowStarted}})
		return err
	})
	expectViolation(t, st, "I7", "no pending task")
	// Close r2 without a terminal event: status disagrees with history.
	_ = st.Tx(ctx, func(tx store.Tx) error { return tx.CloseRun("r2", api.StatusCompleted, nil, nil, time.Now()) })
	expectViolation(t, st, "I2", "disagrees with history")
}

func TestDetectsNonDeterministicHistory(t *testing.T) {
	st, _ := setup(t)
	o := opts
	o.Workflows = map[string]workflow.Func{"one": func(ctx workflow.Context, _ json.RawMessage) (any, error) {
		return nil, workflow.ExecuteActivity(ctx, "B", "x").Get(ctx, nil) // code changed
	}}
	rep, _ := Check(context.Background(), []store.Store{st}, o)
	if len(rep.Violations) != 1 || rep.Violations[0].Invariant != "I4" {
		t.Fatalf("violations = %+v", rep.Violations)
	}
}

// A run stored in a shard its workflow ID doesn't hash to is reported (I10).
func TestDetectsRunInWrongShard(t *testing.T) {
	st0, _ := setup(t) // "wf" lives here
	st1, err := store.OpenSQLite(filepath.Join(t.TempDir(), "s1.db"), store.SQLiteOptions{Synchronous: "OFF"})
	if err != nil {
		t.Fatal(err)
	}
	defer st1.Close()
	want := store.ShardOf("wf", 2)
	shards := []store.Store{st0, st1}
	if want == 0 { // put it in the wrong position
		shards = []store.Store{st1, st0}
	}
	rep, err := Check(context.Background(), shards, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Violations) != 1 || rep.Violations[0].Invariant != "I10" {
		t.Fatalf("violations = %+v", rep.Violations)
	}
}
