package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// TestDeleteRunAndClosedBefore: ListRuns with ClosedBefore finds closed runs
// oldest-closed first; DeleteRun removes a closed run with its history,
// tasks and timers, and refuses an open one (ADR-0029).
func TestDeleteRunAndClosedBefore(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		t0 := time.Unix(1_700_000_000, 0)
		mk := func(id string, closeAt time.Duration) {
			t.Helper()
			err := s.Tx(ctx, func(tx Tx) error {
				r := Run{RunID: id, WorkflowID: "wf-" + id, Tenant: "default", WorkflowType: "T", TaskQueue: "q",
					Status: api.StatusRunning, NextEventID: 1, CreatedAt: t0}
				if err := tx.InsertRun(r); err != nil {
					return err
				}
				if _, err := tx.AppendEvents(id, t0, []api.Event{{Type: api.EventWorkflowStarted}, {Type: api.EventSignalReceived, SignalName: "s"}}); err != nil {
					return err
				}
				if err := tx.InsertTimer(Timer{RunID: id, Seq: 1, FireAt: t0.Add(time.Hour)}); err != nil {
					return err
				}
				if _, err := tx.InsertTask(Task{Kind: KindActivity, TaskQueue: "q", Tenant: "default", RunID: id, WorkflowID: r.WorkflowID,
					ScheduledEventID: 1, Attempt: 1, VisibleAt: t0, CreatedAt: t0}); err != nil {
					return err
				}
				if closeAt < 0 {
					return nil
				}
				return tx.CloseRun(id, api.StatusCompleted, nil, nil, t0.Add(closeAt))
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		mk("late", 3*time.Hour)
		mk("early", time.Hour)
		mk("open", -1)

		got, err := s.ListRuns(ctx, ListFilter{ClosedBefore: t0.Add(4 * time.Hour), Limit: 10})
		if err != nil || len(got) != 2 || got[0].RunID != "early" || got[1].RunID != "late" {
			t.Fatalf("closed before +4h: %v %+v", err, got)
		}
		if got, _ := s.ListRuns(ctx, ListFilter{ClosedBefore: t0.Add(2 * time.Hour), Limit: 10}); len(got) != 1 || got[0].RunID != "early" {
			t.Fatalf("closed before +2h: %+v", got)
		}

		err = s.Tx(ctx, func(tx Tx) error { return tx.DeleteRun("open") })
		if !errors.Is(err, ErrConflict) {
			t.Fatalf("delete open run: %v", err)
		}
		if err := s.Tx(ctx, func(tx Tx) error { return tx.DeleteRun("early") }); err != nil {
			t.Fatal(err)
		}
		err = s.Tx(ctx, func(tx Tx) error { return tx.DeleteRun("early") })
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("delete twice: %v", err)
		}
		if h, err := s.ReadHistory(ctx, "early"); err != nil || len(h) != 0 {
			t.Fatalf("history left: %d %v", len(h), err)
		}
		if ts, _ := s.ListTasks(ctx, TaskFilter{RunID: "early"}); len(ts) != 0 {
			t.Fatalf("%d tasks left", len(ts))
		}
		if tm, _ := s.ListTimers(ctx, "early"); len(tm) != 0 {
			t.Fatalf("%d timers left", len(tm))
		}
		// The others are untouched.
		if h, _ := s.ReadHistory(ctx, "late"); len(h) != 2 {
			t.Fatalf("late history = %d events", len(h))
		}
		if _, err := s.GetRunByWorkflowID(ctx, "wf-open"); err != nil {
			t.Fatal(err)
		}
	})
}
