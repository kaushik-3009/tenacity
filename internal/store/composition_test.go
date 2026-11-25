package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// TestParentEventsOfTypeAndTransfers: runs keep their parent reference,
// EventsOfType filters by type, and transfer tasks (no run ID) survive
// their run's DeleteRunTasks and DeleteRun (ADR-0030).
func TestParentEventsOfTypeAndTransfers(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		t0 := time.Unix(1_700_000_000, 0)
		p := &api.ParentRef{WorkflowID: "parent", RunID: "prun", Seq: 3}
		var transferID int64
		err := s.Tx(ctx, func(tx Tx) error {
			if err := tx.InsertRun(Run{RunID: "r1", WorkflowID: "kid", Tenant: "default", WorkflowType: "T", TaskQueue: "q",
				Status: api.StatusRunning, NextEventID: 1, CreatedAt: t0, Parent: p}); err != nil {
				return err
			}
			if _, err := tx.AppendEvents("r1", t0, []api.Event{{Type: api.EventWorkflowStarted},
				{Type: api.EventChildWorkflowCompleted, Seq: 1}, {Type: api.EventSignalReceived}, {Type: api.EventChildWorkflowFailed, Seq: 2}}); err != nil {
				return err
			}
			evs, err := tx.EventsOfType("r1", []api.EventType{api.EventChildWorkflowCompleted, api.EventChildWorkflowFailed})
			if err != nil {
				return err
			}
			if len(evs) != 2 || evs[0].Seq != 1 || evs[1].Seq != 2 || evs[1].ID != 4 {
				t.Errorf("EventsOfType = %+v", evs)
			}
			transferID, err = tx.InsertTask(Task{Kind: KindTransfer, TaskQueue: "transfer", Tenant: "default",
				Attempt: 1, VisibleAt: t0, Payload: json.RawMessage(`{"kind":"x"}`), CreatedAt: t0})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		r, err := s.GetRunByWorkflowID(ctx, "kid")
		if err != nil || r.Parent == nil || *r.Parent != *p || r.Info().Parent == nil {
			t.Fatalf("run = %+v, %v", r, err)
		}
		err = s.Tx(ctx, func(tx Tx) error {
			if err := tx.CloseRun("r1", api.StatusCompleted, nil, nil, t0); err != nil {
				return err
			}
			if err := tx.DeleteRunTasks("r1"); err != nil {
				return err
			}
			return tx.DeleteRun("r1")
		})
		if err != nil {
			t.Fatal(err)
		}
		err = s.Tx(ctx, func(tx Tx) error {
			task, err := tx.LeaseNextTask(KindTransfer, "transfer", "loop", t0, t0.Add(time.Minute))
			if err != nil {
				return err
			}
			if task == nil || task.ID != transferID || task.RunID != "" {
				t.Errorf("transfer task = %+v", task)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestSchedulesStore(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		t0 := time.Unix(1_700_000_000, 0).UTC()
		at := func(d time.Duration) *time.Time { x := t0.Add(d); return &x }
		put := func(sc api.Schedule) {
			t.Helper()
			if err := s.Tx(ctx, func(tx Tx) error { return tx.PutSchedule(sc) }); err != nil {
				t.Fatal(err)
			}
		}
		put(api.Schedule{ScheduleID: "b", Spec: api.ScheduleSpec{Every: time.Minute}, WorkflowType: "T", TaskQueue: "q", NextFireAt: at(2 * time.Minute)})
		put(api.Schedule{ScheduleID: "a", Spec: api.ScheduleSpec{Cron: "* * * * *"}, WorkflowType: "T", TaskQueue: "q", NextFireAt: at(time.Minute)})
		put(api.Schedule{ScheduleID: "c", WorkflowType: "T", TaskQueue: "q", NextFireAt: at(0), Paused: true})

		due := func(now time.Duration) []string {
			t.Helper()
			var ids []string
			err := s.Tx(ctx, func(tx Tx) error {
				l, err := tx.DueSchedules(t0.Add(now), 10)
				for _, sc := range l {
					ids = append(ids, sc.ScheduleID)
				}
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			return ids
		}
		if got := due(0); len(got) != 0 {
			t.Fatalf("due at 0 = %v (paused c must not be due)", got)
		}
		if got := due(5 * time.Minute); len(got) != 2 || got[0] != "a" || got[1] != "b" {
			t.Fatalf("due at 5m = %v", got)
		}
		// Replace: b fires later now, with new counters.
		put(api.Schedule{ScheduleID: "b", Spec: api.ScheduleSpec{Every: time.Minute}, WorkflowType: "T", TaskQueue: "q", NextFireAt: at(time.Hour), Fires: 7})
		if got := due(5 * time.Minute); len(got) != 1 || got[0] != "a" {
			t.Fatalf("due after replace = %v", got)
		}
		l, err := s.ListSchedules(ctx)
		if err != nil || len(l) != 3 || l[0].ScheduleID != "a" || l[1].Fires != 7 || !l[2].Paused || l[0].Spec.Cron != "* * * * *" {
			t.Fatalf("list = %+v, %v", l, err)
		}
		err = s.Tx(ctx, func(tx Tx) error {
			if err := tx.DeleteSchedule("a"); err != nil {
				return err
			}
			if _, err := tx.GetSchedule("a"); !errors.Is(err, ErrNotFound) {
				t.Errorf("get deleted: %v", err)
			}
			if err := tx.DeleteSchedule("a"); !errors.Is(err, ErrNotFound) {
				t.Errorf("delete twice: %v", err)
			}
			got, err := tx.GetSchedule("b")
			if err != nil || got.Fires != 7 || !got.NextFireAt.Equal(t0.Add(time.Hour)) {
				t.Errorf("get b = %+v, %v", got, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}
