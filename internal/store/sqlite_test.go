package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

func openTest(t *testing.T) *SQLite {
	t.Helper()
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "t.db"), SQLiteOptions{Synchronous: "OFF"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

var t0 = time.Unix(1_700_000_000, 0)

func newRun(id string) Run {
	return Run{RunID: "r-" + id, WorkflowID: id, Tenant: "default", WorkflowType: "T", TaskQueue: "q", Status: api.StatusRunning, NextEventID: 1, CreatedAt: t0}
}

func TestPragmasApplied(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "p.db"), SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v, _ := s.Pragma("journal_mode"); v != "wal" {
		t.Fatalf("journal_mode = %q, want wal", v)
	}
	// synchronous: 2 = FULL
	if v, _ := s.Pragma("synchronous"); v != "2" {
		t.Fatalf("synchronous = %q, want 2 (FULL)", v)
	}
}

func TestAppendEventsContiguous(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		err := s.Tx(ctx, func(tx Tx) error {
			if err := tx.InsertRun(newRun("a")); err != nil {
				return err
			}
			for i := 0; i < 3; i++ {
				evs, err := tx.AppendEvents("r-a", t0, []api.Event{{Type: api.EventActivityScheduled}, {Type: api.EventActivityCompleted}})
				if err != nil {
					return err
				}
				if evs[0].ID != int64(2*i+1) || evs[1].ID != int64(2*i+2) {
					t.Errorf("batch %d got ids %d,%d", i, evs[0].ID, evs[1].ID)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		h, err := s.ReadHistory(ctx, "r-a")
		if err != nil {
			t.Fatal(err)
		}
		for i, ev := range h {
			if ev.ID != int64(i+1) {
				t.Fatalf("event %d has id %d (I1 violated)", i, ev.ID)
			}
		}
		r, _ := s.GetRunByWorkflowID(ctx, "a")
		if r.NextEventID != 7 {
			t.Fatalf("next_event_id = %d, want 7", r.NextEventID)
		}
	})
}

func TestTxRollbackLeavesNothing(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		boom := errors.New("boom")
		err := s.Tx(ctx, func(tx Tx) error {
			if err := tx.InsertRun(newRun("a")); err != nil {
				return err
			}
			if _, err := tx.AppendEvents("r-a", t0, []api.Event{{Type: api.EventWorkflowStarted}}); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("got %v", err)
		}
		if _, err := s.GetRunByWorkflowID(ctx, "a"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("run should not exist after rollback, got %v", err)
		}
	})
}

func TestOneOpenRunPerWorkflowID(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		if err := s.Tx(ctx, func(tx Tx) error { return tx.InsertRun(newRun("a")) }); err != nil {
			t.Fatal(err)
		}
		r2 := newRun("a")
		r2.RunID = "r-a2"
		err := s.Tx(ctx, func(tx Tx) error { return tx.InsertRun(r2) })
		if !errors.Is(err, ErrAlreadyStarted) {
			t.Fatalf("want ErrAlreadyStarted, got %v", err)
		}
		// After closing, a new run with the same workflow ID is allowed.
		if err := s.Tx(ctx, func(tx Tx) error {
			return tx.CloseRun("r-a", api.StatusCompleted, nil, nil, t0)
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.Tx(ctx, func(tx Tx) error { return tx.InsertRun(r2) }); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLeaseTokensAndExclusivity(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		run := newRun("a")
		var first, second *Task
		err := s.Tx(ctx, func(tx Tx) error {
			if err := tx.InsertRun(run); err != nil {
				return err
			}
			if _, _, err := tx.EnsureWorkflowTask(run, t0); err != nil {
				return err
			}
			// Second ensure is a no-op (I9: one workflow task per run).
			if _, _, err := tx.EnsureWorkflowTask(run, t0); err != nil {
				return err
			}
			var err error
			first, err = tx.LeaseNextTask(KindWorkflow, "q", "w1", t0, t0.Add(time.Second))
			if err != nil {
				return err
			}
			// Already leased: nothing else to lease.
			second, err = tx.LeaseNextTask(KindWorkflow, "q", "w2", t0, t0.Add(time.Second))
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if first == nil || first.LeaseToken != 1<<32 { // boot 1: tokens start at 1<<32 (ADR-0021)
			t.Fatalf("first lease = %+v", first)
		}
		if second != nil {
			t.Fatalf("task leased twice: %+v", second)
		}
		// Expire, release and re-lease: token must increase.
		err = s.Tx(ctx, func(tx Tx) error {
			exp, err := tx.ExpiredLeases(t0.Add(2*time.Second), 10)
			if err != nil {
				return err
			}
			if len(exp) != 1 {
				t.Fatalf("expired = %d", len(exp))
			}
			task := exp[0]
			task.LeaseOwner, task.LeaseExpiresAt = "", time.Time{}
			if err := tx.UpdateTask(task); err != nil {
				return err
			}
			again, err := tx.LeaseNextTask(KindWorkflow, "q", "w2", t0.Add(2*time.Second), t0.Add(3*time.Second))
			if err != nil {
				return err
			}
			if again == nil || again.LeaseToken != first.LeaseToken+1 || again.ID != first.ID {
				t.Fatalf("re-lease = %+v", again)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

// A database created before tasks.started_at and workflows.parent existed is
// upgraded in place.
func TestMigratesV1Database(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	s, err := OpenSQLite(path, SQLiteOptions{Synchronous: "OFF"})
	if err != nil {
		t.Fatal(err)
	}
	// Downgrade to the M1 shape: drop the column and reset the version.
	if _, err := s.db.Exec(`ALTER TABLE tasks DROP COLUMN started_at; ALTER TABLE workflows DROP COLUMN parent; PRAGMA user_version = 0`); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = OpenSQLite(path, SQLiteOptions{Synchronous: "OFF"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v, _ := s.Pragma("user_version"); v != fmt.Sprint(schemaVersion) {
		t.Fatalf("user_version = %s", v)
	}
	if _, err := s.ListTasks(context.Background(), TaskFilter{}); err != nil {
		t.Fatalf("query after migration: %v", err)
	}
	if _, err := s.ListRuns(context.Background(), ListFilter{}); err != nil {
		t.Fatalf("query after migration: %v", err)
	}
}

func TestClusterShardCountIsFixed(t *testing.T) {
	dir := t.TempDir()
	ss, meta, err := OpenCluster(dir, 4, SQLiteOptions{Synchronous: "OFF"})
	if err != nil || meta.NumShards != 4 || len(ss) != 4 {
		t.Fatalf("open: %v %+v", err, meta)
	}
	CloseAll(ss)
	if _, _, err := OpenCluster(dir, 8, SQLiteOptions{Synchronous: "OFF"}); err == nil {
		t.Fatal("reopening with a different shard count must fail (I10)")
	}
	ss, meta, err = OpenCluster(dir, 0, SQLiteOptions{Synchronous: "OFF"})
	if err != nil || meta.NumShards != 4 {
		t.Fatalf("reopen with 0: %v %+v", err, meta)
	}
	CloseAll(ss)
}

func TestShardOfIsStableAndSpreads(t *testing.T) {
	// Stability: a known value must never change across releases, or
	// existing data would be routed to the wrong shard.
	// Pinned values (FNV-1a 32; "" hashes to the offset basis 2166136261).
	for id, want := range map[string]int{"agent-00001": 0, "order-42": 4, "": 5} {
		if got := ShardOf(id, 16); got != want {
			t.Fatalf("ShardOf(%q, 16) = %d, want %d", id, got, want)
		}
	}
	counts := make([]int, 8)
	for i := 0; i < 8000; i++ {
		counts[ShardOf(fmt.Sprintf("wf-%d", i), 8)]++
	}
	for i, c := range counts {
		if c < 800 || c > 1200 { // expected 1000 each
			t.Fatalf("shard %d got %d of 8000: %v", i, c, counts)
		}
	}
}

func TestLeaseTaskConditions(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		run := newRun("a")
		var id int64
		_ = s.Tx(ctx, func(tx Tx) error {
			_ = tx.InsertRun(run)
			var err error
			id, _, err = tx.EnsureWorkflowTask(run, t0.Add(time.Second)) // visible at t0+1s
			return err
		})
		_ = s.Tx(ctx, func(tx Tx) error {
			if task, ok, _ := tx.LeaseTask(id, "w", t0, t0.Add(time.Minute)); task == nil || ok {
				t.Fatalf("not-yet-visible task leased: %+v %v", task, ok)
			}
			if task, ok, _ := tx.LeaseTask(id, "w", t0.Add(time.Second), t0.Add(time.Minute)); !ok || task.LeaseToken != 1<<32 {
				t.Fatalf("visible task not leased: %+v %v", task, ok)
			}
			if task, ok, _ := tx.LeaseTask(id, "w2", t0.Add(time.Second), t0.Add(time.Minute)); ok || task.LeaseOwner != "w" {
				t.Fatalf("leased twice: %+v %v", task, ok)
			}
			if task, ok, _ := tx.LeaseTask(id+999, "w", t0, t0); task != nil || ok {
				t.Fatal("missing task should return nil")
			}
			return nil
		})
	})
}

// A path with URI delimiters opens that file, not a truncated one.
func TestPathWithURIDelimiters(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a#1.db", "a#2.db", "c%41.db", "c%2541.db"} {
		s, err := OpenSQLite(filepath.Join(dir, name), SQLiteOptions{Synchronous: "OFF"})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		err = s.Tx(context.Background(), func(tx Tx) error { return tx.InsertRun(newRun("w")) })
		s.Close()
		if err != nil {
			t.Fatalf("%s: %v (shared a file with another name?)", name, err)
		}
	}
}
