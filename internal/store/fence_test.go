package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func insertTask(s Store, run string) (int64, error) {
	var id int64
	err := s.Tx(context.Background(), func(tx Tx) error {
		var err error
		id, err = tx.InsertTask(Task{Kind: KindActivity, TaskQueue: "q", Tenant: "t", RunID: run, WorkflowID: run, VisibleAt: t0, CreatedAt: t0})
		return err
	})
	return id, err
}

func TestUnfencedHandleIsUnchanged(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		if _, err := insertTask(s, "r"); err != nil {
			t.Fatal(err)
		}
		if e, o, err := s.Ownership(context.Background()); err != nil || e != 0 || o != "" {
			t.Fatalf("fresh shard ownership = %d %q %v", e, o, err)
		}
	})
}

// Two nodes open the same shard (shared storage). After B acquires a higher
// epoch, A's transactions fail with ErrFenced and write nothing.
func TestDeposedOwnerIsFenced(t *testing.T) {
	forBackends(t, func(t *testing.T, open shardOpener) {
		ctx := context.Background()
		a, b := open(t, false), open(t, false)
		if err := a.Acquire(ctx, "node-a", 1); err != nil {
			t.Fatal(err)
		}
		if _, err := insertTask(a, "a1"); err != nil {
			t.Fatal(err)
		}
		if err := b.Acquire(ctx, "node-b", 2); err != nil {
			t.Fatal(err)
		}
		if _, err := insertTask(a, "a2"); !errors.Is(err, ErrFenced) {
			t.Fatalf("deposed owner's write: err = %v, want ErrFenced", err)
		}
		if _, err := insertTask(b, "b1"); err != nil {
			t.Fatal(err)
		}
		tasks, _ := b.ListTasks(ctx, TaskFilter{})
		var runs []string
		for _, tk := range tasks {
			runs = append(runs, tk.RunID)
		}
		if fmt.Sprint(runs) != "[a1 b1]" {
			t.Fatalf("persisted %v, want [a1 b1]", runs)
		}
	})
}

func TestAcquireRules(t *testing.T) {
	eachBackend(t, func(t *testing.T, s testShard) {
		ctx := context.Background()
		if err := s.Acquire(ctx, "n1", 0); err == nil {
			t.Fatal("epoch 0 accepted")
		}
		if err := s.Acquire(ctx, "n1", 5); err != nil {
			t.Fatal(err)
		}
		if err := s.Acquire(ctx, "n1", 5); err != nil {
			t.Fatalf("idempotent re-acquire (same owner, same epoch) failed: %v", err)
		}
		if err := s.Acquire(ctx, "n2", 5); !errors.Is(err, ErrFenced) {
			t.Fatalf("same epoch, other owner: %v", err)
		}
		if err := s.Acquire(ctx, "n2", 4); !errors.Is(err, ErrFenced) {
			t.Fatalf("lower epoch: %v", err)
		}
		if e, o, _ := s.Ownership(ctx); e != 5 || o != "n1" {
			t.Fatalf("ownership = %d %q", e, o)
		}
	})
}

// A restarted owner reopens the shard and re-acquires at the epoch it holds.
func TestReacquireAfterRestart(t *testing.T) {
	forBackends(t, func(t *testing.T, open shardOpener) {
		ctx := context.Background()
		s1 := open(t, false)
		if err := s1.Acquire(ctx, "n1", 3); err != nil {
			t.Fatal(err)
		}
		s1.Close()
		s2 := open(t, false)
		if err := s2.Acquire(ctx, "n1", 3); err != nil {
			t.Fatal(err)
		}
		if _, err := insertTask(s2, "r"); err != nil {
			t.Fatal(err)
		}
	})
}

// Race the deposed owner's writes against the takeover: no write of the old
// owner may commit after the new owner's first write. Task IDs increase in
// the order the inserts ran; an insert of the old owner that ran after the
// takeover would get a higher ID than the new owner's.
func TestFencingUnderConcurrentTakeover(t *testing.T) {
	for round := 0; round < 5; round++ {
		forBackends(t, func(t *testing.T, open shardOpener) {
			ctx := context.Background()
			a, b := open(t, false), open(t, false)
			if err := a.Acquire(ctx, "a", 1); err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			var aIDs []int64
			attempts, fenced := 0, 0
			var wg sync.WaitGroup
			stop := make(chan struct{})
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					id, err := insertTask(a, "a")
					mu.Lock()
					attempts++
					switch {
					case err == nil:
						aIDs = append(aIDs, id)
					case errors.Is(err, ErrFenced):
						fenced++
					default:
						t.Error(err)
					}
					mu.Unlock()
					time.Sleep(50 * time.Microsecond) // let the other handle get the write lock
				}
			}()
			snapshot := func() (int, int) { mu.Lock(); defer mu.Unlock(); return len(aIDs), attempts }
			for n, _ := snapshot(); n < 5+3*round; n, _ = snapshot() {
				time.Sleep(time.Millisecond)
			}
			if err := b.Acquire(ctx, "b", 2); err != nil {
				t.Fatal(err)
			}
			bID, err := insertTask(b, "b")
			if err != nil {
				t.Fatal(err)
			}
			// Let the deposed owner keep trying for a bounded number of attempts
			// (bounded, so a broken fence fails the test instead of hanging it).
			_, base := snapshot()
			deadline := time.Now().Add(10 * time.Second)
			for _, n := snapshot(); n < base+20 && time.Now().Before(deadline); _, n = snapshot() {
				time.Sleep(time.Millisecond)
			}
			close(stop)
			wg.Wait()
			for _, id := range aIDs {
				if id > bID {
					t.Fatalf("round %d: deposed owner committed task %d after new owner's task %d", round, id, bID)
				}
			}
			if fenced == 0 {
				t.Fatalf("round %d: deposed owner was never fenced (%d attempts)", round, attempts)
			}
		})
	}
}

func TestRequireFenceRefusesUnacquiredWrites(t *testing.T) {
	forBackends(t, func(t *testing.T, open shardOpener) {
		s := open(t, true)
		if _, err := insertTask(s, "r"); !errors.Is(err, ErrFenced) {
			t.Fatalf("write before Acquire: %v", err)
		}
		if err := s.Acquire(context.Background(), "n1", 1); err != nil {
			t.Fatal(err)
		}
		if _, err := insertTask(s, "r"); err != nil {
			t.Fatal(err)
		}
	})
}
