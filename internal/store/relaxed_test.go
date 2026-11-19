package store

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func openFull(t *testing.T, path string, opts SQLiteOptions) *SQLite {
	t.Helper()
	opts.Synchronous = "FULL"
	s, err := OpenSQLite(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func syncLevel(t *testing.T, s *SQLite) string {
	t.Helper()
	v, err := s.Pragma("synchronous")
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// A lease committed without fsync can be lost to a power failure, which
// rolls its token back. The next boot must never hand out that token again.
func TestLeaseTokensRiseAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "b.db")
	s := openFull(t, path, SQLiteOptions{})
	ctx := context.Background()
	run := newRun("a")
	var first *Task
	err := s.TxRelaxed(ctx, func(tx Tx) error {
		if err := tx.InsertRun(run); err != nil {
			return err
		}
		if _, _, err := tx.EnsureWorkflowTask(run, t0); err != nil {
			return err
		}
		var err error
		first, err = tx.LeaseNextTask(KindWorkflow, "q", "w1", t0, t0.Add(time.Second))
		return err
	})
	if err != nil || first == nil {
		t.Fatal(first, err)
	}
	// Simulate the power failure: the lease row reverts to before the lease.
	lost := *first
	lost.LeaseOwner, lost.LeaseExpiresAt, lost.LeaseToken = "", time.Time{}, 0
	if err := s.Tx(ctx, func(tx Tx) error { return tx.UpdateTask(lost) }); err != nil {
		t.Fatal(err)
	}
	s.Close()

	s2 := openFull(t, path, SQLiteOptions{})
	defer s2.Close()
	var again *Task
	if err := s2.Tx(ctx, func(tx Tx) error {
		var err error
		again, err = tx.LeaseNextTask(KindWorkflow, "q", "w2", t0, t0.Add(time.Second))
		return err
	}); err != nil || again == nil {
		t.Fatal(again, err)
	}
	if again.LeaseToken <= first.LeaseToken || again.LeaseToken != 2<<32 {
		t.Fatalf("token after reopen %d, lost token %d", again.LeaseToken, first.LeaseToken)
	}
}

func TestRelaxedCommitsSkipSyncOnlyWhenWholeBatchIsRelaxed(t *testing.T) {
	s := openFull(t, filepath.Join(t.TempDir(), "r.db"), SQLiteOptions{})
	defer s.Close()
	ctx := context.Background()

	// Lone relaxed call: commits at NORMAL.
	if err := s.TxRelaxed(ctx, func(tx Tx) error { return tx.InsertRun(newRun("a")) }); err != nil {
		t.Fatal(err)
	}
	if st := s.GroupStats(); st.Relaxed != 1 || syncLevel(t, s) != "1" {
		t.Fatalf("after relaxed: %+v, synchronous=%s", st, syncLevel(t, s))
	}
	// A durable call switches back to FULL first.
	if err := s.Tx(ctx, func(tx Tx) error { return tx.InsertRun(newRun("b")) }); err != nil {
		t.Fatal(err)
	}
	if st := s.GroupStats(); st.Relaxed != 1 || syncLevel(t, s) != "2" {
		t.Fatalf("after durable: %+v, synchronous=%s", st, syncLevel(t, s))
	}

	// A batch mixing relaxed and durable calls commits at FULL.
	hold, held := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); _ = s.Tx(ctx, func(Tx) error { close(held); <-hold; return nil }) }()
	<-held
	errs := make([]error, 2)
	go func() {
		defer wg.Done()
		errs[0] = s.TxRelaxed(ctx, func(tx Tx) error { return tx.InsertRun(newRun("c")) })
	}()
	go func() { defer wg.Done(); errs[1] = s.Tx(ctx, func(tx Tx) error { return tx.InsertRun(newRun("d")) }) }()
	for deadline := time.Now().Add(5 * time.Second); len(s.group.reqs) < 2; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("calls not queued")
		}
	}
	close(hold)
	wg.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Fatal(errs)
	}
	if st := s.GroupStats(); st.Relaxed != 1 || st.Hist[1] != 1 || syncLevel(t, s) != "2" {
		t.Fatalf("after mixed batch: %+v, synchronous=%s", st, syncLevel(t, s))
	}
	for _, wf := range []string{"a", "b", "c", "d"} {
		if !exists(t, s, wf) {
			t.Fatalf("%s missing", wf)
		}
	}
}

func TestRelaxedOffWhenNotFullOrOptedOut(t *testing.T) {
	for name, opts := range map[string]SQLiteOptions{
		"opt-out":   {Synchronous: "FULL", NoRelaxedTx: true},
		"normal":    {Synchronous: "NORMAL"},
		"no-group":  {Synchronous: "FULL", NoGroupCommit: true, NoRelaxedTx: true},
		"lowercase": {Synchronous: "full", NoRelaxedTx: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, err := OpenSQLite(filepath.Join(t.TempDir(), "o.db"), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			before := syncLevel(t, s)
			if err := s.TxRelaxed(context.Background(), func(tx Tx) error { return tx.InsertRun(newRun("a")) }); err != nil {
				t.Fatal(err)
			}
			if st := s.GroupStats(); st.Relaxed != 0 || syncLevel(t, s) != before {
				t.Fatalf("%+v synchronous %s -> %s", st, before, syncLevel(t, s))
			}
		})
	}
}

// Without group commit, TxRelaxed still relaxes, and switches back for Tx.
func TestRelaxedWithoutGroupCommit(t *testing.T) {
	s := openFull(t, filepath.Join(t.TempDir(), "n.db"), SQLiteOptions{NoGroupCommit: true})
	defer s.Close()
	ctx := context.Background()
	if err := s.TxRelaxed(ctx, func(tx Tx) error { return tx.InsertRun(newRun("a")) }); err != nil || syncLevel(t, s) != "1" {
		t.Fatalf("err=%v synchronous=%s", err, syncLevel(t, s))
	}
	if err := s.Tx(ctx, func(tx Tx) error { return tx.InsertRun(newRun("b")) }); err != nil || syncLevel(t, s) != "2" {
		t.Fatalf("err=%v synchronous=%s", err, syncLevel(t, s))
	}
}
