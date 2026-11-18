package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// queueBehind holds the committer busy with a lone transaction, enqueues
// the given calls one by one (so their batch order is fixed), then releases
// it. The calls then run as one batch. It returns each call's error.
func queueBehind(t *testing.T, s *SQLite, fns ...func(Tx) error) []error {
	t.Helper()
	hold, held := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = s.Tx(context.Background(), func(Tx) error { close(held); <-hold; return nil })
	}()
	<-held
	errs := make([]error, len(fns))
	for i, fn := range fns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if v := recover(); v != nil {
					errs[i] = fmt.Errorf("panicked: %v", v)
				}
			}()
			errs[i] = s.Tx(context.Background(), fn)
		}()
		for deadline := time.Now().Add(5 * time.Second); len(s.group.reqs) < i+1; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("call was not queued")
			}
		}
	}
	close(hold)
	wg.Wait()
	return errs
}

func exists(t *testing.T, s *SQLite, wf string) bool {
	t.Helper()
	_, err := s.GetRunByWorkflowID(context.Background(), wf)
	if err != nil && !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	return err == nil
}

func TestGroupCommitIsolatesFailures(t *testing.T) {
	s := openTest(t)
	boom := errors.New("boom")
	errs := queueBehind(t, s,
		func(tx Tx) error { return tx.InsertRun(newRun("a")) },
		func(tx Tx) error {
			if err := tx.InsertRun(newRun("b")); err != nil {
				return err
			}
			return boom // b's insert must be rolled back alone
		},
		func(tx Tx) error { panic("c exploded") },
		func(tx Tx) error {
			// Sees a's uncommitted insert: the batch runs in order.
			if _, err := tx.GetLatestRun("a"); err != nil {
				return fmt.Errorf("d cannot see a: %w", err)
			}
			return tx.InsertRun(newRun("d"))
		},
	)
	if errs[0] != nil || !errors.Is(errs[1], boom) || errs[2] == nil || errs[2].Error() != "panicked: c exploded" || errs[3] != nil {
		t.Fatalf("errs = %v", errs)
	}
	if !exists(t, s, "a") || exists(t, s, "b") || !exists(t, s, "d") {
		t.Fatalf("a=%v b=%v d=%v", exists(t, s, "a"), exists(t, s, "b"), exists(t, s, "d"))
	}
	st := s.GroupStats()
	if st.Hist[2] != 1 { // one batch of 4-7
		t.Fatalf("stats %+v", st)
	}
}

func TestGroupCommitSkipsCancelledCalls(t *testing.T) {
	s := openTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	var ran atomic.Bool
	hold, held := make(chan struct{}), make(chan struct{})
	go func() { _ = s.Tx(context.Background(), func(Tx) error { close(held); <-hold; return nil }) }()
	<-held
	res := make(chan error, 1)
	go func() { res <- s.Tx(ctx, func(tx Tx) error { ran.Store(true); return tx.InsertRun(newRun("x")) }) }()
	for len(s.group.reqs) < 1 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	close(hold)
	if err := <-res; !errors.Is(err, context.Canceled) || ran.Load() || exists(t, s, "x") {
		t.Fatalf("err=%v ran=%v", err, ran.Load())
	}
}

func TestGroupCommitBatchesConcurrentCalls(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "g.db"), SQLiteOptions{Synchronous: "FULL"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const n = 400
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- s.Tx(context.Background(), func(tx Tx) error { return tx.InsertRun(newRun(fmt.Sprint(i))) })
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	runs, err := s.ListRuns(context.Background(), ListFilter{Limit: 2 * n})
	if err != nil || len(runs) != n {
		t.Fatalf("runs=%d err=%v", len(runs), err)
	}
	st := s.GroupStats()
	if st.Txs != n || st.Batches >= n {
		t.Fatalf("no batching: %+v", st)
	}
	t.Logf("%d txs in %d commits, size histogram %v", st.Txs, st.Batches, st.Hist)
}

func TestGroupCommitDurableAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "d.db")
	s, err := OpenSQLite(path, SQLiteOptions{Synchronous: "FULL"})
	if err != nil {
		t.Fatal(err)
	}
	errs := queueBehind(t, s,
		func(tx Tx) error { return tx.InsertRun(newRun("p")) },
		func(tx Tx) error { return tx.InsertRun(newRun("q")) })
	if errs[0] != nil || errs[1] != nil {
		t.Fatal(errs)
	}
	s.Close()
	if err := s.Tx(context.Background(), func(Tx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
	s2, err := OpenSQLite(path, SQLiteOptions{Synchronous: "FULL"})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if !exists(t, s2, "p") || !exists(t, s2, "q") {
		t.Fatal("batch not durable")
	}
}

func TestNoGroupCommitOption(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "n.db"), SQLiteOptions{Synchronous: "OFF", NoGroupCommit: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.group != nil {
		t.Fatal("committer running")
	}
	if err := s.Tx(context.Background(), func(tx Tx) error { return tx.InsertRun(newRun("z")) }); err != nil || !exists(t, s, "z") {
		t.Fatal(err)
	}
}
