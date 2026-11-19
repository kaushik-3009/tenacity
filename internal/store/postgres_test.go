package store

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func pgShard(t *testing.T, opts PostgresOptions) (*Postgres, string, string) {
	dsn := pgTestDSN(t)
	ns := newPGNamespace(t, dsn)
	return openPGShards(t, dsn, ns, opts)[0], dsn, ns
}

func leaseOnce(t *testing.T, s Store, run string) int64 {
	t.Helper()
	var tok int64
	err := s.Tx(context.Background(), func(tx Tx) error {
		r := newRun(run)
		if err := tx.InsertRun(r); err != nil {
			return err
		}
		if _, _, err := tx.EnsureWorkflowTask(r, t0); err != nil {
			return err
		}
		task, err := tx.LeaseNextTask(KindWorkflow, "q", "w", t0, t0.Add(time.Minute))
		if err != nil || task == nil {
			return errors.Join(err, errors.New("nothing leased"))
		}
		tok = task.LeaseToken
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// When Postgres drops the writer's connection (as on a Postgres restart,
// which is when relaxed commits can be lost), the reconnect raises the
// lease-token floor before any transaction runs on the new connection.
func TestPGTokenFloorRisesOnReconnect(t *testing.T) {
	p, dsn, ns := pgShard(t, PostgresOptions{})
	if tok := leaseOnce(t, p, "a"); tok != 1<<32 {
		t.Fatalf("first token %d, want boot 1 (1<<32)", tok)
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	var killed int
	if err := admin.QueryRow(ctx, `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = $1`,
		"tenacity-w-"+PostgresSchema(ns, 0)).Scan(&killed); err != nil {
		t.Fatal(err)
	}
	if killed == 0 {
		t.Fatal("no backend terminated")
	}
	// The first transaction may hit the dead connection; the pool replaces it.
	var tok int64
	for i := 0; i < 5; i++ {
		err = p.Tx(ctx, func(tx Tx) error {
			task, err := tx.LeaseNextTask(KindWorkflow, "q", "w", t0, t0.Add(time.Minute))
			if task != nil {
				tok = task.LeaseToken
			}
			return err
		})
		if err == nil {
			break
		}
		// The server maps this to "unavailable", which clients retry.
		if !IsUnavailable(err) {
			t.Fatalf("error on a terminated connection is not classified unavailable: %v", err)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	tok = leaseOnce(t, p, "b")
	if tok < 2<<32 {
		t.Fatalf("token after reconnect %d, want >= 2<<32", tok)
	}
}

// TxRelaxed runs with synchronous_commit=off; Tx with the default (on).
func TestPGRelaxedCommitMode(t *testing.T) {
	p, _, _ := pgShard(t, PostgresOptions{})
	mode := func(relaxed bool) string {
		var m string
		do := p.Tx
		if relaxed {
			do = p.TxRelaxed
		}
		if err := do(context.Background(), func(tx Tx) error {
			return tx.(*pgTx).tx.QueryRow(bg, `SHOW synchronous_commit`).Scan(&m)
		}); err != nil {
			t.Fatal(err)
		}
		return m
	}
	if m := mode(true); m != "off" {
		t.Fatalf("relaxed: synchronous_commit = %s", m)
	}
	if m := mode(false); m != "on" {
		t.Fatalf("plain: synchronous_commit = %s", m)
	}
	q, _, _ := pgShard(t, PostgresOptions{NoRelaxedTx: true})
	var m string
	_ = q.TxRelaxed(context.Background(), func(tx Tx) error {
		return tx.(*pgTx).tx.QueryRow(bg, `SHOW synchronous_commit`).Scan(&m)
	})
	if m != "on" {
		t.Fatalf("NoRelaxedTx: synchronous_commit = %s", m)
	}
}

// Concurrent calls share commits; a failing call (including one whose SQL
// fails, which aborts a Postgres transaction) rolls back alone.
func TestPGGroupCommitIsolatesFailures(t *testing.T) {
	p, _, _ := pgShard(t, PostgresOptions{})
	ctx := context.Background()
	const n = 40
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = p.Tx(ctx, func(tx Tx) error {
				r := newRun(strings.Repeat("x", 1+i%7) + string(rune('a'+i%26)) + string(rune('A'+i/26)))
				if err := tx.InsertRun(r); err != nil {
					return err
				}
				switch i % 4 {
				case 1:
					return errors.New("app error")
				case 2:
					// A SQL error: the event insert duplicates a key.
					if _, err := tx.AppendEvents(r.RunID, t0, nil); err != nil {
						return err
					}
					_, err := tx.(*pgTx).tx.Exec(bg, `INSERT INTO workflows (run_id) VALUES (NULL)`)
					return err
				}
				return nil
			})
		}(i)
	}
	wg.Wait()
	ok := 0
	for i, err := range errs {
		if (i%4 == 1 || i%4 == 2) != (err != nil) {
			t.Fatalf("call %d: err = %v", i, err)
		}
		if err == nil {
			ok++
		}
	}
	runs, err := p.ListRuns(ctx, ListFilter{Limit: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != ok {
		t.Fatalf("persisted %d runs, want %d", len(runs), ok)
	}
	st := p.GroupStats()
	if st.Txs != n || st.Batches >= n {
		t.Fatalf("stats %+v: want %d txs in fewer batches", st, n)
	}
}

func TestPGShardCountIsFixedAndDataPersists(t *testing.T) {
	dsn := pgTestDSN(t)
	ns := newPGNamespace(t, dsn)
	ctx := context.Background()
	ps, meta, err := OpenPostgres(ctx, dsn, 3, PostgresOptions{Namespace: ns})
	if err != nil || len(ps) != 3 || meta.NumShards != 3 {
		t.Fatalf("open: %v %d %+v", err, len(ps), meta)
	}
	if err := ps[2].Tx(ctx, func(tx Tx) error { return tx.InsertRun(newRun("keep")) }); err != nil {
		t.Fatal(err)
	}
	ClosePostgres(ps)
	if _, _, err := OpenPostgres(ctx, dsn, 4, PostgresOptions{Namespace: ns}); err == nil {
		t.Fatal("reopened with another shard count")
	}
	ps, meta, err = OpenPostgres(ctx, dsn, 0, PostgresOptions{Namespace: ns})
	if err != nil || meta.NumShards != 3 {
		t.Fatalf("reopen: %v %+v", err, meta)
	}
	defer ClosePostgres(ps)
	if _, err := ps[2].GetRunByWorkflowID(ctx, "keep"); err != nil {
		t.Fatalf("data lost across reopen: %v", err)
	}
	if _, err := ps[0].GetRunByWorkflowID(ctx, "keep"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("shards are not separate: %v", err)
	}
}
