package store

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// testShard is what the backend-neutral tests need from a shard handle.
type testShard interface {
	Store
	Acquire(ctx context.Context, owner string, epoch uint64) error
	Ownership(ctx context.Context) (uint64, string, error)
}

// shardOpener opens a new handle to one shard; every call opens the same
// shard (two handles = two nodes sharing the storage).
type shardOpener func(t *testing.T, requireFence bool) testShard

// pgTestDSN is the Postgres used by the backend tests; they skip without it.
// scripts/pg-dev.sh starts a local one.
func pgTestDSN(t *testing.T) string {
	dsn := os.Getenv("TENACITY_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("TENACITY_TEST_POSTGRES not set (see scripts/pg-dev.sh)")
	}
	return dsn
}

var nsSeq atomic.Int64

// newPGNamespace returns a fresh namespace, dropped when the test ends.
func newPGNamespace(t *testing.T, dsn string) string {
	ns := fmt.Sprintf("t%d_%d_%d", time.Now().UnixNano()%1e9, nsSeq.Add(1), rand.IntN(1e6))
	t.Cleanup(func() {
		if err := DropPostgresNamespace(context.Background(), dsn, ns); err != nil {
			t.Logf("drop namespace %s: %v", ns, err)
		}
	})
	return ns
}

func openPGShards(t *testing.T, dsn, ns string, opts PostgresOptions) []*Postgres {
	t.Helper()
	opts.Namespace = ns
	ps, _, err := OpenPostgres(context.Background(), dsn, 1, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ClosePostgres(ps) })
	return ps
}

// forBackends runs fn once per backend, each with a fresh shard.
func forBackends(t *testing.T, fn func(t *testing.T, open shardOpener)) {
	t.Run("sqlite", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "shard.db")
		fn(t, func(t *testing.T, rf bool) testShard {
			s, err := OpenSQLite(path, SQLiteOptions{Synchronous: "OFF", RequireFence: rf})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			return s
		})
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := pgTestDSN(t)
		ns := newPGNamespace(t, dsn)
		fn(t, func(t *testing.T, rf bool) testShard {
			return openPGShards(t, dsn, ns, PostgresOptions{RequireFence: rf})[0]
		})
	})
}

// eachBackend is forBackends for tests that need one handle.
func eachBackend(t *testing.T, fn func(t *testing.T, s testShard)) {
	forBackends(t, func(t *testing.T, open shardOpener) { fn(t, open(t, false)) })
}
