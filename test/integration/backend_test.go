package integration

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/internal/store"
)

// openShards opens n shards of the backend under test: SQLite files by
// default, or Postgres with TENACITY_TEST_BACKEND=postgres and
// TENACITY_TEST_POSTGRES set (a fresh namespace per test, dropped after).
// The shards are closed when the test ends.
func openShards(t *testing.T, n int) []store.Store {
	t.Helper()
	o := store.OpenOptions{DataDir: filepath.Join(t.TempDir(), "data"), NumShards: n, Synchronous: "FULL"}
	if os.Getenv("TENACITY_TEST_BACKEND") == "postgres" {
		o.Postgres = os.Getenv("TENACITY_TEST_POSTGRES")
		if o.Postgres == "" {
			t.Fatal("TENACITY_TEST_BACKEND=postgres needs TENACITY_TEST_POSTGRES")
		}
		o.PGNamespace = fmt.Sprintf("it%d", time.Now().UnixNano())
		t.Cleanup(func() { _ = store.DropPostgresNamespace(context.Background(), o.Postgres, o.PGNamespace) })
	}
	shards, _, closeShards, err := store.Open(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeShards)
	return shards
}
