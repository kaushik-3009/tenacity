package store

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

// Cluster nodes start together and open the same new shard files at once.
// Before setup ran in one BEGIN IMMEDIATE transaction with retries, this
// failed intermittently with "apply schema: database is locked".
func TestConcurrentOpenOfNewFile(t *testing.T) {
	for round := 0; round < 20; round++ {
		path := filepath.Join(t.TempDir(), fmt.Sprintf("shard-%d.db", round))
		const n = 8
		var wg sync.WaitGroup
		errs := make([]error, n)
		handles := make([]*SQLite, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				handles[i], errs[i] = OpenSQLite(path, SQLiteOptions{Synchronous: "NORMAL"})
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("round %d: open %d: %v", round, i, err)
			}
			handles[i].Close()
		}
	}
}
