package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

// BenchmarkTxFencing measures what the ownership check (ADR-0013) adds to a
// write transaction: one SELECT of shard_meta inside BEGIN IMMEDIATE. Each
// iteration is one Tx that inserts one run (a realistic small write).
// Lone calls only, so every transaction pays its own check (with group
// commit the check runs once per batch). Run at OFF to isolate the CPU cost
// from the fsync, and at FULL to see it next to a real commit.
func BenchmarkTxFencing(b *testing.B) {
	for _, sync := range []string{"OFF", "FULL"} {
		for _, fenced := range []bool{false, true} {
			b.Run(fmt.Sprintf("sync=%s/fenced=%v", sync, fenced), func(b *testing.B) {
				s, err := OpenSQLite(filepath.Join(b.TempDir(), "f.db"), SQLiteOptions{Synchronous: sync, RequireFence: fenced})
				if err != nil {
					b.Fatal(err)
				}
				defer s.Close()
				ctx := context.Background()
				if fenced {
					if err := s.Acquire(ctx, "node-1", 1); err != nil {
						b.Fatal(err)
					}
				}
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := s.Tx(ctx, func(tx Tx) error { return tx.InsertRun(newRun(fmt.Sprint(i))) }); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
