package store

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

// The costs a Postgres shard transaction is made of (EVIDENCE E29): one
// round trip per statement, and a WAL flush per writing commit.
func BenchmarkPGRoundTrip(b *testing.B) {
	conn := pgBenchConn(b)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var x int
		if err := conn.QueryRow(ctx, `SELECT 1`).Scan(&x); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPGCommit(b *testing.B) {
	for _, mode := range []string{"on", "off"} {
		b.Run("synchronous_commit="+mode, func(b *testing.B) {
			conn := pgBenchConn(b)
			ctx := context.Background()
			// A real table: temp tables are not WAL-logged.
			if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS pg_bench_commit (i bigint)`); err != nil {
				b.Fatal(err)
			}
			if _, err := conn.Exec(ctx, `SET synchronous_commit = `+mode); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// One round trip: an implicit transaction around the insert.
				if _, err := conn.Exec(ctx, `INSERT INTO pg_bench_commit VALUES ($1)`, i); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			_, _ = conn.Exec(ctx, `DROP TABLE pg_bench_commit`)
		})
	}
}

func pgBenchConn(b *testing.B) *pgx.Conn {
	dsn := os.Getenv("TENACITY_TEST_POSTGRES")
	if dsn == "" {
		b.Skip()
	}
	conn, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		b.Fatal(fmt.Errorf("connect: %w", err))
	}
	b.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}
