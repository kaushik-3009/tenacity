package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
)

// OpenOptions selects and configures a backend for Open.
type OpenOptions struct {
	// Postgres is a connection string; empty means SQLite files in DataDir.
	Postgres    string
	PGNamespace string // default "tenacity"
	DataDir     string
	// NumShards: shard count when creating (0 = 4 for a new database, else
	// whatever exists); must match an existing database if given.
	NumShards     int
	Synchronous   string // SQLite only; Postgres durability is its own config
	NoGroupCommit bool
	NoRelaxedTx   bool
	RequireFence  bool
}

// Backend names the backend Open will use.
func (o OpenOptions) Backend() string {
	if o.Postgres != "" {
		return "postgres"
	}
	return "sqlite"
}

// Open opens every shard of the configured backend. close releases them.
func Open(ctx context.Context, o OpenOptions) (shards []Store, meta ClusterMeta, close func(), err error) {
	if o.Postgres != "" {
		ps, m, err := OpenPostgres(ctx, o.Postgres, o.NumShards, PostgresOptions{Namespace: o.PGNamespace,
			NoGroupCommit: o.NoGroupCommit, NoRelaxedTx: o.NoRelaxedTx, RequireFence: o.RequireFence})
		if errors.Is(err, errNeedShards) && o.NumShards == 0 {
			// A new database needs a count: retry with the default.
			ps, m, err = OpenPostgres(ctx, o.Postgres, 4, PostgresOptions{Namespace: o.PGNamespace,
				NoGroupCommit: o.NoGroupCommit, NoRelaxedTx: o.NoRelaxedTx, RequireFence: o.RequireFence})
		}
		if err != nil {
			return nil, m, nil, err
		}
		return AsStoresPG(ps), m, func() { ClosePostgres(ps) }, nil
	}
	n := o.NumShards
	if _, statErr := os.Stat(filepath.Join(o.DataDir, "cluster.json")); n == 0 && os.IsNotExist(statErr) {
		n = 4
	}
	ss, m, err := OpenCluster(o.DataDir, n, SQLiteOptions{Synchronous: o.Synchronous, NoGroupCommit: o.NoGroupCommit,
		NoRelaxedTx: o.NoRelaxedTx, RequireFence: o.RequireFence})
	if err != nil {
		return nil, m, nil, err
	}
	return AsStores(ss), m, func() { CloseAll(ss) }, nil
}
