package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"time"
)

// MaxShards bounds the shard count so a shard index fits in the low 10 bits
// of a global task ID (see server.TaskID).
const MaxShards = 1024

// ClusterMeta is persisted as cluster.json in the data directory. The shard
// count is fixed when the directory is created (invariant I10): changing it
// would silently route existing workflow IDs to the wrong shard.
type ClusterMeta struct {
	FormatVersion int       `json:"format_version"`
	NumShards     int       `json:"num_shards"`
	CreatedAt     time.Time `json:"created_at"`
}

// ShardOf maps a workflow ID to its shard: FNV-1a(workflow_id) mod n.
// All state of a workflow (runs, history, tasks, timers) lives in that
// shard, so no operation ever spans shards.
func ShardOf(workflowID string, n int) int {
	h := fnv.New32a()
	h.Write([]byte(workflowID))
	return int(h.Sum32() % uint32(n))
}

// ShardFile is the database file name of shard i.
func ShardFile(i int) string { return fmt.Sprintf("shard-%04d.db", i) }

// OpenCluster opens (creating if needed) a data directory with one SQLite
// database per shard. numShards = 0 means "whatever the directory has".
func OpenCluster(dir string, numShards int, opts SQLiteOptions) ([]*SQLite, ClusterMeta, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, ClusterMeta{}, err
	}
	metaPath := filepath.Join(dir, "cluster.json")
	var meta ClusterMeta
	b, err := os.ReadFile(metaPath)
	switch {
	case err == nil:
		if err := json.Unmarshal(b, &meta); err != nil {
			return nil, meta, fmt.Errorf("read %s: %w", metaPath, err)
		}
		if numShards != 0 && numShards != meta.NumShards {
			return nil, meta, fmt.Errorf("data dir %s was created with %d shards; the shard count is fixed at creation (asked for %d)", dir, meta.NumShards, numShards)
		}
	case errors.Is(err, os.ErrNotExist):
		if numShards < 1 || numShards > MaxShards {
			return nil, meta, fmt.Errorf("new data dir needs 1..%d shards, got %d", MaxShards, numShards)
		}
		meta = ClusterMeta{FormatVersion: 1, NumShards: numShards, CreatedAt: time.Now().UTC()}
		out, _ := json.MarshalIndent(meta, "", "  ")
		// Several cluster nodes may create the directory at once: exactly
		// one creates the file (O_EXCL); the others adopt it, retrying the
		// read while the creator is still writing it.
		f, err := os.OpenFile(metaPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		switch {
		case err == nil:
			_, werr := f.Write(out)
			if cerr := f.Close(); werr == nil {
				werr = cerr
			}
			if werr != nil {
				return nil, meta, werr
			}
		case errors.Is(err, os.ErrExist):
			var rerr error
			for i := 0; i < 40; i++ {
				var b []byte
				if b, rerr = os.ReadFile(metaPath); rerr == nil {
					if rerr = json.Unmarshal(b, &meta); rerr == nil {
						break
					}
				}
				time.Sleep(25 * time.Millisecond)
			}
			if rerr != nil {
				return nil, meta, fmt.Errorf("read %s: %w", metaPath, rerr)
			}
			if meta.NumShards != numShards {
				return nil, meta, fmt.Errorf("data dir %s was created concurrently with %d shards (asked for %d)", dir, meta.NumShards, numShards)
			}
		default:
			return nil, meta, err
		}
	default:
		return nil, meta, err
	}
	stores := make([]*SQLite, 0, meta.NumShards)
	for i := 0; i < meta.NumShards; i++ {
		s, err := OpenSQLite(filepath.Join(dir, ShardFile(i)), opts)
		if err != nil {
			for _, o := range stores {
				o.Close()
			}
			return nil, meta, fmt.Errorf("shard %d: %w", i, err)
		}
		stores = append(stores, s)
	}
	return stores, meta, nil
}

// AsStores converts to the interface slice the server takes.
func AsStores(ss []*SQLite) []Store {
	out := make([]Store, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

// CloseAll closes every store.
func CloseAll(ss []*SQLite) {
	for _, s := range ss {
		s.Close()
	}
}
