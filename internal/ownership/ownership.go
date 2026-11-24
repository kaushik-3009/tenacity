// Package ownership is the shard-ownership protocol (ADR-0013).
//
// The metadata KV (Raft, internal/kv) holds one record per shard,
// "shard/<n>" = "<owner>@<epoch>". A node takes a shard with a CAS from the
// record it read to "<itself>@<epoch+1>", so every epoch has exactly one
// owner. Before serving, the new owner raises the epoch stored in the
// shard's own storage (store.SQLite.Acquire); every write transaction then
// re-checks that epoch (fencing). A deposed owner that has not noticed yet
// (paused, partitioned, slow) gets ErrFenced instead of corrupting the
// shard. Safety comes from CAS + fencing only; failure detection (when to
// take a shard over) affects availability, never correctness.
package ownership

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/kaushik-3009/tenacity/internal/kv"
)

// Record is a shard's ownership record. The zero Record means unowned.
type Record struct {
	Owner string
	Epoch uint64
}

func (r Record) String() string {
	if r.Owner == "" && r.Epoch == 0 {
		return ""
	}
	return fmt.Sprintf("%s@%d", r.Owner, r.Epoch)
}

// Parse a record ("" = unowned).
func Parse(s string) (Record, error) {
	if s == "" {
		return Record{}, nil
	}
	i := strings.LastIndexByte(s, '@')
	if i <= 0 {
		return Record{}, fmt.Errorf("ownership: bad record %q", s)
	}
	e, err := strconv.ParseUint(s[i+1:], 10, 64)
	if err != nil || e == 0 {
		return Record{}, fmt.Errorf("ownership: bad epoch in %q", s)
	}
	return Record{Owner: s[:i], Epoch: e}, nil
}

// Key of shard n's record in the metadata KV.
func Key(shard int) string { return fmt.Sprintf("shard/%d", shard) }

// ShardOfKey is the inverse of Key.
func ShardOfKey(k string) (int, bool) {
	n, err := strconv.Atoi(strings.TrimPrefix(k, "shard/"))
	return n, err == nil && strings.HasPrefix(k, "shard/")
}

// ClaimOp is the KV operation by which node takes shard from the record it
// last read (raw value as read, so the CAS fails if anything changed).
func ClaimOp(shard int, readValue string, cur Record, node string) kv.Op {
	return kv.Op{Type: kv.CAS, Key: Key(shard), Expect: readValue, Value: Record{Owner: node, Epoch: cur.Epoch + 1}.String()}
}

// Fence is an in-memory model of a shard's storage-side fencing with exactly
// the rules of store.SQLite (Acquire / fenced Tx); the simulator uses it so
// runs stay deterministic. store's tests check SQLite against the same rules.
type Fence struct {
	Epoch uint64
	Owner string
}

// Acquire: allowed iff epoch is higher, or equal with the same owner.
func (f *Fence) Acquire(owner string, epoch uint64) bool {
	if epoch == 0 || epoch < f.Epoch || (epoch == f.Epoch && owner != f.Owner) {
		return false
	}
	f.Epoch, f.Owner = epoch, owner
	return true
}

// Write: a write tagged with the writer's epoch commits iff it is current.
func (f *Fence) Write(epoch uint64) bool { return epoch != 0 && epoch == f.Epoch }
