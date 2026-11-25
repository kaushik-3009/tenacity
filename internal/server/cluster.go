package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/matching"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// Cluster mode (ADR-0014). Every node opens every shard file (shared
// storage on one machine) but serves only the shards the ownership
// controller gives it. Writes, polls, timers, the reaper and the repair
// scan touch only served shards; a request for another shard gets
// not_owner and the HTTP layer forwards it to the owner. Safety does not
// rest on these checks: the store handle of a shard this node never
// acquired refuses writes, and one acquired at an older epoch is fenced.

// EnableCluster switches the service to cluster mode with no shard served.
// onFenced is called when storage rejects a write because another node
// acquired the shard. Call before serving traffic.
func (s *Service) EnableCluster(onFenced func(shard int)) {
	s.owned = make([]atomic.Bool, len(s.shards))
	s.onFenced = onFenced
}

// Serves reports whether this node currently serves shard i (always true
// in single-node mode).
func (s *Service) Serves(i int) bool { return s.owned == nil || s.owned[i].Load() }

// SetServing starts or stops serving shard i. Starting re-scans the shard
// into the dispatch index and wakes its timer loop; stopping leaves stale
// refs in the index, which polls discard (they fail with not_owner).
func (s *Service) SetServing(ctx context.Context, i int, on bool) error {
	if s.owned == nil {
		return nil
	}
	s.owned[i].Store(on)
	if !on {
		return nil
	}
	if _, err := s.scanShard(ctx, i); err != nil {
		return err
	}
	s.wakeTimers(i)
	return nil
}

func notOwner(shard int) error {
	sh := shard
	return &api.Error{Code: api.CodeNotOwner, Message: "shard not served by this node", Shard: &sh}
}

// tx runs fn in a transaction on shard if this node serves it.
func (s *Service) tx(ctx context.Context, shard int, op txOp, fn func(store.Tx) error) error {
	if !s.Serves(shard) {
		return notOwner(shard)
	}
	s.ops[op].Add(1)
	var err error
	if op.relaxed() {
		err = s.shards[shard].TxRelaxed(ctx, fn)
	} else {
		err = s.shards[shard].Tx(ctx, fn)
	}
	if errors.Is(err, store.ErrFenced) {
		if s.owned != nil {
			s.owned[shard].Store(false)
		}
		s.log.Warn("write fenced: shard acquired by another node", "shard", shard, "err", err)
		if s.onFenced != nil {
			s.onFenced(shard)
		}
		return notOwner(shard)
	}
	return err
}

func (s *Service) scanShard(ctx context.Context, shard int) (int, error) {
	tasks, err := s.shards[shard].ListTasks(ctx, store.TaskFilter{Unleased: true})
	if err != nil {
		return 0, err
	}
	added := 0
	for _, t := range tasks {
		if t.Kind == store.KindTransfer {
			continue // done by the transfer loop, never polled
		}
		if s.match.Add(string(t.Kind), t.TaskQueue, matching.Ref{Shard: shard, TaskID: t.ID, Tenant: t.Tenant, VisibleAt: t.VisibleAt}) {
			added++
		}
	}
	return added, nil
}

// ForwardedHeader marks a request already forwarded once (no loops).
const ForwardedHeader = "X-Tenacity-Forwarded"

// ClusterHandler wraps the API handler: a not_owner answer is replaced by
// the owner's answer to the same request (one hop). ownerURL returns the
// base URL of the shard's current owner, or "" if unknown or this node.
func ClusterHandler(inner http.Handler, ownerURL func(shard int) string) http.Handler {
	hc := &http.Client{} // per-request contexts bound the time (long polls are never forwarded)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		rec := &capture{header: http.Header{}, status: http.StatusOK}
		inner.ServeHTTP(rec, r)
		if rec.status == http.StatusMisdirectedRequest && r.Header.Get(ForwardedHeader) == "" {
			var ae api.Error
			if json.Unmarshal(rec.body.Bytes(), &ae) == nil && ae.Code == api.CodeNotOwner && ae.Shard != nil {
				if base := ownerURL(*ae.Shard); base != "" {
					if forward(w, r, hc, base, body) {
						return
					}
				}
				// Owner unknown or unreachable (failover in progress): ask
				// the client to retry.
				reply[any](w, nil, api.Errorf(api.CodeUnavailable, "shard %d has no reachable owner yet", *ae.Shard))
				return
			}
		}
		for k, v := range rec.header {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.status)
		_, _ = w.Write(rec.body.Bytes())
	})
}

func forward(w http.ResponseWriter, r *http.Request, hc *http.Client, base string, body []byte) bool {
	req, err := http.NewRequestWithContext(r.Context(), r.Method, base+r.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header = r.Header.Clone()
	req.Header.Set(ForwardedHeader, "1")
	resp, err := hc.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusMisdirectedRequest {
		// Our view of the owner was stale (the shard moved again). Passing
		// not_owner through would make clients give up; the caller answers
		// "unavailable" instead, which they retry.
		return false
	}
	for k, v := range resp.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
	return true
}

type capture struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (c *capture) Header() http.Header         { return c.header }
func (c *capture) WriteHeader(code int)        { c.status = code }
func (c *capture) Write(b []byte) (int, error) { return c.body.Write(b) }

// StoreStats returns the group-commit counters of every shard whose store
// reports them (ADR-0020) and the transaction count of each operation.
func (s *Service) StoreStats() api.StoreStats {
	out := make([]api.CommitStats, 0, len(s.shards))
	for i, st := range s.shards {
		if g, ok := st.(interface{ GroupStats() store.GroupStats }); ok {
			gs := g.GroupStats()
			out = append(out, api.CommitStats{Shard: i, Batches: gs.Batches, Empty: gs.Empty, Relaxed: gs.Relaxed, Txs: gs.Txs, Hist: gs.Hist})
		}
	}
	ops := make(map[string]int64, numOps)
	for i := range s.ops {
		ops[txOp(i).String()] = s.ops[i].Load()
	}
	return api.StoreStats{Shards: out, Ops: ops, Sticky: s.StickyStats()}
}

// txOp names the server operation a transaction belongs to, for StoreStats.
type txOp int

const (
	opStart txOp = iota
	opLeaseWorkflow
	opLeaseActivity
	opCompleteWorkflow
	opFailWorkflow
	opCompleteActivity
	opFailActivity
	opHeartbeat
	opSignal
	opReap
	opFireTimers
	opCancel
	opTerminate
	opRetention
	opTransfer
	opSchedule
	numOps
)

var opNames = [numOps]string{"start", "lease_workflow_task", "lease_activity_task", "complete_workflow_task",
	"fail_workflow_task", "complete_activity_task", "fail_activity_task", "heartbeat", "signal", "reap", "fire_timers",
	"cancel", "terminate", "retention", "transfer", "schedule"}

func (o txOp) String() string { return opNames[o] }

// relaxed reports whether the operation only writes lease state, which the
// system can lose on power failure (the task becomes leasable again) and so
// may commit without fsync (ADR-0021). Lease tokens stay unique across such
// a loss because the store raises their floor on every open.
func (o txOp) relaxed() bool {
	return o == opLeaseWorkflow || o == opLeaseActivity || o == opHeartbeat
}
