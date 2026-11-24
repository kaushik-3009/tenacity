package server

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// stickyRuns remembers, per open run, which worker completed its last
// workflow task and which event that task had seen (ADR-0023). When the
// same worker leases the run's next workflow task and says it keeps a
// cache, it gets only the history after that event. The map is advisory
// and in memory: losing it (restart, shard moved) only means full
// histories, and a worker that no longer has the run cached fetches the
// full history with WorkflowTaskHistory.
type stickyRuns struct {
	mu sync.Mutex
	m  map[string]stickyEntry

	tailTasks, fullTasks   atomic.Int64
	tailEvents, fullEvents atomic.Int64
	fetches                atomic.Int64
}

type stickyEntry struct {
	worker string
	seen   int64
}

func (s *stickyRuns) get(runID string) (stickyEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[runID]
	return e, ok
}

func (s *stickyRuns) set(runID string, e stickyEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = map[string]stickyEntry{}
	}
	s.m[runID] = e
}

func (s *stickyRuns) drop(runID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, runID)
}

func (s *stickyRuns) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.m)
}

// historyFor reads the history a lease hands to req's worker: the tail after
// the event its cached execution has seen, or everything. It returns the
// events and the ID of the first one.
func (s *Service) historyFor(tx store.Tx, req api.PollRequest, runID string) ([]api.Event, int64, error) {
	if req.Sticky && req.WorkerID != "" {
		if e, ok := s.sticky.get(runID); ok && e.worker == req.WorkerID {
			h, err := tx.ReadHistoryFrom(runID, e.seen+1)
			if err != nil {
				return nil, 0, err
			}
			if len(h) > 0 && h[0].ID == e.seen+1 {
				s.sticky.tailTasks.Add(1)
				s.sticky.tailEvents.Add(int64(len(h)))
				return h, e.seen + 1, nil
			}
		}
	}
	h, err := tx.ReadHistory(runID)
	s.sticky.fullTasks.Add(1)
	s.sticky.fullEvents.Add(int64(len(h)))
	return h, 1, err
}

// WorkflowTaskHistory returns the full history of a leased workflow task's
// run. A worker that got only the tail of a history but no longer has the
// run cached calls it (ADR-0023). The lease token must be current.
func (s *Service) WorkflowTaskHistory(ctx context.Context, req api.TaskHistoryRequest) (api.HistoryResponse, error) {
	var out api.HistoryResponse
	shard, local, err := s.splitTaskID(req.TaskID)
	if err != nil {
		return out, mapErr(err)
	}
	if !s.Serves(shard) {
		return out, mapErr(notOwner(shard))
	}
	s.sticky.fetches.Add(1)
	// A read-only transaction: the lease check and the read see one snapshot.
	err = s.shards[shard].TxRelaxed(ctx, func(tx store.Tx) error {
		task, err := leasedTask(tx, store.KindWorkflow, local, req.LeaseToken)
		if err != nil {
			return err
		}
		out.RunID = task.RunID
		out.Events, err = tx.ReadHistory(task.RunID)
		return err
	})
	return out, mapErr(err)
}

// StickyStats reports how workflow-task histories were served.
func (s *Service) StickyStats() api.StickyStats {
	return api.StickyStats{
		TailTasks: s.sticky.tailTasks.Load(), FullTasks: s.sticky.fullTasks.Load(),
		TailEvents: s.sticky.tailEvents.Load(), FullEvents: s.sticky.fullEvents.Load(),
		Fetches: s.sticky.fetches.Load(), Runs: int64(s.sticky.len()),
	}
}
