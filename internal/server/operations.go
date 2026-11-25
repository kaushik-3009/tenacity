package server

import (
	"context"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// CancelWorkflow asks the open run of a workflow to stop (ADR-0029). It
// appends WorkflowCancelRequested, a result event, so the workflow sees it in
// its next task: blocking calls return workflow.ErrCanceled and the code
// decides how to stop. Asking again is a no-op.
func (s *Service) CancelWorkflow(ctx context.Context, workflowID string, req api.CancelRequest) error {
	now := s.clk.Now()
	shard, _ := s.shardFor(workflowID)
	var ob outbox
	var recorded bool
	err := s.tx(ctx, shard, opCancel, func(tx store.Tx) error {
		ob, recorded = nil, false
		run, err := tx.GetLatestRun(workflowID)
		if err != nil {
			return err
		}
		if run.Status != api.StatusRunning {
			return api.Errorf(api.CodeNotRunning, "workflow %s is %s", workflowID, run.Status)
		}
		asked, err := tx.HasEventsAfter(run.RunID, 0, []api.EventType{api.EventWorkflowCancelRequested})
		if err != nil || asked {
			return err
		}
		if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{Type: api.EventWorkflowCancelRequested,
			Failure: &api.Failure{Type: api.FailureCanceled, Message: reasonOr(req.Reason, "cancel requested")}}}); err != nil {
			return err
		}
		recorded = true
		id, created, err := tx.EnsureWorkflowTask(run, now)
		ob.addNewWorkflowTask(shard, run, id, created, now)
		return err
	})
	if err != nil {
		return mapErr(err)
	}
	s.publish(ob)
	if recorded {
		s.m.cancelRequests.Add(1)
	}
	return nil
}

// TerminateWorkflow closes the open run of a workflow at once, without
// running workflow code (ADR-0029): it appends WorkflowTerminated, closes the
// run as TERMINATED and deletes its tasks and timers. Activity attempts in
// flight lose their leases; heartbeating ones are cancelled on their next
// heartbeat, others finish and their results are discarded.
func (s *Service) TerminateWorkflow(ctx context.Context, workflowID string, req api.TerminateRequest) error {
	now := s.clk.Now()
	shard, _ := s.shardFor(workflowID)
	var closed store.Run
	err := s.tx(ctx, shard, opTerminate, func(tx store.Tx) error {
		closed = store.Run{}
		run, err := tx.GetLatestRun(workflowID)
		if err != nil {
			return err
		}
		if run.Status != api.StatusRunning {
			return api.Errorf(api.CodeNotRunning, "workflow %s is %s", workflowID, run.Status)
		}
		f := &api.Failure{Type: api.FailureTerminated, Message: reasonOr(req.Reason, "terminated")}
		if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{Type: api.EventWorkflowTerminated, Failure: f}}); err != nil {
			return err
		}
		if err := tx.CloseRun(run.RunID, api.StatusTerminated, nil, f, now); err != nil {
			return err
		}
		if _, err := notifyParent(tx, run, api.StatusTerminated, nil, f, now); err != nil {
			return err
		}
		if err := tx.DeleteRunTimers(run.RunID); err != nil {
			return err
		}
		if err := tx.DeleteRunTasks(run.RunID); err != nil {
			return err
		}
		closed = run
		closed.Status = api.StatusTerminated
		return nil
	})
	if err != nil {
		return mapErr(err)
	}
	s.sticky.drop(closed.RunID)
	s.wakeTransfers(shard)
	s.m.terminations.Add(1)
	s.runClosed(shard, closed)
	return nil
}

func reasonOr(reason, def string) string {
	if reason == "" {
		return def
	}
	if len(reason) > 1024 {
		return reason[:1024]
	}
	return reason
}

// runClosed is called after a transaction that closed a run has committed.
func (s *Service) runClosed(shard int, run store.Run) {
	s.m.countClosed(run.Status)
	if s.exp != nil {
		s.exp.enqueue(shard, run)
	}
}

// retentionBatch is how many runs one retention transaction deletes, so a
// large backlog never holds a shard's writer for long.
const retentionBatch = 200

// DeleteExpiredRuns deletes runs closed more than Config.Retention ago on
// every shard this node serves (ADR-0029). It returns how many it deleted.
// With Retention 0 it does nothing: runs are kept forever.
func (s *Service) DeleteExpiredRuns(ctx context.Context) (int, error) {
	if s.cfg.Retention <= 0 {
		return 0, nil
	}
	cutoff := s.clk.Now().Add(-s.cfg.Retention)
	total := 0
	for shard := range s.shards {
		if !s.Serves(shard) {
			continue
		}
		for {
			n, err := s.deleteExpired(ctx, shard, cutoff)
			total += n
			if err != nil {
				return total, err
			}
			if n < retentionBatch || ctx.Err() != nil {
				break
			}
		}
	}
	return total, nil
}

func (s *Service) deleteExpired(ctx context.Context, shard int, cutoff time.Time) (int, error) {
	runs, err := s.shards[shard].ListRuns(ctx, store.ListFilter{ClosedBefore: cutoff, Limit: retentionBatch})
	if err != nil || len(runs) == 0 {
		return 0, err
	}
	n := 0
	err = s.tx(ctx, shard, opRetention, func(tx store.Tx) error {
		n = 0
		for _, r := range runs {
			switch err := tx.DeleteRun(r.RunID); {
			case err == nil:
				n++
			case err == store.ErrNotFound: // deleted meanwhile
			default:
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, r := range runs {
		s.sticky.drop(r.RunID)
	}
	s.m.runsDeleted.Add(int64(n))
	return n, nil
}

// RunRetention deletes expired runs every RetentionInterval until ctx is
// done. It returns at once if retention is off.
func (s *Service) RunRetention(ctx context.Context) {
	if s.cfg.Retention <= 0 {
		return
	}
	for {
		if n, err := s.DeleteExpiredRuns(ctx); err != nil && ctx.Err() == nil {
			s.log.Error("retention", "err", err)
		} else if n > 0 {
			s.log.Info("retention deleted closed runs", "count", n, "older_than", s.cfg.Retention)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.clk.After(s.cfg.RetentionInterval):
		}
	}
}
