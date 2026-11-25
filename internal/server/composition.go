package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/schedule"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// Composition (ADR-0030): child workflows, continue-as-new and schedules.
//
// A child workflow or a scheduled run usually lives on another shard than
// the run or schedule that starts it, and shards do not share transactions.
// The starting transaction therefore records a transfer task on its own
// shard. A loop per shard leases transfer tasks and does the step on the
// other shard, which is idempotent, then deletes the task on its own shard.
// A crash between the two only repeats the idempotent step. A child's result
// travels back the same way: the child's closing transaction records a
// transfer task that appends the result to the parent.

// Transfer kinds.
const (
	xStartChild    = "start_child"
	xChildResult   = "child_result"
	xScheduleStart = "schedule_start"
)

// transfer is the payload of a store.KindTransfer task.
type transfer struct {
	Kind string `json:"kind"`
	// start_child: the parent and the command; child_result: where to deliver.
	Parent *api.ParentRef `json:"parent,omitempty"`
	// start_child, schedule_start: what to start.
	Start *api.StartWorkflowRequest `json:"start,omitempty"`
	// child_result: how the child closed.
	ChildWorkflowID string          `json:"child_workflow_id,omitempty"`
	ChildRunID      string          `json:"child_run_id,omitempty"`
	Status          api.Status      `json:"status,omitempty"`
	Result          json.RawMessage `json:"result,omitempty"`
	Failure         *api.Failure    `json:"failure,omitempty"`
	// schedule_start.
	ScheduleID string `json:"schedule_id,omitempty"`
}

const (
	transferQueue = "transfer"
	transferLease = 30 * time.Second
	transferBatch = 64
)

// addTransfer records tr on the transaction's shard.
func addTransfer(tx store.Tx, tenant string, tr transfer, now time.Time) error {
	payload, err := json.Marshal(tr)
	if err != nil {
		return err
	}
	if tenant == "" {
		tenant = "default"
	}
	_, err = tx.InsertTask(store.Task{Kind: store.KindTransfer, TaskQueue: transferQueue, Tenant: tenant,
		Attempt: 1, VisibleAt: now, Payload: payload, CreatedAt: now})
	return err
}

func (s *Service) wakeTransfers(shard int) {
	select {
	case s.transferWake[shard] <- struct{}{}:
	default:
	}
}

// notifyParent records the delivery of a closing child run's outcome to its
// parent. Called inside the transaction that closes run (not for
// continue-as-new: the next run inherits the parent).
func notifyParent(tx store.Tx, run store.Run, status api.Status, result json.RawMessage, f *api.Failure, now time.Time) (bool, error) {
	if run.Parent == nil {
		return false, nil
	}
	return true, addTransfer(tx, run.Tenant, transfer{Kind: xChildResult, Parent: run.Parent,
		ChildWorkflowID: run.WorkflowID, ChildRunID: run.RunID, Status: status, Result: result, Failure: f}, now)
}

// RunTransfers runs one transfer loop per shard until ctx is done.
func (s *Service) RunTransfers(ctx context.Context) {
	done := make(chan struct{})
	for i := range s.shards {
		go func(shard int) {
			defer func() { done <- struct{}{} }()
			for {
				if s.Serves(shard) {
					if _, err := s.ProcessTransfers(ctx, shard); err != nil && ctx.Err() == nil {
						s.log.Error("transfers", "shard", shard, "err", err)
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-s.transferWake[shard]:
				case <-s.clk.After(time.Second):
				}
			}
		}(i)
	}
	for range s.shards {
		<-done
	}
}

// ProcessTransfers does every due transfer task of a shard. It returns how
// many it completed. A failed step is retried later with backoff.
func (s *Service) ProcessTransfers(ctx context.Context, shard int) (int, error) {
	n := 0
	for n < 10*transferBatch {
		now := s.clk.Now()
		var t *store.Task
		err := s.tx(ctx, shard, opTransfer, func(tx store.Tx) error {
			var err error
			t, err = tx.LeaseNextTask(store.KindTransfer, transferQueue, "transfer", now, now.Add(transferLease))
			return err
		})
		if err != nil || t == nil {
			return n, err
		}
		if err := s.doTransfer(ctx, shard, *t); err != nil {
			s.m.transferErrors.Add(1)
			s.log.Warn("transfer failed; will retry", "shard", shard, "task", t.ID, "attempt", t.Attempt, "err", err)
			s.releaseTransfer(ctx, shard, *t)
			if ctx.Err() != nil {
				return n, nil
			}
			continue
		}
		n++
	}
	return n, nil
}

// releaseTransfer makes a failed transfer due again after a backoff.
func (s *Service) releaseTransfer(ctx context.Context, shard int, t store.Task) {
	now := s.clk.Now()
	_ = s.tx(ctx, shard, opTransfer, func(tx store.Tx) error {
		cur, err := leasedTask(tx, store.KindTransfer, t.ID, t.LeaseToken)
		if err != nil {
			return nil
		}
		cur.LeaseOwner, cur.LeaseExpiresAt = "", time.Time{}
		cur.VisibleAt = now.Add(min(time.Duration(cur.Attempt)*time.Second, time.Minute))
		cur.Attempt++
		return tx.UpdateTask(cur)
	})
}

// finishTransfer deletes the transfer task if this lease still holds it.
func finishTransfer(tx store.Tx, t store.Task) error {
	cur, err := leasedTask(tx, store.KindTransfer, t.ID, t.LeaseToken)
	if err != nil {
		if api.IsCode(err, api.CodeStaleLease) || errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return err
	}
	return tx.DeleteTask(cur.ID)
}

func (s *Service) doTransfer(ctx context.Context, shard int, t store.Task) error {
	var tr transfer
	if err := json.Unmarshal(t.Payload, &tr); err != nil {
		// A payload this version cannot read would fail forever: drop it.
		s.log.Error("dropping unreadable transfer", "shard", shard, "task", t.ID, "err", err)
		return s.tx(ctx, shard, opTransfer, func(tx store.Tx) error { return finishTransfer(tx, t) })
	}
	switch tr.Kind {
	case xStartChild:
		return s.transferStartChild(ctx, shard, t, tr)
	case xChildResult:
		return s.transferChildResult(ctx, shard, t, tr)
	case xScheduleStart:
		return s.transferScheduleStart(ctx, shard, t, tr)
	}
	s.log.Error("dropping transfer of unknown kind", "shard", shard, "task", t.ID, "kind", tr.Kind)
	return s.tx(ctx, shard, opTransfer, func(tx store.Tx) error { return finishTransfer(tx, t) })
}

// startRun starts req on its shard unless a run that existing accepts is
// already there (the step is repeated after a crash). It returns the run ID,
// or a failure if another open run holds the workflow ID.
func (s *Service) startRun(ctx context.Context, req api.StartWorkflowRequest, started api.Event, parent *api.ParentRef,
	existing func(store.Run) bool) (string, *api.Failure, error) {
	shard, _ := s.shardFor(req.WorkflowID)
	now := s.clk.Now()
	var runID string
	var fail *api.Failure
	var ob outbox
	var created bool
	err := s.tx(ctx, shard, opStart, func(tx store.Tx) error {
		runID, fail, ob, created = "", nil, nil, false
		createdAt := now
		if r, err := tx.GetLatestRun(req.WorkflowID); err == nil {
			if existing(r) {
				runID = r.RunID
				return nil
			}
			createdAt = after(r.CreatedAt, now)
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		run := store.Run{RunID: newRunID(), WorkflowID: req.WorkflowID, Tenant: req.Tenant, WorkflowType: req.WorkflowType,
			TaskQueue: req.TaskQueue, Status: api.StatusRunning, NextEventID: 1, CreatedAt: createdAt, Parent: parent}
		if err := tx.InsertRun(run); err != nil {
			if errors.Is(err, store.ErrAlreadyStarted) {
				fail = &api.Failure{Type: api.FailureChildStart, Message: fmt.Sprintf("workflow %s already has an open run", req.WorkflowID), NonRetryable: true}
				return nil
			}
			return err
		}
		started.Type, started.WorkflowType, started.TaskQueue, started.Input = api.EventWorkflowStarted, req.WorkflowType, req.TaskQueue, req.Input
		started.Parent = parent
		if _, err := tx.AppendEvents(run.RunID, now, []api.Event{started}); err != nil {
			return err
		}
		id, c, err := tx.EnsureWorkflowTask(run, now)
		ob.addNewWorkflowTask(shard, run, id, c, now)
		runID, created = run.RunID, true
		return err
	})
	if err != nil {
		return "", nil, err
	}
	s.publish(ob)
	if created {
		s.m.started.Add(1)
	}
	return runID, fail, nil
}

// after is now, or just after prev if the clock has not moved past it: a
// workflow ID's latest run is the one created last (ties would fall back to
// the random run ID), so a successor must sort after its predecessor even
// within one clock tick.
func after(prev, now time.Time) time.Time {
	if now.After(prev) {
		return now
	}
	return prev.Add(time.Nanosecond)
}

// hasChildEvent reports whether the parent run already has an event of one
// of types for the child command at seq.
func hasChildEvent(tx store.Tx, runID string, seq int64, types ...api.EventType) (bool, error) {
	evs, err := tx.EventsOfType(runID, types)
	if err != nil {
		return false, err
	}
	for _, ev := range evs {
		if ev.Seq == seq {
			return true, nil
		}
	}
	return false, nil
}

// transferStartChild starts the child, then records on the parent (whose
// shard holds the task) that it started or could not.
func (s *Service) transferStartChild(ctx context.Context, shard int, t store.Task, tr transfer) error {
	if tr.Parent == nil || tr.Start == nil {
		return s.tx(ctx, shard, opTransfer, func(tx store.Tx) error { return finishTransfer(tx, t) })
	}
	p := *tr.Parent
	childRun, fail, err := s.startRun(ctx, *tr.Start, api.Event{}, &p, func(r store.Run) bool {
		return r.Parent != nil && *r.Parent == p
	})
	if err != nil {
		return err
	}
	now := s.clk.Now()
	var ob outbox
	var delivered bool
	err = s.tx(ctx, shard, opTransfer, func(tx store.Tx) error {
		ob, delivered = nil, false
		if err := finishTransfer(tx, t); err != nil {
			return err
		}
		run, err := tx.GetRun(p.RunID)
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if err != nil || run.Status != api.StatusRunning {
			return err
		}
		known, err := hasChildEvent(tx, run.RunID, p.Seq, api.EventChildWorkflowStarted, api.EventChildWorkflowCompleted, api.EventChildWorkflowFailed)
		if err != nil || known {
			return err
		}
		if fail != nil {
			if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{Type: api.EventChildWorkflowFailed, Seq: p.Seq,
				ChildWorkflowID: tr.Start.WorkflowID, WorkflowType: tr.Start.WorkflowType, Failure: fail}}); err != nil {
				return err
			}
			delivered = true
			id, created, err := tx.EnsureWorkflowTask(run, now)
			ob.addNewWorkflowTask(shard, run, id, created, now)
			return err
		}
		_, err = tx.AppendEvents(run.RunID, now, []api.Event{{Type: api.EventChildWorkflowStarted, Seq: p.Seq,
			ChildWorkflowID: tr.Start.WorkflowID, ChildRunID: childRun, WorkflowType: tr.Start.WorkflowType}})
		return err
	})
	if err != nil {
		return err
	}
	s.publish(ob)
	if fail == nil {
		s.m.childrenStarted.Add(1)
	} else if delivered {
		s.m.childResults.Add(1)
	}
	return nil
}

// transferChildResult appends a closed child's outcome to its parent (on
// the parent's shard), then deletes the task (on the child's shard).
func (s *Service) transferChildResult(ctx context.Context, shard int, t store.Task, tr transfer) error {
	if tr.Parent == nil {
		return s.tx(ctx, shard, opTransfer, func(tx store.Tx) error { return finishTransfer(tx, t) })
	}
	p := *tr.Parent
	pshard, _ := s.shardFor(p.WorkflowID)
	now := s.clk.Now()
	var ob outbox
	var delivered bool
	err := s.tx(ctx, pshard, opTransfer, func(tx store.Tx) error {
		ob, delivered = nil, false
		run, err := tx.GetRun(p.RunID)
		if errors.Is(err, store.ErrNotFound) {
			return nil // the parent was deleted by retention
		}
		if err != nil || run.Status != api.StatusRunning {
			return err // a closed parent abandoned its children
		}
		dup, err := hasChildEvent(tx, run.RunID, p.Seq, api.EventChildWorkflowCompleted, api.EventChildWorkflowFailed)
		if err != nil || dup {
			return err
		}
		ev := api.Event{Seq: p.Seq, ChildWorkflowID: tr.ChildWorkflowID, ChildRunID: tr.ChildRunID, ChildStatus: tr.Status}
		if tr.Status == api.StatusCompleted {
			ev.Type, ev.Result = api.EventChildWorkflowCompleted, tr.Result
		} else {
			ev.Type, ev.Failure = api.EventChildWorkflowFailed, tr.Failure
			if ev.Failure == nil {
				ev.Failure = &api.Failure{Message: "child workflow " + string(tr.Status)}
			}
		}
		if _, err := tx.AppendEvents(run.RunID, now, []api.Event{ev}); err != nil {
			return err
		}
		delivered = true
		id, created, err := tx.EnsureWorkflowTask(run, now)
		ob.addNewWorkflowTask(pshard, run, id, created, now)
		return err
	})
	if err != nil {
		return err
	}
	s.publish(ob)
	if delivered {
		s.m.childResults.Add(1)
	}
	return s.tx(ctx, shard, opTransfer, func(tx store.Tx) error { return finishTransfer(tx, t) })
}

// ---- schedules ----

func (s *Service) schedulesSupported() error {
	if s.owned != nil {
		return api.Errorf(api.CodeBadRequest, "schedules are not supported in cluster mode yet")
	}
	return nil
}

// CreateSchedule stores a new schedule (ADR-0030).
func (s *Service) CreateSchedule(ctx context.Context, sc api.Schedule) (api.Schedule, error) {
	if err := s.schedulesSupported(); err != nil {
		return api.Schedule{}, err
	}
	if sc.ScheduleID == "" || sc.WorkflowType == "" || sc.TaskQueue == "" {
		return api.Schedule{}, api.Errorf(api.CodeBadRequest, "schedule_id, workflow_type and task_queue are required")
	}
	if len(sc.ScheduleID) > 200 {
		return api.Schedule{}, api.Errorf(api.CodeBadRequest, "schedule_id is longer than 200 bytes")
	}
	if err := schedule.Validate(sc.Spec); err != nil {
		return api.Schedule{}, api.Errorf(api.CodeBadRequest, "%v", err)
	}
	switch sc.Overlap {
	case "":
		sc.Overlap = api.OverlapSkip
	case api.OverlapSkip, api.OverlapAllow:
	default:
		return api.Schedule{}, api.Errorf(api.CodeBadRequest, "overlap must be %q or %q", api.OverlapSkip, api.OverlapAllow)
	}
	if len(sc.Input) > 0 && !json.Valid(sc.Input) {
		return api.Schedule{}, api.Errorf(api.CodeBadRequest, "input is not JSON")
	}
	if sc.Tenant == "" {
		sc.Tenant = "default"
	}
	now := s.clk.Now().UTC()
	next, err := schedule.Next(sc.Spec, now)
	if err != nil {
		return api.Schedule{}, api.Errorf(api.CodeBadRequest, "%v", err)
	}
	sc.NextFireAt, sc.LastFireAt, sc.LastWorkflowID, sc.Fires, sc.Skips, sc.CreatedAt = &next, nil, "", 0, 0, now
	shard, _ := s.shardFor(sc.ScheduleID)
	err = s.tx(ctx, shard, opSchedule, func(tx store.Tx) error {
		if _, err := tx.GetSchedule(sc.ScheduleID); err == nil {
			return api.Errorf(api.CodeAlreadyStarted, "schedule %s already exists", sc.ScheduleID)
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		return tx.PutSchedule(sc)
	})
	if err != nil {
		return api.Schedule{}, mapErr(err)
	}
	return sc, nil
}

// GetSchedule returns a schedule.
func (s *Service) GetSchedule(ctx context.Context, id string) (api.Schedule, error) {
	var sc api.Schedule
	err := s.updateSchedule(ctx, id, func(tx store.Tx, cur *api.Schedule) (bool, error) {
		sc = *cur
		return false, nil
	})
	return sc, err
}

// ListSchedules lists every schedule, by ID.
func (s *Service) ListSchedules(ctx context.Context) ([]api.Schedule, error) {
	out := []api.Schedule{}
	for i, st := range s.shards {
		if !s.Serves(i) {
			continue
		}
		l, err := st.ListSchedules(ctx)
		if err != nil {
			return nil, mapErr(err)
		}
		out = append(out, l...)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ScheduleID < out[b].ScheduleID })
	return out, nil
}

// updateSchedule runs fn on the stored schedule in a transaction and saves
// it if fn says so.
func (s *Service) updateSchedule(ctx context.Context, id string, fn func(store.Tx, *api.Schedule) (bool, error)) error {
	if err := s.schedulesSupported(); err != nil {
		return err
	}
	shard, _ := s.shardFor(id)
	err := s.tx(ctx, shard, opSchedule, func(tx store.Tx) error {
		cur, err := tx.GetSchedule(id)
		if errors.Is(err, store.ErrNotFound) {
			return api.Errorf(api.CodeNotFound, "schedule %s not found", id)
		}
		if err != nil {
			return err
		}
		save, err := fn(tx, &cur)
		if err != nil || !save {
			return err
		}
		return tx.PutSchedule(cur)
	})
	if err == nil {
		s.wakeTransfers(shard)
	}
	return mapErr(err)
}

// DeleteSchedule deletes a schedule. Runs it started are not touched.
func (s *Service) DeleteSchedule(ctx context.Context, id string) error {
	return s.updateSchedule(ctx, id, func(tx store.Tx, _ *api.Schedule) (bool, error) {
		return false, tx.DeleteSchedule(id)
	})
}

// PauseSchedule pauses or resumes a schedule. Resuming fires next at the
// spec's first time after now; fires missed while paused are not made up.
func (s *Service) PauseSchedule(ctx context.Context, id string, paused bool) error {
	now := s.clk.Now().UTC()
	return s.updateSchedule(ctx, id, func(_ store.Tx, sc *api.Schedule) (bool, error) {
		if sc.Paused == paused {
			return false, nil
		}
		sc.Paused = paused
		if !paused {
			next, err := schedule.Next(sc.Spec, now)
			if err != nil {
				return false, err
			}
			sc.NextFireAt = &next
		}
		return true, nil
	})
}

// TriggerSchedule fires a schedule now, outside its spec. The overlap
// policy applies. It returns the workflow ID the fire starts.
func (s *Service) TriggerSchedule(ctx context.Context, id string) (string, error) {
	now := s.clk.Now().UTC().Truncate(time.Second)
	var wfID string
	err := s.updateSchedule(ctx, id, func(tx store.Tx, sc *api.Schedule) (bool, error) {
		wfID = api.ScheduleWorkflowID(sc.ScheduleID, now)
		return true, fireSchedule(tx, sc, now, now)
	})
	return wfID, err
}

// fireSchedule records the fire due at at: a transfer task that starts the
// run, and the schedule's new counters. The caller saves sc.
func fireSchedule(tx store.Tx, sc *api.Schedule, at, now time.Time) error {
	req := api.StartWorkflowRequest{WorkflowID: api.ScheduleWorkflowID(sc.ScheduleID, at), WorkflowType: sc.WorkflowType,
		TaskQueue: sc.TaskQueue, Tenant: sc.Tenant, Input: sc.Input}
	if err := addTransfer(tx, sc.Tenant, transfer{Kind: xScheduleStart, ScheduleID: sc.ScheduleID, Start: &req}, now); err != nil {
		return err
	}
	at = at.UTC()
	sc.LastFireAt = &at
	sc.Fires++
	return nil
}

// RunSchedules fires due schedules on every served shard each
// ScheduleInterval until ctx is done.
func (s *Service) RunSchedules(ctx context.Context) {
	for {
		if _, err := s.FireDueSchedules(ctx); err != nil && ctx.Err() == nil {
			s.log.Error("schedules", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.clk.After(s.cfg.ScheduleInterval):
		}
	}
}

// FireDueSchedules fires every schedule whose time has come, once each:
// fires missed while the server was down collapse into one, and the next
// fire is the spec's first time after now. It returns how many fired.
func (s *Service) FireDueSchedules(ctx context.Context) (int, error) {
	if s.owned != nil {
		return 0, nil
	}
	total := 0
	for shard := range s.shards {
		now := s.clk.Now().UTC()
		n := 0
		err := s.tx(ctx, shard, opSchedule, func(tx store.Tx) error {
			n = 0
			due, err := tx.DueSchedules(now, 100)
			if err != nil {
				return err
			}
			for i := range due {
				sc := &due[i]
				if err := fireSchedule(tx, sc, *sc.NextFireAt, now); err != nil {
					return err
				}
				next, err := schedule.Next(sc.Spec, now)
				if err != nil {
					// The spec was valid when stored; never fire it again
					// rather than fail the whole shard's schedules.
					sc.Paused = true
				} else {
					sc.NextFireAt = &next
				}
				if err := tx.PutSchedule(*sc); err != nil {
					return err
				}
				n++
			}
			return nil
		})
		if err != nil {
			return total, err
		}
		if n > 0 {
			s.wakeTransfers(shard)
		}
		total += n
	}
	return total, nil
}

// transferScheduleStart starts a scheduled run unless the overlap policy
// says to skip it, then records the outcome on the schedule (whose shard
// holds the task).
func (s *Service) transferScheduleStart(ctx context.Context, shard int, t store.Task, tr transfer) error {
	if tr.Start == nil {
		return s.tx(ctx, shard, opTransfer, func(tx store.Tx) error { return finishTransfer(tx, t) })
	}
	var sc api.Schedule
	var gone bool
	err := s.tx(ctx, shard, opTransfer, func(tx store.Tx) error {
		var err error
		sc, err = tx.GetSchedule(tr.ScheduleID)
		gone = errors.Is(err, store.ErrNotFound)
		if gone {
			return finishTransfer(tx, t) // deleted since it fired
		}
		return err
	})
	if err != nil || gone {
		return err
	}
	skip := false
	if sc.Overlap != api.OverlapAllow && sc.LastWorkflowID != "" && sc.LastWorkflowID != tr.Start.WorkflowID {
		_, st := s.shardFor(sc.LastWorkflowID)
		prev, err := st.GetRunByWorkflowID(ctx, sc.LastWorkflowID)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return err
		}
		skip = err == nil && prev.Status == api.StatusRunning
	}
	if !skip {
		if _, _, err := s.startRun(ctx, *tr.Start, api.Event{ScheduleID: tr.ScheduleID}, nil, func(store.Run) bool { return true }); err != nil {
			return err
		}
	}
	err = s.tx(ctx, shard, opTransfer, func(tx store.Tx) error {
		if err := finishTransfer(tx, t); err != nil {
			return err
		}
		cur, err := tx.GetSchedule(tr.ScheduleID)
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if skip {
			cur.Skips++
		} else {
			cur.LastWorkflowID = tr.Start.WorkflowID
		}
		return tx.PutSchedule(cur)
	})
	if err != nil {
		return err
	}
	if skip {
		s.m.scheduleSkips.Add(1)
	} else {
		s.m.scheduleFires.Add(1)
	}
	return nil
}
