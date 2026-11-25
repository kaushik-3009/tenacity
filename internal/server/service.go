// Package server implements the history and matching services on one node.
//
// State is partitioned into shards (one Store each) by hash(workflow_id).
// Every operation touches exactly one shard: a workflow's runs, history,
// tasks and timers all live in the shard its ID hashes to (ADR-0007).
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	mrand "math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/matching"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// Config holds server tunables. Zero values take defaults (see withDefaults).
type Config struct {
	// PollTimeout is how long a long poll waits for a task. 0 in tests means
	// "try once, don't wait"; the default is applied only via DefaultConfig.
	PollTimeout time.Duration
	// WorkflowTaskTimeout is the lease duration of a workflow task.
	WorkflowTaskTimeout time.Duration
	// DefaultStartToClose is used when an activity specifies no timeout.
	DefaultStartToClose time.Duration
	// DefaultRetry fills unset fields of an activity's retry policy.
	DefaultRetry api.RetryPolicy
	// WorkflowTaskRetry governs backoff after a failed workflow task
	// (panic / non-determinism). Workflow tasks retry forever.
	WorkflowTaskRetry api.RetryPolicy
	// ReaperInterval is how often expired leases are scanned.
	ReaperInterval time.Duration
	// Scheduling selects cross-tenant dispatch: matching.Fair (default,
	// weighted round-robin) or matching.FIFO (globally oldest first).
	Scheduling matching.Mode
	// TenantWeights gives a tenant `weight` consecutive tasks per turn
	// (default 1).
	TenantWeights map[string]int
	// ScanInterval is how often shards are scanned to repair the in-memory
	// dispatch index (it is also scanned once at startup).
	ScanInterval time.Duration
	// Retention: closed runs older than this are deleted with their history
	// (ADR-0029). 0 keeps them forever.
	Retention time.Duration
	// RetentionInterval is how often expired runs are looked for (default 1m).
	RetentionInterval time.Duration
	// ScheduleInterval is how often each shard looks for due schedules
	// (ADR-0030, default 1s). Fires land within about this much of their time.
	ScheduleInterval time.Duration
	// Seed seeds backoff jitter so tests are reproducible.
	Seed   int64
	Logger *slog.Logger
}

// DefaultConfig returns production-ish defaults.
func DefaultConfig() Config {
	return Config{
		PollTimeout:         20 * time.Second,
		WorkflowTaskTimeout: 10 * time.Second,
		DefaultStartToClose: 30 * time.Second,
		DefaultRetry: api.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2,
			MaximumInterval: 100 * time.Second, MaximumAttempts: 10,
		},
		WorkflowTaskRetry: api.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute,
		},
		ReaperInterval: 100 * time.Millisecond,
		Seed:           time.Now().UnixNano(),
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.WorkflowTaskTimeout == 0 {
		c.WorkflowTaskTimeout = d.WorkflowTaskTimeout
	}
	if c.DefaultStartToClose == 0 {
		c.DefaultStartToClose = d.DefaultStartToClose
	}
	c.DefaultRetry = MergeRetry(c.DefaultRetry, d.DefaultRetry)
	c.WorkflowTaskRetry = MergeRetry(c.WorkflowTaskRetry, d.WorkflowTaskRetry)
	if c.ReaperInterval == 0 {
		c.ReaperInterval = d.ReaperInterval
	}
	if c.ScanInterval == 0 {
		c.ScanInterval = 5 * time.Second
	}
	if c.ScheduleInterval == 0 {
		c.ScheduleInterval = time.Second
	}
	if c.RetentionInterval == 0 {
		c.RetentionInterval = time.Minute
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// MergeRetry fills zero fields of p from def.
func MergeRetry(p, def api.RetryPolicy) api.RetryPolicy {
	if p.InitialInterval <= 0 {
		p.InitialInterval = def.InitialInterval
	}
	if p.BackoffCoefficient < 1 {
		p.BackoffCoefficient = def.BackoffCoefficient
	}
	if p.MaximumInterval <= 0 {
		p.MaximumInterval = def.MaximumInterval
	}
	if p.MaximumAttempts == 0 {
		p.MaximumAttempts = def.MaximumAttempts
	}
	return p
}

// Backoff returns the delay before attempt+1 after `attempt` failed:
// min(initial * coef^(attempt-1), max), scaled by jitter in [0.8, 1.2).
func Backoff(p api.RetryPolicy, attempt int, jitter float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := float64(p.InitialInterval) * math.Pow(p.BackoffCoefficient, float64(attempt-1))
	if d > float64(p.MaximumInterval) || math.IsInf(d, 0) {
		d = float64(p.MaximumInterval)
	}
	return time.Duration(d * (0.8 + 0.4*jitter))
}

// ---- task IDs ----

// shardBits is how many low bits of a global task ID hold the shard index.
const shardBits = 10

// TaskID makes the global (wire) task ID from a shard and its local row ID.
// Workers treat it as opaque; the server routes completions by it.
func TaskID(shard int, local int64) int64 { return local<<shardBits | int64(shard) }

func (s *Service) splitTaskID(id int64) (int, int64, error) {
	shard, local := int(id&(1<<shardBits-1)), id>>shardBits
	if id <= 0 || shard >= len(s.shards) || local <= 0 {
		return 0, 0, api.Errorf(api.CodeBadRequest, "task id %d does not belong to this cluster", id)
	}
	return shard, local, nil
}

// Service is the history + matching service over a set of shards.
type Service struct {
	shards []store.Store
	clk    clock.Clock
	cfg    Config
	log    *slog.Logger

	rngMu sync.Mutex
	rng   *mrand.Rand

	match *matching.Matcher
	// timerWake[i] is poked when shard i gets a new timer, so its timer loop
	// re-reads the earliest fire_at instead of sleeping past it.
	timerWake []chan struct{}
	// transferWake[i] is poked when shard i gets a transfer task (ADR-0030).
	transferWake []chan struct{}

	// Cluster mode (cluster.go): owned[i] = this node serves shard i.
	// nil = single-node mode, every shard served.
	owned    []atomic.Bool
	onFenced func(shard int)

	ops [numOps]atomic.Int64 // transactions per operation (StoreStats)

	sticky stickyRuns // which worker caches which run (ADR-0023)

	m   metrics   // Prometheus counters (metrics.go, ADR-0029)
	exp *exporter // live trace export, nil if off (export.go)
}

// New builds a Service over shards (shard i = shards[i]).
func New(shards []store.Store, clk clock.Clock, cfg Config) *Service {
	if len(shards) < 1 || len(shards) > store.MaxShards {
		panic(fmt.Sprintf("server.New: %d shards (want 1..%d)", len(shards), store.MaxShards))
	}
	cfg = cfg.withDefaults()
	wake, twake := make([]chan struct{}, len(shards)), make([]chan struct{}, len(shards))
	for i := range wake {
		wake[i], twake[i] = make(chan struct{}, 1), make(chan struct{}, 1)
	}
	return &Service{
		shards: shards, clk: clk, cfg: cfg, log: cfg.Logger,
		rng:       mrand.New(mrand.NewSource(cfg.Seed)),
		match:     matching.New(cfg.Scheduling, cfg.TenantWeights, clk.Now),
		timerWake: wake, transferWake: twake,
	}
}

// MatcherStats exposes dispatch-index counters for a queue (tooling/tests).
func (s *Service) MatcherStats(kind store.TaskKind, queue string) matching.Stats {
	return s.match.Stats(string(kind), queue)
}

// outbox collects tasks made visible by a transaction. It is published to
// the matcher only after the transaction commits, so the dispatch index
// never points at work that was rolled back.
type outbox []pendingRef

type pendingRef struct {
	kind  store.TaskKind
	queue string
	ref   matching.Ref
}

func (o *outbox) add(shard int, t store.Task) {
	*o = append(*o, pendingRef{kind: t.Kind, queue: t.TaskQueue, ref: matching.Ref{
		Shard: shard, TaskID: t.ID, Tenant: t.Tenant, VisibleAt: t.VisibleAt,
	}})
}

// addNewWorkflowTask records a workflow task created by EnsureWorkflowTask.
func (o *outbox) addNewWorkflowTask(shard int, run store.Run, id int64, created bool, now time.Time) {
	if created {
		o.add(shard, store.Task{ID: id, Kind: store.KindWorkflow, TaskQueue: run.TaskQueue, Tenant: run.Tenant, VisibleAt: now})
	}
}

func (s *Service) publish(o outbox) {
	for _, p := range o {
		s.match.Add(string(p.kind), p.queue, p.ref)
	}
}

// NumShards returns the shard count.
func (s *Service) NumShards() int { return len(s.shards) }

func (s *Service) shardFor(workflowID string) (int, store.Store) {
	i := store.ShardOf(workflowID, len(s.shards))
	return i, s.shards[i]
}

func (s *Service) jitter() float64 {
	s.rngMu.Lock()
	defer s.rngMu.Unlock()
	return s.rng.Float64()
}

// activitySchedule is stored as the activity task payload.
type activitySchedule struct {
	Seq                 int64           `json:"seq"`
	ActivityName        string          `json:"activity_name"`
	Input               json.RawMessage `json:"input,omitempty"`
	IdempotencyKey      string          `json:"idempotency_key"`
	RetryPolicy         api.RetryPolicy `json:"retry_policy"`
	StartToCloseTimeout time.Duration   `json:"start_to_close_timeout"`
	HeartbeatTimeout    time.Duration   `json:"heartbeat_timeout,omitempty"`
}

// leaseUntil returns the lease expiry for an attempt that started at
// `started`, evaluated at `now`: never beyond start-to-close, and with
// heartbeats only one heartbeat timeout ahead (fast crash detection).
func (s activitySchedule) leaseUntil(started, now time.Time) time.Time {
	deadline := started.Add(s.StartToCloseTimeout)
	if s.HeartbeatTimeout > 0 {
		if hb := now.Add(s.HeartbeatTimeout); hb.Before(deadline) {
			return hb
		}
	}
	return deadline
}

func newRunID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

// ---- client-facing API ----

// StartWorkflow creates a run, its WorkflowStarted event and first workflow
// task in one transaction on the workflow's shard.
func (s *Service) StartWorkflow(ctx context.Context, req api.StartWorkflowRequest) (api.StartWorkflowResponse, error) {
	if req.WorkflowID == "" || req.WorkflowType == "" || req.TaskQueue == "" {
		return api.StartWorkflowResponse{}, api.Errorf(api.CodeBadRequest, "workflow_id, workflow_type and task_queue are required")
	}
	if req.Tenant == "" {
		req.Tenant = "default"
	}
	now := s.clk.Now()
	run := store.Run{
		RunID: newRunID(), WorkflowID: req.WorkflowID, Tenant: req.Tenant,
		WorkflowType: req.WorkflowType, TaskQueue: req.TaskQueue,
		Status: api.StatusRunning, NextEventID: 1, CreatedAt: now,
	}
	shard, _ := s.shardFor(req.WorkflowID)
	var ob outbox
	err := s.tx(ctx, shard, opStart, func(tx store.Tx) error {
		if err := tx.InsertRun(run); err != nil {
			return err
		}
		if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{
			Type: api.EventWorkflowStarted, WorkflowType: req.WorkflowType,
			TaskQueue: req.TaskQueue, Input: req.Input,
		}}); err != nil {
			return err
		}
		id, created, err := tx.EnsureWorkflowTask(run, now)
		ob.addNewWorkflowTask(shard, run, id, created, now)
		return err
	})
	if err != nil {
		return api.StartWorkflowResponse{}, mapErr(err)
	}
	s.publish(ob)
	s.m.started.Add(1)
	return api.StartWorkflowResponse{RunID: run.RunID}, nil
}

// Describe returns the latest run for a workflow ID.
func (s *Service) Describe(ctx context.Context, workflowID string) (api.RunInfo, error) {
	_, st := s.shardFor(workflowID)
	r, err := st.GetRunByWorkflowID(ctx, workflowID)
	if err != nil {
		return api.RunInfo{}, mapErr(err)
	}
	return r.Info(), nil
}

// History returns the full history of the latest run for a workflow ID.
func (s *Service) History(ctx context.Context, workflowID string) (api.HistoryResponse, error) {
	_, st := s.shardFor(workflowID)
	r, err := st.GetRunByWorkflowID(ctx, workflowID)
	if err != nil {
		return api.HistoryResponse{}, mapErr(err)
	}
	evs, err := st.ReadHistory(ctx, r.RunID)
	if err != nil {
		return api.HistoryResponse{}, mapErr(err)
	}
	return api.HistoryResponse{RunID: r.RunID, Events: evs}, nil
}

// RunHistory returns the full history of one run of a workflow ID, which
// need not be the latest: replay checks of continue-as-new chains read each
// run (ADR-0031). An empty runID means the latest run, as History.
func (s *Service) RunHistory(ctx context.Context, workflowID, runID string) (api.HistoryResponse, error) {
	if runID == "" {
		return s.History(ctx, workflowID)
	}
	_, st := s.shardFor(workflowID)
	var r store.Run
	if err := st.Tx(ctx, func(tx store.Tx) error {
		var err error
		r, err = tx.GetRun(runID)
		return err
	}); err != nil {
		return api.HistoryResponse{}, mapErr(err)
	}
	if r.WorkflowID != workflowID {
		return api.HistoryResponse{}, api.Errorf(api.CodeNotFound, "run %s is not a run of workflow %s", runID, workflowID)
	}
	evs, err := st.ReadHistory(ctx, runID)
	if err != nil {
		return api.HistoryResponse{}, mapErr(err)
	}
	return api.HistoryResponse{RunID: runID, Events: evs}, nil
}

// List lists runs across all shards, newest first.
func (s *Service) List(ctx context.Context, status api.Status, limit int) (api.ListRunsResponse, error) {
	if limit <= 0 {
		limit = 100
	}
	var runs []store.Run
	for _, st := range s.shards {
		rs, err := st.ListRuns(ctx, store.ListFilter{Status: status, Limit: limit})
		if err != nil {
			return api.ListRunsResponse{}, mapErr(err)
		}
		runs = append(runs, rs...)
	}
	sort.SliceStable(runs, func(i, j int) bool { return runs[i].CreatedAt.After(runs[j].CreatedAt) })
	if len(runs) > limit {
		runs = runs[:limit]
	}
	out := api.ListRunsResponse{Runs: make([]api.RunInfo, 0, len(runs))}
	for _, r := range runs {
		out.Runs = append(out.Runs, r.Info())
	}
	return out, nil
}

// ---- worker-facing API ----

// PollWorkflowTask leases the next workflow task chosen by the matcher,
// waiting up to PollTimeout. Returns (nil, nil) when no task arrived.
func (s *Service) PollWorkflowTask(ctx context.Context, req api.PollRequest) (*api.WorkflowTask, error) {
	var out *api.WorkflowTask
	err := s.poll(ctx, store.KindWorkflow, req.TaskQueue, func(ref matching.Ref, now time.Time) (bool, error) {
		wt, err := s.leaseWorkflowTask(ctx, ref, req, now)
		out = wt
		return wt != nil, err
	})
	if out != nil {
		s.m.dispatched[0].Add(1)
	}
	return out, mapErr(err)
}

func (s *Service) leaseWorkflowTask(ctx context.Context, ref matching.Ref, req api.PollRequest, now time.Time) (*api.WorkflowTask, error) {
	var out *api.WorkflowTask
	shard := ref.Shard
	err := s.tx(ctx, shard, opLeaseWorkflow, func(tx store.Tx) error {
		t, ok, err := tx.LeaseTask(ref.TaskID, req.WorkerID, now, now.Add(s.cfg.WorkflowTaskTimeout))
		if err != nil || !ok {
			s.requeueIfPending(store.KindWorkflow, req.TaskQueue, shard, t)
			return err
		}
		run, err := tx.GetRun(t.RunID)
		if err != nil {
			return err
		}
		h, start, err := s.historyFor(tx, req, t.RunID)
		if err != nil {
			return err
		}
		out = &api.WorkflowTask{
			TaskID: TaskID(shard, t.ID), LeaseToken: t.LeaseToken, RunID: t.RunID, WorkflowID: t.WorkflowID,
			WorkflowType: run.WorkflowType, TaskQueue: run.TaskQueue, Attempt: t.Attempt, History: h,
		}
		if start > 1 {
			out.HistoryStart = start
		}
		return nil
	})
	return out, err
}

// PollActivityTask leases the next activity task chosen by the matcher,
// waiting up to PollTimeout.
func (s *Service) PollActivityTask(ctx context.Context, req api.PollRequest) (*api.ActivityTask, error) {
	var out *api.ActivityTask
	err := s.poll(ctx, store.KindActivity, req.TaskQueue, func(ref matching.Ref, now time.Time) (bool, error) {
		at, err := s.leaseActivityTask(ctx, ref, req, now)
		out = at
		return at != nil, err
	})
	if out != nil {
		s.m.dispatched[1].Add(1)
		s.m.dispatchLatency.observe(out.DispatchedAt.Sub(out.VisibleAt))
	}
	return out, mapErr(err)
}

func (s *Service) leaseActivityTask(ctx context.Context, ref matching.Ref, req api.PollRequest, now time.Time) (*api.ActivityTask, error) {
	var out *api.ActivityTask
	shard := ref.Shard
	err := s.tx(ctx, shard, opLeaseActivity, func(tx store.Tx) error {
		// The lease must not outlive start-to-close, but we only know the
		// timeout after reading the payload; lease with the default first
		// and fix it up in the same transaction.
		t, ok, err := tx.LeaseTask(ref.TaskID, req.WorkerID, now, now.Add(s.cfg.DefaultStartToClose))
		if err != nil || !ok {
			s.requeueIfPending(store.KindActivity, req.TaskQueue, shard, t)
			return err
		}
		var sch activitySchedule
		if err := json.Unmarshal(t.Payload, &sch); err != nil {
			return fmt.Errorf("corrupt activity payload for task %d: %w", t.ID, err)
		}
		t.LeaseExpiresAt = sch.leaseUntil(now, now)
		if err := tx.UpdateTask(*t); err != nil {
			return err
		}
		out = &api.ActivityTask{
			TaskID: TaskID(shard, t.ID), LeaseToken: t.LeaseToken, RunID: t.RunID, WorkflowID: t.WorkflowID,
			Seq: sch.Seq, ActivityName: sch.ActivityName, Input: sch.Input, Attempt: t.Attempt,
			IdempotencyKey: sch.IdempotencyKey, StartToCloseTimeout: sch.StartToCloseTimeout,
			HeartbeatTimeout: sch.HeartbeatTimeout,
			VisibleAt:        t.VisibleAt, DispatchedAt: now,
		}
		return nil
	})
	return out, err
}

// requeueIfPending puts back a task the matcher handed out but that could
// not be leased because it is not visible yet (stale ref). Tasks that are
// gone or leased by someone else are simply dropped.
func (s *Service) requeueIfPending(kind store.TaskKind, queue string, shard int, t *store.Task) {
	if t != nil && !t.Leased() {
		s.match.Add(string(kind), queue, matching.Ref{Shard: shard, TaskID: t.ID, Tenant: t.Tenant, VisibleAt: t.VisibleAt})
	}
}

// poll pops refs from the matcher and tries to lease each until one
// succeeds, the poll timeout elapses or ctx is done. It takes the wake
// channel *before* draining, so a task added between draining and waiting
// is never missed.
func (s *Service) poll(ctx context.Context, kind store.TaskKind, queue string, try func(matching.Ref, time.Time) (bool, error)) error {
	deadline := s.clk.Now().Add(s.cfg.PollTimeout)
	for {
		wake, nextDue, hasDelayed := s.match.Wait(string(kind), queue)
		for {
			ref, ok := s.match.Pop(string(kind), queue)
			if !ok {
				break
			}
			got, err := try(ref, s.clk.Now())
			if api.IsCode(err, api.CodeNotOwner) {
				continue // shard moved to another node: its owner dispatches it
			}
			if err != nil {
				// The lease transaction failed (e.g. the poller's context was
				// cancelled because the worker died), so it rolled back and the
				// task is still unleased: put the ref back or it would sit
				// undispatched until the next repair scan.
				s.match.Add(string(kind), queue, ref)
				return err
			}
			if got {
				return nil
			}
		}
		now := s.clk.Now()
		if !now.Before(deadline) {
			return nil
		}
		wait := deadline.Sub(now)
		if hasDelayed {
			if d := nextDue.Sub(now); d < wait {
				wait = max(d, time.Millisecond)
			}
		}
		select {
		case <-wake:
		case <-s.clk.After(wait):
		case <-ctx.Done():
			return nil
		}
	}
}

// leasedTask loads a task and checks the fencing token (invariant I5).
// id is the shard-local task ID.
func leasedTask(tx store.Tx, kind store.TaskKind, id, token int64) (store.Task, error) {
	t, err := tx.GetTask(id)
	if errors.Is(err, store.ErrNotFound) {
		return store.Task{}, api.Errorf(api.CodeStaleLease, "task %d no longer exists", id)
	}
	if err != nil {
		return store.Task{}, err
	}
	if t.Kind != kind {
		return store.Task{}, api.Errorf(api.CodeBadRequest, "task %d is a %s task", id, t.Kind)
	}
	if !t.Leased() || t.LeaseToken != token {
		return store.Task{}, api.Errorf(api.CodeStaleLease, "task %d: lease token %d is not current (current=%d, leased=%v)", id, token, t.LeaseToken, t.Leased())
	}
	return t, nil
}

// onTaskShard runs fn in a transaction on the shard that owns the global
// task ID, passing the shard-local ID.
func (s *Service) onTaskShard(ctx context.Context, globalID int64, op txOp, fn func(tx store.Tx, localID int64) error) error {
	shard, local, err := s.splitTaskID(globalID)
	if err != nil {
		return err
	}
	return s.tx(ctx, shard, op, func(tx store.Tx) error { return fn(tx, local) })
}

// CompleteWorkflowTask records the commands produced by a workflow task.
func (s *Service) CompleteWorkflowTask(ctx context.Context, req api.CompleteWorkflowTaskRequest) error {
	now := s.clk.Now()
	var ob outbox
	var startedTimer, rejected, recorded, closed, transfers, continued bool
	var runID string
	var closedRun store.Run // set when this task closed the run
	shard, _, _ := s.splitTaskID(req.TaskID)
	err := s.onTaskShard(ctx, req.TaskID, opCompleteWorkflow, func(tx store.Tx, localID int64) error {
		ob, startedTimer, rejected, recorded, closed, transfers, continued, runID = nil, false, false, false, false, false, false, ""
		closedRun = store.Run{}
		task, err := leasedTask(tx, store.KindWorkflow, localID, req.LeaseToken)
		if err != nil {
			return err
		}
		run, err := tx.GetRun(task.RunID)
		if err != nil {
			return err
		}
		runID = run.RunID
		if run.Status != api.StatusRunning {
			closed = true
			return tx.DeleteTask(task.ID)
		}
		if req.SeenEventID < 1 || req.SeenEventID >= run.NextEventID {
			return api.Errorf(api.CodeBadRequest, "seen_event_id %d out of range [1,%d)", req.SeenEventID, run.NextEventID)
		}

		events := []api.Event{{Type: api.EventWorkflowTaskCompleted, SeenEventID: req.SeenEventID, WorkerID: req.WorkerID}}
		var schedules []activitySchedule
		var timers []store.Timer
		var children []api.Event // ChildWorkflowScheduled events (ADR-0030)
		var terminal *api.Command
		var next *store.Run // the run a ContinueAsNew command starts
		for i, cmd := range req.Commands {
			if terminal != nil {
				return api.Errorf(api.CodeBadRequest, "command %d follows a terminal command", i)
			}
			switch cmd.Type {
			case api.CommandScheduleActivity:
				if cmd.ActivityName == "" || cmd.Seq < 1 {
					return api.Errorf(api.CodeBadRequest, "command %d: activity name and seq required", i)
				}
				timeout := cmd.StartToCloseTimeout
				if timeout <= 0 {
					timeout = s.cfg.DefaultStartToClose
				}
				var rp api.RetryPolicy
				if cmd.RetryPolicy != nil {
					rp = *cmd.RetryPolicy
				}
				rp = MergeRetry(rp, s.cfg.DefaultRetry)
				sch := activitySchedule{
					Seq: cmd.Seq, ActivityName: cmd.ActivityName, Input: cmd.Input,
					IdempotencyKey:      api.IdempotencyKey(run.WorkflowID, run.RunID, cmd.Seq),
					RetryPolicy:         rp,
					StartToCloseTimeout: timeout,
					HeartbeatTimeout:    max(cmd.HeartbeatTimeout, 0),
				}
				schedules = append(schedules, sch)
				events = append(events, api.Event{
					Type: api.EventActivityScheduled, Seq: sch.Seq, ActivityName: sch.ActivityName,
					Input: sch.Input, IdempotencyKey: sch.IdempotencyKey, RetryPolicy: &rp,
					StartToCloseTimeout: timeout, HeartbeatTimeout: sch.HeartbeatTimeout,
				})
			case api.CommandStartTimer:
				if cmd.Seq < 1 || cmd.TimerDuration < 0 {
					return api.Errorf(api.CodeBadRequest, "command %d: timer needs seq >= 1 and duration >= 0", i)
				}
				fireAt := now.Add(cmd.TimerDuration).UTC()
				timers = append(timers, store.Timer{RunID: run.RunID, Seq: cmd.Seq, FireAt: fireAt})
				events = append(events, api.Event{Type: api.EventTimerStarted, Seq: cmd.Seq, TimerDuration: cmd.TimerDuration, FireAt: &fireAt})
			case api.CommandRecordMarker:
				if cmd.MarkerName == "" || len(cmd.MarkerName) > 256 {
					return api.Errorf(api.CodeBadRequest, "command %d: marker name must be 1-256 bytes", i)
				}
				if len(cmd.Input) > 0 && !json.Valid(cmd.Input) {
					return api.Errorf(api.CodeBadRequest, "command %d: marker value is not JSON", i)
				}
				events = append(events, api.Event{Type: api.EventMarkerRecorded, MarkerName: cmd.MarkerName, Input: cmd.Input})
			case api.CommandStartChildWorkflow:
				if cmd.Seq < 1 || cmd.ChildWorkflowID == "" || cmd.WorkflowType == "" {
					return api.Errorf(api.CodeBadRequest, "command %d: child workflow needs seq >= 1, a workflow ID and a type", i)
				}
				if len(cmd.Input) > 0 && !json.Valid(cmd.Input) {
					return api.Errorf(api.CodeBadRequest, "command %d: child input is not JSON", i)
				}
				ev := api.Event{Type: api.EventChildWorkflowScheduled, Seq: cmd.Seq, ChildWorkflowID: cmd.ChildWorkflowID,
					WorkflowType: cmd.WorkflowType, TaskQueue: cmd.TaskQueue, Input: cmd.Input}
				if ev.TaskQueue == "" {
					ev.TaskQueue = run.TaskQueue
				}
				children = append(children, ev)
				events = append(events, ev)
			case api.CommandContinueAsNew:
				if len(cmd.Input) > 0 && !json.Valid(cmd.Input) {
					return api.Errorf(api.CodeBadRequest, "command %d: continue-as-new input is not JSON", i)
				}
				terminal = &req.Commands[i]
				next = &store.Run{RunID: newRunID(), WorkflowID: run.WorkflowID, Tenant: run.Tenant, WorkflowType: cmd.WorkflowType,
					TaskQueue: cmd.TaskQueue, Status: api.StatusRunning, NextEventID: 1, CreatedAt: after(run.CreatedAt, now), Parent: run.Parent}
				if next.WorkflowType == "" {
					next.WorkflowType = run.WorkflowType
				}
				if next.TaskQueue == "" {
					next.TaskQueue = run.TaskQueue
				}
				events = append(events, api.Event{Type: api.EventWorkflowContinuedAsNew, NewRunID: next.RunID,
					WorkflowType: next.WorkflowType, TaskQueue: next.TaskQueue, Input: cmd.Input})
			case api.CommandCompleteWorkflow:
				terminal = &req.Commands[i]
				events = append(events, api.Event{Type: api.EventWorkflowCompleted, Result: cmd.Result})
			case api.CommandFailWorkflow:
				terminal = &req.Commands[i]
				events = append(events, api.Event{Type: api.EventWorkflowFailed, Failure: cmd.Failure})
			default:
				return api.Errorf(api.CodeBadRequest, "command %d: unknown type %q", i, cmd.Type)
			}
		}

		// Must be checked before appending (our own events are never results).
		newResults, err := tx.HasEventsAfter(run.RunID, req.SeenEventID, api.ResultEventTypes)
		if err != nil {
			return err
		}
		if terminal != nil && newResults {
			// The workflow decided to close without seeing events that have
			// since arrived (e.g. a signal). Accepting would silently drop
			// them, so discard the commands and re-dispatch: the next replay
			// sees the events and decides again.
			task.LeaseOwner, task.LeaseExpiresAt, task.Attempt, task.VisibleAt = "", time.Time{}, 1, now
			ob.add(shard, task)
			rejected = true
			return tx.UpdateTask(task)
		}
		appended, err := tx.AppendEvents(run.RunID, now, events)
		if err != nil {
			return err
		}
		recorded, closed = true, terminal != nil
		if err := tx.SetLastTaskFailure(run.RunID, nil, now); err != nil {
			return err
		}

		// Child workflows start on their own shards, through transfer tasks
		// (ADR-0030); a child whose start was recorded is started even if
		// this task also closes the run. Cluster mode cannot reach other
		// nodes' shards yet, so there the start fails at once.
		var refused []api.Event
		for _, ch := range children {
			if s.owned != nil {
				refused = append(refused, api.Event{Type: api.EventChildWorkflowFailed, Seq: ch.Seq, ChildWorkflowID: ch.ChildWorkflowID,
					WorkflowType: ch.WorkflowType, Failure: &api.Failure{Type: api.FailureChildStart,
						Message: "child workflows are not supported in cluster mode yet", NonRetryable: true}})
				continue
			}
			start := api.StartWorkflowRequest{WorkflowID: ch.ChildWorkflowID, WorkflowType: ch.WorkflowType,
				TaskQueue: ch.TaskQueue, Tenant: run.Tenant, Input: ch.Input}
			if err := addTransfer(tx, run.Tenant, transfer{Kind: xStartChild, Start: &start,
				Parent: &api.ParentRef{WorkflowID: run.WorkflowID, RunID: run.RunID, Seq: ch.Seq}}, now); err != nil {
				return err
			}
			transfers = true
		}
		if len(refused) > 0 && terminal == nil {
			if _, err := tx.AppendEvents(run.RunID, now, refused); err != nil {
				return err
			}
			newResults = true
		}

		if next != nil {
			// Continue-as-new: close this run and start the next one in the
			// same transaction (same workflow ID, so the same shard).
			continued = true
			closedRun = run
			closedRun.Status = api.StatusContinuedAsNew
			if err := tx.CloseRun(run.RunID, api.StatusContinuedAsNew, nil, nil, now); err != nil {
				return err
			}
			if err := tx.DeleteRunTimers(run.RunID); err != nil {
				return err
			}
			if err := tx.DeleteRunTasks(run.RunID); err != nil {
				return err
			}
			if err := tx.InsertRun(*next); err != nil {
				return err
			}
			if _, err := tx.AppendEvents(next.RunID, now, []api.Event{{Type: api.EventWorkflowStarted,
				WorkflowType: next.WorkflowType, TaskQueue: next.TaskQueue, Input: terminal.Input,
				ContinuedFromRunID: run.RunID, Parent: next.Parent}}); err != nil {
				return err
			}
			id, created, err := tx.EnsureWorkflowTask(*next, now)
			ob.addNewWorkflowTask(shard, *next, id, created, now)
			return err
		}

		if terminal != nil {
			status := api.StatusCompleted
			if terminal.Type == api.CommandFailWorkflow {
				status = api.StatusFailed
				// A workflow that stops with ErrCanceled after a cancel request
				// is canceled, not failed (ADR-0029).
				if terminal.Failure != nil && terminal.Failure.Type == api.FailureCanceled {
					asked, err := tx.HasEventsAfter(run.RunID, 0, []api.EventType{api.EventWorkflowCancelRequested})
					if err != nil {
						return err
					}
					if asked {
						status = api.StatusCanceled
					}
				}
			}
			closedRun = run
			closedRun.Status = status
			if err := tx.CloseRun(run.RunID, status, terminal.Result, terminal.Failure, now); err != nil {
				return err
			}
			notified, err := notifyParent(tx, run, status, terminal.Result, terminal.Failure, now)
			if err != nil {
				return err
			}
			transfers = transfers || notified
			// Outstanding activities and timers of a closed run are abandoned (I2).
			if err := tx.DeleteRunTimers(run.RunID); err != nil {
				return err
			}
			return tx.DeleteRunTasks(run.RunID)
		}

		for _, tm := range timers {
			if err := tx.InsertTimer(tm); err != nil {
				return err
			}
			startedTimer = true
		}

		scheduledIdx := 0
		for _, ev := range appended {
			if ev.Type != api.EventActivityScheduled {
				continue
			}
			sch := schedules[scheduledIdx]
			scheduledIdx++
			payload, err := json.Marshal(sch)
			if err != nil {
				return err
			}
			at := store.Task{
				Kind: store.KindActivity, TaskQueue: run.TaskQueue, Tenant: run.Tenant,
				RunID: run.RunID, WorkflowID: run.WorkflowID, ScheduledEventID: ev.ID,
				Attempt: 1, VisibleAt: now, Payload: payload, CreatedAt: now,
			}
			if at.ID, err = tx.InsertTask(at); err != nil {
				return err
			}
			ob.add(shard, at)
		}

		if newResults {
			// Results arrived while this task was in flight; the workflow must
			// see them, so release the task for immediate re-dispatch.
			task.LeaseOwner, task.LeaseExpiresAt, task.Attempt, task.VisibleAt = "", time.Time{}, 1, now
			ob.add(shard, task)
			return tx.UpdateTask(task)
		}
		return tx.DeleteTask(task.ID)
	})
	if err != nil {
		return mapErr(err)
	}
	if closedRun.RunID != "" {
		s.runClosed(shard, closedRun)
	}
	switch {
	case closed || rejected:
		s.sticky.drop(runID)
	case recorded:
		s.sticky.set(runID, stickyEntry{worker: req.WorkerID, seen: req.SeenEventID})
	}
	s.publish(ob)
	if rejected {
		return api.Errorf(api.CodeUnhandledEvents, "events arrived after seen_event_id %d; workflow task re-dispatched", req.SeenEventID)
	}
	if startedTimer {
		s.wakeTimers(shard)
	}
	if transfers {
		s.wakeTransfers(shard)
	}
	if continued {
		s.m.started.Add(1)
	}
	return nil
}

// SignalWorkflow delivers a signal to the open run of a workflow: it appends
// SignalReceived and ensures a workflow task, in one transaction.
func (s *Service) SignalWorkflow(ctx context.Context, workflowID string, req api.SignalRequest) error {
	if req.Name == "" {
		return api.Errorf(api.CodeBadRequest, "signal name is required")
	}
	now := s.clk.Now()
	shard, _ := s.shardFor(workflowID)
	var ob outbox
	err := s.tx(ctx, shard, opSignal, func(tx store.Tx) error {
		ob = nil
		// Resolve inside the transaction so the run can't close between
		// the lookup and the append. (Never use st.* here: the shard has a
		// single connection and this transaction holds it.)
		run, err := tx.GetLatestRun(workflowID)
		if err != nil {
			return err
		}
		if run.Status != api.StatusRunning {
			return api.Errorf(api.CodeNotRunning, "workflow %s is %s", workflowID, run.Status)
		}
		if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{Type: api.EventSignalReceived, SignalName: req.Name, Input: req.Payload}}); err != nil {
			return err
		}
		id, created, err := tx.EnsureWorkflowTask(run, now)
		ob.addNewWorkflowTask(shard, run, id, created, now)
		return err
	})
	if err != nil {
		return mapErr(err)
	}
	s.publish(ob)
	s.m.signals.Add(1)
	return nil
}

// FailWorkflowTask records a workflow task failure (panic, non-determinism).
// The run is NOT failed; the task is retried with backoff so a fixed deploy
// can un-stick it (ADR-0004).
func (s *Service) FailWorkflowTask(ctx context.Context, req api.FailWorkflowTaskRequest) error {
	now := s.clk.Now()
	var ob outbox
	shard, _, _ := s.splitTaskID(req.TaskID)
	err := s.onTaskShard(ctx, req.TaskID, opFailWorkflow, func(tx store.Tx, localID int64) error {
		ob = nil
		task, err := leasedTask(tx, store.KindWorkflow, localID, req.LeaseToken)
		if err != nil {
			return err
		}
		f := req.Failure
		if err := tx.SetLastTaskFailure(task.RunID, &f, now); err != nil {
			return err
		}
		delay := Backoff(s.cfg.WorkflowTaskRetry, task.Attempt, s.jitter())
		task.Attempt++
		task.LeaseOwner, task.LeaseExpiresAt, task.VisibleAt = "", time.Time{}, now.Add(delay)
		ob.add(shard, task)
		return tx.UpdateTask(task)
	})
	if err != nil {
		return mapErr(err)
	}
	s.publish(ob)
	s.m.wfTaskFailures.Add(1)
	return nil
}

// CompleteActivityTask records an activity result.
func (s *Service) CompleteActivityTask(ctx context.Context, req api.CompleteActivityTaskRequest) error {
	now := s.clk.Now()
	var ob outbox
	var recorded bool
	shard, _, _ := s.splitTaskID(req.TaskID)
	err := s.onTaskShard(ctx, req.TaskID, opCompleteActivity, func(tx store.Tx, localID int64) error {
		ob = nil
		recorded = false
		task, err := leasedTask(tx, store.KindActivity, localID, req.LeaseToken)
		if err != nil {
			return err
		}
		run, err := tx.GetRun(task.RunID)
		if err != nil {
			return err
		}
		if run.Status != api.StatusRunning {
			return tx.DeleteTask(task.ID)
		}
		var sch activitySchedule
		if err := json.Unmarshal(task.Payload, &sch); err != nil {
			return err
		}
		if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{
			Type: api.EventActivityCompleted, Seq: sch.Seq, ActivityName: sch.ActivityName,
			Attempt: task.Attempt, Result: req.Result,
		}}); err != nil {
			return err
		}
		recorded = true
		if err := tx.DeleteTask(task.ID); err != nil {
			return err
		}
		id, created, err := tx.EnsureWorkflowTask(run, now)
		ob.addNewWorkflowTask(shard, run, id, created, now)
		return err
	})
	if err != nil {
		return mapErr(err)
	}
	s.publish(ob)
	if recorded {
		s.m.actCompleted.Add(1)
	}
	return nil
}

// FailActivityTask records a failed activity attempt and retries or gives up.
func (s *Service) FailActivityTask(ctx context.Context, req api.FailActivityTaskRequest) error {
	now := s.clk.Now()
	var ob outbox
	var out failOutcome
	shard, _, _ := s.splitTaskID(req.TaskID)
	err := s.onTaskShard(ctx, req.TaskID, opFailActivity, func(tx store.Tx, localID int64) error {
		ob = nil
		task, err := leasedTask(tx, store.KindActivity, localID, req.LeaseToken)
		if err != nil {
			return err
		}
		out, err = s.applyActivityFailure(tx, shard, task, req.Failure, now, &ob)
		return err
	})
	if err != nil {
		return mapErr(err)
	}
	s.publish(ob)
	s.m.countFailure(out)
	return nil
}

// applyActivityFailure is shared by explicit failures and lease expiry.
// Tasks it makes visible are added to ob.
func (s *Service) applyActivityFailure(tx store.Tx, shard int, task store.Task, f api.Failure, now time.Time, ob *outbox) (failOutcome, error) {
	run, err := tx.GetRun(task.RunID)
	if err != nil {
		return failNone, err
	}
	if run.Status != api.StatusRunning {
		return failNone, tx.DeleteTask(task.ID)
	}
	var sch activitySchedule
	if err := json.Unmarshal(task.Payload, &sch); err != nil {
		return failNone, err
	}
	p := sch.RetryPolicy
	canRetry := !f.NonRetryable && (p.MaximumAttempts < 0 || task.Attempt < p.MaximumAttempts)
	if canRetry {
		// Record the paid-for attempt durably (budgets and the debugger
		// need every attempt, not only the last one).
		if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{
			Type: api.EventActivityAttemptFailed, Seq: sch.Seq, ActivityName: sch.ActivityName,
			Attempt: task.Attempt, Failure: &f,
		}}); err != nil {
			return failNone, err
		}
		delay := Backoff(p, task.Attempt, s.jitter())
		task.Attempt++
		task.LeaseOwner, task.LeaseExpiresAt, task.VisibleAt = "", time.Time{}, now.Add(delay)
		ob.add(shard, task)
		return failRetried, tx.UpdateTask(task)
	}
	if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{
		Type: api.EventActivityFailed, Seq: sch.Seq, ActivityName: sch.ActivityName,
		Attempt: task.Attempt, Failure: &f,
	}}); err != nil {
		return failNone, err
	}
	if err := tx.DeleteTask(task.ID); err != nil {
		return failNone, err
	}
	id, created, err := tx.EnsureWorkflowTask(run, now)
	ob.addNewWorkflowTask(shard, run, id, created, now)
	return failFinal, err
}

// RecordActivityHeartbeat extends an activity lease by one heartbeat
// timeout (capped at the attempt's start-to-close deadline). A stale_lease
// error tells the worker its attempt was given away and it should stop.
func (s *Service) RecordActivityHeartbeat(ctx context.Context, req api.HeartbeatRequest) error {
	now := s.clk.Now()
	err := s.onTaskShard(ctx, req.TaskID, opHeartbeat, func(tx store.Tx, localID int64) error {
		task, err := leasedTask(tx, store.KindActivity, localID, req.LeaseToken)
		if err != nil {
			return err
		}
		var sch activitySchedule
		if err := json.Unmarshal(task.Payload, &sch); err != nil {
			return err
		}
		if sch.HeartbeatTimeout <= 0 {
			return nil // lease already covers start-to-close
		}
		task.LeaseExpiresAt = sch.leaseUntil(task.StartedAt, now)
		return tx.UpdateTask(task)
	})
	return mapErr(err)
}

// LeasedTasks lists tasks currently leased by owner (all owners if "").
// Used by the chaos harness to find the work a killed worker was holding.
func (s *Service) LeasedTasks(ctx context.Context, owner string) ([]api.LeasedTask, error) {
	out := []api.LeasedTask{}
	for shard, st := range s.shards {
		tasks, err := st.ListTasks(ctx, store.TaskFilter{LeaseOwner: owner})
		if err != nil {
			return nil, err
		}
		for _, t := range tasks {
			if !t.Leased() {
				continue
			}
			lt := api.LeasedTask{
				TaskID: TaskID(shard, t.ID), Shard: shard, Kind: string(t.Kind), RunID: t.RunID, WorkflowID: t.WorkflowID,
				ScheduledEventID: t.ScheduledEventID, Attempt: t.Attempt,
				LeaseOwner: t.LeaseOwner, LeaseExpiresAt: t.LeaseExpiresAt,
			}
			if t.Kind == store.KindActivity {
				var sch activitySchedule
				if json.Unmarshal(t.Payload, &sch) == nil {
					lt.Seq = sch.Seq
				}
			}
			out = append(out, lt)
		}
	}
	return out, nil
}

// ReapExpiredLeases handles tasks whose lease expired (worker died or is too
// slow), on every shard. Workflow tasks are released; activity tasks count
// as a timed-out attempt and go through the normal retry path. Returns how
// many it handled.
func (s *Service) ReapExpiredLeases(ctx context.Context) (int, error) {
	total := 0
	for i := range s.shards {
		if !s.Serves(i) {
			continue
		}
		n, err := s.reapShard(ctx, i)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (s *Service) reapShard(ctx context.Context, shard int) (int, error) {
	now := s.clk.Now()
	var ob outbox
	var n int
	var outs []failOutcome
	err := s.tx(ctx, shard, opReap, func(tx store.Tx) error {
		ob = nil
		outs = outs[:0]
		expired, err := tx.ExpiredLeases(now, 256)
		if err != nil {
			return err
		}
		n = len(expired)
		for _, t := range expired {
			switch t.Kind {
			case store.KindWorkflow:
				// Keep the original visible_at: polls serve oldest-visible
				// first, so work recovered from a dead worker goes ahead of
				// newer tasks instead of queueing behind the whole backlog.
				// (Measured: EVIDENCE E7.)
				t.LeaseOwner, t.LeaseExpiresAt = "", time.Time{}
				if err := tx.UpdateTask(t); err != nil {
					return err
				}
				ob.add(shard, t)
			case store.KindTransfer:
				// The transfer loop died mid-step (ADR-0030); the step is
				// idempotent, so make it due again.
				t.LeaseOwner, t.LeaseExpiresAt = "", time.Time{}
				if err := tx.UpdateTask(t); err != nil {
					return err
				}
			case store.KindActivity:
				f := api.Failure{Type: api.FailureHeartbeat, Message: fmt.Sprintf("no heartbeat from %q within heartbeat timeout", t.LeaseOwner)}
				var sch activitySchedule
				if err := json.Unmarshal(t.Payload, &sch); err == nil && !now.Before(t.StartedAt.Add(sch.StartToCloseTimeout)) {
					f = api.Failure{Type: api.FailureTimeout, Message: fmt.Sprintf("attempt by %q exceeded start-to-close %v", t.LeaseOwner, sch.StartToCloseTimeout)}
				}
				out, err := s.applyActivityFailure(tx, shard, t, f, now, &ob)
				if err != nil {
					return err
				}
				outs = append(outs, out)
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	s.publish(ob)
	for _, o := range outs {
		s.m.countFailure(o)
	}
	s.m.leasesExpired.Add(int64(n))
	return n, nil
}

// ScanTasks re-adds every unleased task in every shard to the matcher.
// Refs already held are ignored, so it is idempotent. Called at startup
// (the in-memory index is empty after a restart) and periodically as a
// safety net. Returns how many refs were actually added (i.e. tasks the
// index was missing).
func (s *Service) ScanTasks(ctx context.Context) (int, error) {
	added := 0
	for shard := range s.shards {
		if !s.Serves(shard) {
			continue
		}
		n, err := s.scanShard(ctx, shard)
		added += n
		if err != nil {
			return added, err
		}
	}
	return added, nil
}

// RunTaskScanner scans once immediately, then every ScanInterval.
func (s *Service) RunTaskScanner(ctx context.Context) {
	for {
		if n, err := s.ScanTasks(ctx); err != nil && ctx.Err() == nil {
			s.log.Error("task scanner", "err", err)
		} else if n > 0 {
			s.log.Debug("task scanner added refs", "count", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.clk.After(s.cfg.ScanInterval):
		}
	}
}

// RunReaper calls ReapExpiredLeases every ReaperInterval until ctx is done.
func (s *Service) RunReaper(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.clk.After(s.cfg.ReaperInterval):
		}
		if n, err := s.ReapExpiredLeases(ctx); err != nil && ctx.Err() == nil {
			s.log.Error("reaper", "err", err)
		} else if n > 0 {
			s.log.Debug("reaped expired leases", "count", n)
		}
	}
}

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	var ae *api.Error
	switch {
	case errors.As(err, &ae):
		return ae
	case errors.Is(err, store.ErrNotFound):
		return api.Errorf(api.CodeNotFound, "%v", err)
	case errors.Is(err, store.ErrAlreadyStarted):
		return api.Errorf(api.CodeAlreadyStarted, "%v", err)
	case errors.Is(err, store.ErrConflict):
		return api.Errorf(api.CodeConflict, "%v", err)
	case store.IsUnavailable(err):
		return api.Errorf(api.CodeUnavailable, "store unavailable: %v", err)
	}
	return err
}
