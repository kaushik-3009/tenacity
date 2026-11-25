// Package worker hosts workflow and activity implementations and executes
// tasks leased from the server.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// TaskService is what a worker needs from the server. Both *client.Client
// (over HTTP) and the in-process server implement it.
type TaskService interface {
	PollWorkflowTask(context.Context, api.PollRequest) (*api.WorkflowTask, error)
	CompleteWorkflowTask(context.Context, api.CompleteWorkflowTaskRequest) error
	FailWorkflowTask(context.Context, api.FailWorkflowTaskRequest) error
	// WorkflowTaskHistory returns the full history of a leased workflow
	// task's run, for a worker that was sent only a tail (ADR-0023).
	WorkflowTaskHistory(context.Context, api.TaskHistoryRequest) (api.HistoryResponse, error)
	PollActivityTask(context.Context, api.PollRequest) (*api.ActivityTask, error)
	CompleteActivityTask(context.Context, api.CompleteActivityTaskRequest) error
	FailActivityTask(context.Context, api.FailActivityTaskRequest) error
	RecordActivityHeartbeat(context.Context, api.HeartbeatRequest) error
}

// Hooks are fault-injection points for crash testing. Production workers
// leave them nil. Each hook may terminate the process.
type Hooks struct {
	// BeforeActivity runs after an activity task is leased, before user code.
	BeforeActivity func(*api.ActivityTask)
	// AfterActivity runs after user code returned (the side effect, if any,
	// has happened) and before the result is reported: failure window F3.
	AfterActivity func(*api.ActivityTask)
	// BeforeWorkflowComplete runs after replay, before commands are reported.
	BeforeWorkflowComplete func(*api.WorkflowTask)
}

// ActivityFunc is the type-erased activity function.
type ActivityFunc func(ctx context.Context, input json.RawMessage) (any, error)

// Options configure a worker.
type Options struct {
	TaskQueue       string
	WorkerID        string // default: hostname:pid
	WorkflowPollers int    // default 2
	ActivityPollers int    // default 4 (= max concurrent activities)
	Logger          *slog.Logger
	Hooks           *Hooks // test-only fault injection
	// StickyCacheSize is how many workflow executions stay in memory between
	// workflow tasks (ADR-0023). 0 = DefaultStickyCacheSize; negative = no
	// cache (every task replays the full history, as before M10).
	StickyCacheSize int
}

// Worker polls one task queue.
type Worker struct {
	svc        TaskService
	opts       Options
	log        *slog.Logger
	workflows  map[string]workflow.Func
	activities map[string]ActivityFunc

	cache  *stickyCache // nil when disabled
	shared bool         // cache belongs to a Group, which closes it
	sticky stickyCounters
}

// New creates a worker.
func New(svc TaskService, opts Options) *Worker {
	if opts.WorkerID == "" {
		host, _ := os.Hostname()
		opts.WorkerID = fmt.Sprintf("%s:%d", host, os.Getpid())
	}
	if opts.WorkflowPollers <= 0 {
		opts.WorkflowPollers = 2
	}
	if opts.ActivityPollers <= 0 {
		opts.ActivityPollers = 4
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	w := &Worker{
		svc: svc, opts: opts, log: opts.Logger.With("worker", opts.WorkerID),
		workflows: map[string]workflow.Func{}, activities: map[string]ActivityFunc{},
	}
	switch {
	case opts.StickyCacheSize == 0:
		w.cache = newStickyCache(DefaultStickyCacheSize)
	case opts.StickyCacheSize > 0:
		w.cache = newStickyCache(opts.StickyCacheSize)
	}
	return w
}

// StickyStats reports how this worker's workflow tasks were executed.
func (w *Worker) StickyStats() StickyStats {
	st := StickyStats{Hits: w.sticky.hits.Load(), Replays: w.sticky.replays.Load(),
		Stale: w.sticky.stale.Load(), Fetches: w.sticky.fetches.Load(), Exec: time.Duration(w.sticky.execNanos.Load())}
	if w.cache != nil {
		st.Cached = w.cache.len()
	}
	return st
}

// WorkflowFuncs returns a copy of the registered workflow functions (used by
// offline replay checks such as `tenacity verify`).
func (w *Worker) WorkflowFuncs() map[string]workflow.Func {
	out := make(map[string]workflow.Func, len(w.workflows))
	for k, v := range w.workflows {
		out[k] = v
	}
	return out
}

// ID returns the worker's identity.
func (w *Worker) ID() string { return w.opts.WorkerID }

// RegisterWorkflow registers a typed workflow function under name.
func RegisterWorkflow[In, Out any](w *Worker, name string, fn func(workflow.Context, In) (Out, error)) {
	w.workflows[name] = func(ctx workflow.Context, raw json.RawMessage) (any, error) {
		var in In
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, fmt.Errorf("decode workflow input: %w", err)
			}
		}
		return fn(ctx, in)
	}
}

// RegisterActivity registers a typed activity function under name.
func RegisterActivity[In, Out any](w *Worker, name string, fn func(context.Context, In) (Out, error)) {
	w.activities[name] = func(ctx context.Context, raw json.RawMessage) (any, error) {
		var in In
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, activity.NewNonRetryableError("decode activity input: "+err.Error(), err)
			}
		}
		return fn(ctx, in)
	}
}

// Run polls until ctx is cancelled. In-flight tasks are abandoned on
// shutdown; their leases expire and they are retried elsewhere (same path as
// a crash).
func (w *Worker) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for i := 0; i < w.opts.WorkflowPollers; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.loop(ctx, w.pollWorkflow) }()
	}
	for i := 0; i < w.opts.ActivityPollers; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.loop(ctx, w.pollActivity) }()
	}
	wg.Wait()
	if w.cache != nil && !w.shared {
		w.cache.closeAll()
	}
	return nil
}

// fetchError: the full history of a task could not be fetched.
type fetchError struct{ err error }

func (e *fetchError) Error() string { return "fetch full history: " + e.err.Error() }
func (e *fetchError) Unwrap() error { return e.err }

func (w *Worker) loop(ctx context.Context, once func(context.Context) error) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		if err := once(ctx); err != nil && ctx.Err() == nil {
			w.log.Warn("poll error", "err", err)
			select {
			case <-ctx.Done():
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 5*time.Second)
			continue
		}
		backoff = 100 * time.Millisecond
	}
}

func (w *Worker) pollWorkflow(ctx context.Context) error {
	t, err := w.svc.PollWorkflowTask(ctx, api.PollRequest{TaskQueue: w.opts.TaskQueue, WorkerID: w.opts.WorkerID, Sticky: w.cache != nil})
	if err != nil || t == nil {
		return err
	}
	return w.ProcessWorkflowTask(ctx, t)
}

func (w *Worker) pollActivity(ctx context.Context) error {
	t, err := w.svc.PollActivityTask(ctx, api.PollRequest{TaskQueue: w.opts.TaskQueue, WorkerID: w.opts.WorkerID})
	if err != nil || t == nil {
		return err
	}
	return w.ProcessActivityTask(ctx, t)
}

// ProcessWorkflowTask replays the task's history and reports the outcome.
// Exported so tests can drive exact interleavings.
func (w *Worker) ProcessWorkflowTask(ctx context.Context, t *api.WorkflowTask) error {
	fn, ok := w.workflows[t.WorkflowType]
	if !ok {
		return w.failWF(ctx, t, api.Failure{Type: api.FailureUnknownType, Message: "workflow type not registered: " + t.WorkflowType})
	}
	info := workflow.Info{WorkflowID: t.WorkflowID, RunID: t.RunID, WorkflowType: t.WorkflowType, TaskQueue: t.TaskQueue}
	opts := workflow.ReplayOptions{OnTask: func(tt workflow.TaskTrace) {
		for _, l := range tt.Logs {
			if !l.Replaying {
				w.log.Info(l.Msg, append([]any{"workflow_id", t.WorkflowID, "run_id", t.RunID}, l.Attrs...)...)
			}
		}
	}}
	t0 := time.Now()
	x, res, err := w.execute(ctx, fn, info, t, opts)
	w.sticky.execNanos.Add(int64(time.Since(t0)))
	if x != nil {
		// Cached only once the completion is recorded (below); until then
		// nobody else can reach it.
		defer func() {
			if x != nil {
				x.Close()
			}
		}()
	}
	var fe *fetchError
	if errors.As(err, &fe) {
		// Not the workflow's fault: drop the task; its lease times out and
		// it is dispatched again.
		return ignoreStale(fe.err)
	}
	if err != nil {
		f := api.Failure{Type: api.FailureInternal, Message: err.Error()}
		var nd *workflow.NonDeterminismError
		var ve *workflow.VersionError
		var pe *workflow.PanicError
		switch {
		case errors.As(err, &ve):
			f.Type, f.Message = api.FailureUnsupportedVersion, ve.Error()
			w.log.Error("unsupported workflow version", "workflow_id", t.WorkflowID, "change", ve.ChangeID, "version", ve.Version)
		case errors.As(err, &nd):
			f.Type = api.FailureNonDeterminism
			w.log.Error("non-determinism detected", "workflow_id", t.WorkflowID, "diff", err.Error())
		case errors.As(err, &pe):
			f.Type, f.Details = api.FailurePanic, pe.Stack
		}
		return w.failWF(ctx, t, f)
	}
	if h := w.opts.Hooks; h != nil && h.BeforeWorkflowComplete != nil {
		h.BeforeWorkflowComplete(t)
	}
	err = w.svc.CompleteWorkflowTask(ctx, api.CompleteWorkflowTaskRequest{
		TaskID: t.TaskID, LeaseToken: t.LeaseToken, WorkerID: w.opts.WorkerID,
		SeenEventID: res.SeenEventID, Commands: res.Commands,
	})
	if err == nil && x != nil && w.cache != nil && !res.Closed && !terminal(res.Commands) {
		w.cache.put(t.RunID, x)
		x = nil // owned by the cache now
	}
	return ignoreStale(err)
}

func terminal(cmds []api.Command) bool {
	for _, c := range cmds {
		if c.Type == api.CommandCompleteWorkflow || c.Type == api.CommandFailWorkflow || c.Type == api.CommandContinueAsNew {
			return true
		}
	}
	return false
}

// execute runs the workflow task: on the cached execution when the server
// sent a history tail that continues it, otherwise by replaying the full
// history (fetched if only a tail was sent). The returned execution is
// alive on success and must be cached or closed.
func (w *Worker) execute(ctx context.Context, fn workflow.Func, info workflow.Info, t *api.WorkflowTask, opts workflow.ReplayOptions) (*workflow.Execution, *workflow.Result, error) {
	var cached *workflow.Execution
	if w.cache != nil {
		cached = w.cache.take(t.RunID)
	}
	history := t.History
	if t.HistoryStart > 1 {
		if cached != nil && cached.LastEventID()+1 == t.HistoryStart {
			res, err := cached.Continue(history, opts)
			if err == nil {
				w.sticky.hits.Add(1)
				return cached, res, nil
			}
			// Continue closed it. Replaying the full history gives the
			// authoritative outcome, including real non-determinism.
			w.sticky.stale.Add(1)
			cached = nil
		}
		w.sticky.fetches.Add(1)
		full, err := w.svc.WorkflowTaskHistory(ctx, api.TaskHistoryRequest{TaskID: t.TaskID, LeaseToken: t.LeaseToken})
		if err != nil {
			if cached != nil {
				cached.Close()
			}
			return nil, nil, &fetchError{err}
		}
		history = full.Events
	}
	if cached != nil {
		w.sticky.stale.Add(1) // a full history was sent although we had the run
		cached.Close()
	}
	w.sticky.replays.Add(1)
	if w.cache == nil {
		res, err := workflow.ReplayWith(fn, info, history, opts)
		return nil, res, err
	}
	return workflow.Start(fn, info, history, opts)
}

func (w *Worker) failWF(ctx context.Context, t *api.WorkflowTask, f api.Failure) error {
	return ignoreStale(w.svc.FailWorkflowTask(ctx, api.FailWorkflowTaskRequest{TaskID: t.TaskID, LeaseToken: t.LeaseToken, Failure: f}))
}

// ProcessActivityTask runs the activity and reports the outcome.
func (w *Worker) ProcessActivityTask(ctx context.Context, t *api.ActivityTask) error {
	fn, ok := w.activities[t.ActivityName]
	if !ok {
		// Retryable: another worker on the queue may have it registered.
		return w.failAct(ctx, t, api.Failure{Type: api.FailureUnknownType, Message: "activity not registered: " + t.ActivityName})
	}
	hooks := w.opts.Hooks
	if hooks != nil && hooks.BeforeActivity != nil {
		hooks.BeforeActivity(t)
	}
	deadline := time.Now().Add(t.StartToCloseTimeout)
	actx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	actx = activity.WithInfo(actx, activity.Info{
		WorkflowID: t.WorkflowID, RunID: t.RunID, ActivityName: t.ActivityName, Seq: t.Seq,
		Attempt: t.Attempt, IdempotencyKey: t.IdempotencyKey, Deadline: deadline,
	})
	stopHB := w.heartbeat(actx, cancel, t)
	result, err := safeCall(actx, fn, t.Input)
	stopHB()
	if hooks != nil && hooks.AfterActivity != nil {
		hooks.AfterActivity(t)
	}
	if ctx.Err() != nil {
		// Worker shutting down: abandon; the lease will expire.
		return nil
	}
	if err != nil {
		f := api.Failure{Type: api.FailureApplication, Message: err.Error(), NonRetryable: activity.IsNonRetryable(err)}
		var ae *activity.Error
		if errors.As(err, &ae) {
			if ae.Type != "" {
				f.Type = ae.Type
			}
			f.Details = ae.Details
		}
		return w.failAct(ctx, t, f)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return w.failAct(ctx, t, api.Failure{Type: api.FailureApplication, Message: "encode result: " + err.Error(), NonRetryable: true})
	}
	return ignoreStale(w.svc.CompleteActivityTask(ctx, api.CompleteActivityTaskRequest{TaskID: t.TaskID, LeaseToken: t.LeaseToken, Result: raw}))
}

func (w *Worker) failAct(ctx context.Context, t *api.ActivityTask, f api.Failure) error {
	return ignoreStale(w.svc.FailActivityTask(ctx, api.FailActivityTaskRequest{TaskID: t.TaskID, LeaseToken: t.LeaseToken, Failure: f}))
}

// heartbeat sends automatic heartbeats every HeartbeatTimeout/3 while the
// activity runs. This detects a dead *worker process*; a hung activity is
// still bounded by start-to-close. If the server says the lease is gone,
// the activity's context is cancelled. Returns a stop function.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelFunc, t *api.ActivityTask) func() {
	if t.HeartbeatTimeout <= 0 {
		return func() {}
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(max(t.HeartbeatTimeout/3, 10*time.Millisecond))
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			err := w.svc.RecordActivityHeartbeat(ctx, api.HeartbeatRequest{TaskID: t.TaskID, LeaseToken: t.LeaseToken})
			if api.IsCode(err, api.CodeStaleLease) {
				w.log.Warn("activity lease lost; cancelling", "task", t.TaskID, "activity", t.ActivityName)
				cancel()
				return
			}
			if err != nil && ctx.Err() == nil {
				w.log.Warn("heartbeat failed", "task", t.TaskID, "err", err)
			}
		}
	}()
	return func() { close(stop); <-done }
}

func safeCall(ctx context.Context, fn ActivityFunc, in json.RawMessage) (res any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("activity panicked: %v\n%s", r, debug.Stack())
		}
	}()
	return fn(ctx, in)
}

// A stale lease means another attempt owns the task now; our result is
// discarded by design (I5), which is not a worker error. unhandled_events
// means the server already re-dispatched the task with newer history.
func ignoreStale(err error) error {
	if api.IsCode(err, api.CodeStaleLease) || api.IsCode(err, api.CodeUnhandledEvents) {
		return nil
	}
	return err
}
