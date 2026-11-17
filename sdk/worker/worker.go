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

	"tenacity/api"
	"tenacity/sdk/activity"
	"tenacity/sdk/workflow"
)

// TaskService is what a worker needs from the server. Both *client.Client
// (over HTTP) and the in-process server implement it.
type TaskService interface {
	PollWorkflowTask(context.Context, api.PollRequest) (*api.WorkflowTask, error)
	CompleteWorkflowTask(context.Context, api.CompleteWorkflowTaskRequest) error
	FailWorkflowTask(context.Context, api.FailWorkflowTaskRequest) error
	PollActivityTask(context.Context, api.PollRequest) (*api.ActivityTask, error)
	CompleteActivityTask(context.Context, api.CompleteActivityTaskRequest) error
	FailActivityTask(context.Context, api.FailActivityTaskRequest) error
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
}

// Worker polls one task queue.
type Worker struct {
	svc        TaskService
	opts       Options
	log        *slog.Logger
	workflows  map[string]workflow.Func
	activities map[string]ActivityFunc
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
	return &Worker{
		svc: svc, opts: opts, log: opts.Logger.With("worker", opts.WorkerID),
		workflows: map[string]workflow.Func{}, activities: map[string]ActivityFunc{},
	}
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
	return nil
}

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
	t, err := w.svc.PollWorkflowTask(ctx, api.PollRequest{TaskQueue: w.opts.TaskQueue, WorkerID: w.opts.WorkerID})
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
	res, err := workflow.Replay(fn, workflow.Info{
		WorkflowID: t.WorkflowID, RunID: t.RunID, WorkflowType: t.WorkflowType, TaskQueue: t.TaskQueue,
	}, t.History)
	if err != nil {
		f := api.Failure{Type: api.FailureInternal, Message: err.Error()}
		var nd *workflow.NonDeterminismError
		var pe *workflow.PanicError
		switch {
		case errors.As(err, &nd):
			f.Type = api.FailureNonDeterminism
			w.log.Error("non-determinism detected", "workflow_id", t.WorkflowID, "diff", err.Error())
		case errors.As(err, &pe):
			f.Type, f.Details = api.FailurePanic, pe.Stack
		}
		return w.failWF(ctx, t, f)
	}
	err = w.svc.CompleteWorkflowTask(ctx, api.CompleteWorkflowTaskRequest{
		TaskID: t.TaskID, LeaseToken: t.LeaseToken, WorkerID: w.opts.WorkerID,
		SeenEventID: res.SeenEventID, Commands: res.Commands,
	})
	return ignoreStale(err)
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
	deadline := time.Now().Add(t.StartToCloseTimeout)
	actx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	actx = activity.WithInfo(actx, activity.Info{
		WorkflowID: t.WorkflowID, RunID: t.RunID, ActivityName: t.ActivityName, Seq: t.Seq,
		Attempt: t.Attempt, IdempotencyKey: t.IdempotencyKey, Deadline: deadline,
	})
	result, err := safeCall(actx, fn, t.Input)
	if ctx.Err() != nil {
		// Worker shutting down: abandon; the lease will expire.
		return nil
	}
	if err != nil {
		return w.failAct(ctx, t, api.Failure{
			Type: api.FailureApplication, Message: err.Error(), NonRetryable: activity.IsNonRetryable(err),
		})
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

func safeCall(ctx context.Context, fn ActivityFunc, in json.RawMessage) (res any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("activity panicked: %v\n%s", r, debug.Stack())
		}
	}()
	return fn(ctx, in)
}

// A stale lease means another attempt owns the task now; our result is
// discarded by design (I5), which is not a worker error.
func ignoreStale(err error) error {
	if api.IsCode(err, api.CodeStaleLease) {
		return nil
	}
	return err
}
