// Package workflow is the API available to workflow code.
//
// Workflow code must be deterministic: given the same history it must issue
// the same commands in the same order. Use the functions in this package
// instead of goroutines (Go), channels/selects (Future), time.Now (Now) and
// direct I/O (activities). Violations that change commands are detected on
// replay and reported as *NonDeterminismError.
package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"tenacity/api"
)

// Func is the type-erased workflow function the worker registers.
type Func func(ctx Context, input json.RawMessage) (any, error)

// Info describes the running workflow.
type Info struct {
	WorkflowID   string
	RunID        string
	WorkflowType string
	TaskQueue    string
}

// Context is passed to workflow code. It is not a context.Context.
type Context interface {
	impl() *wctx
}

// ActivityOptions configure ExecuteActivity.
type ActivityOptions struct {
	StartToCloseTimeout time.Duration
	// HeartbeatTimeout > 0 makes the worker heartbeat automatically while
	// the activity runs; a dead worker is then detected within this time
	// instead of after StartToCloseTimeout.
	HeartbeatTimeout time.Duration
	RetryPolicy      *api.RetryPolicy
}

type wctx struct {
	env  *env
	opts ActivityOptions
}

func (c *wctx) impl() *wctx { return c }

// WithActivityOptions returns a derived context whose activities use opts.
func WithActivityOptions(ctx Context, opts ActivityOptions) Context {
	c := *ctx.impl()
	c.opts = opts
	return &c
}

// GetInfo returns information about the current workflow.
func GetInfo(ctx Context) Info { return ctx.impl().env.info }

// Now returns deterministic workflow time: the timestamp of the latest event
// visible to the current workflow task. Never use time.Now in workflows.
func Now(ctx Context) time.Time { return ctx.impl().env.now }

// IsReplaying reports whether the code is re-executing already-recorded
// history. Use it only to suppress duplicate logging.
func IsReplaying(ctx Context) bool { return ctx.impl().env.replaying }

// Future is the result of an asynchronous operation.
type Future interface {
	// Get blocks the calling coroutine until the future is ready and decodes
	// the value into valuePtr (which may be nil).
	Get(ctx Context, valuePtr any) error
	IsReady() bool
}

// Settable completes a future created by NewFuture.
type Settable interface {
	Set(value any, err error)
}

type future struct {
	ready bool
	raw   json.RawMessage
	err   error
}

func (f *future) IsReady() bool { return f.ready }

func (f *future) settle(raw json.RawMessage, err error) {
	if f.ready {
		panic("workflow: future settled twice")
	}
	f.ready, f.raw, f.err = true, raw, err
}

func (f *future) Get(ctx Context, valuePtr any) error {
	ctx.impl().env.disp.block(f.IsReady)
	if f.err != nil {
		return f.err
	}
	if valuePtr != nil && len(f.raw) > 0 {
		if err := json.Unmarshal(f.raw, valuePtr); err != nil {
			return fmt.Errorf("decode result: %w", err)
		}
	}
	return nil
}

func (f *future) Set(value any, err error) {
	if err != nil {
		f.settle(nil, err)
		return
	}
	raw, mErr := json.Marshal(value)
	if mErr != nil {
		f.settle(nil, mErr)
		return
	}
	f.settle(raw, nil)
}

// NewFuture returns a future and its setter, for coordinating coroutines.
func NewFuture(ctx Context) (Future, Settable) {
	f := &future{}
	return f, f
}

// Go starts fn in a new workflow coroutine (never use the go statement).
func Go(ctx Context, fn func(ctx Context)) {
	c := *ctx.impl()
	e := c.env
	e.coSeq++
	e.disp.spawn(fmt.Sprintf("coroutine-%d", e.coSeq), func() { fn(&c) })
}

// ActivityError is returned by Future.Get when an activity failed for good
// (retries exhausted or non-retryable).
type ActivityError struct {
	ActivityName string
	Seq          int64
	Attempt      int
	Failure      api.Failure
}

func (e *ActivityError) Error() string {
	return fmt.Sprintf("activity %s (seq %d) failed after %d attempt(s): %s", e.ActivityName, e.Seq, e.Attempt, e.Failure.Error())
}

// ExecuteActivity schedules an activity and returns a future for its result.
func ExecuteActivity(ctx Context, name string, input any) Future {
	c := ctx.impl()
	e := c.env
	f := &future{}
	raw, err := marshalInput(input)
	if err != nil {
		f.settle(nil, fmt.Errorf("encode input of activity %s: %w", name, err))
		return f
	}
	seq := e.nextSeq
	e.nextSeq++
	e.pending[seq] = f
	e.issue(api.Command{
		Type: api.CommandScheduleActivity, Seq: seq, ActivityName: name, Input: raw,
		RetryPolicy: c.opts.RetryPolicy, StartToCloseTimeout: c.opts.StartToCloseTimeout,
		HeartbeatTimeout: c.opts.HeartbeatTimeout,
	})
	return f
}

// NewTimer starts a durable timer and returns a future that becomes ready
// when it fires. The timer survives worker and server restarts. A duration
// <= 0 returns an already-ready future and records nothing.
func NewTimer(ctx Context, d time.Duration) Future {
	e := ctx.impl().env
	f := &future{}
	if d <= 0 {
		f.settle(nil, nil)
		return f
	}
	seq := e.nextSeq
	e.nextSeq++
	e.pending[seq] = f
	e.issue(api.Command{Type: api.CommandStartTimer, Seq: seq, TimerDuration: d})
	return f
}

// Sleep blocks the workflow for d using a durable timer.
func Sleep(ctx Context, d time.Duration) error {
	return NewTimer(ctx, d).Get(ctx, nil)
}

func marshalInput(v any) (json.RawMessage, error) {
	if raw, ok := v.(json.RawMessage); ok {
		return raw, nil
	}
	return json.Marshal(v)
}

// failureOf converts a workflow's returned error into a Failure.
func failureOf(err error) *api.Failure {
	var f *api.Failure
	if errors.As(err, &f) {
		return f
	}
	return &api.Failure{Type: api.FailureApplication, Message: err.Error()}
}
