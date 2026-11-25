package workflow

import (
	"encoding/json"
	"fmt"

	"github.com/kaushik-3009/tenacity/api"
)

// ChildWorkflowOptions configure ExecuteChildWorkflow. Zero fields take
// defaults.
type ChildWorkflowOptions struct {
	// WorkflowID of the child. The default, "<parent ID>-child<seq>-<first 8
	// characters of the parent run ID>", is unique per call. Set it to make the child
	// addressable (signals, cancel) or to keep two runs from starting the
	// same child: a start whose ID already has an open run fails with
	// ChildWorkflowStartFailed.
	WorkflowID string
	// TaskQueue of the child (default: the parent's).
	TaskQueue string
}

// ChildWorkflowError is returned by a child workflow's Future when the child
// failed, was canceled or terminated, or could not be started.
type ChildWorkflowError struct {
	WorkflowID   string
	RunID        string // "" if it never started
	WorkflowType string
	Status       api.Status // how the child closed; "" if it never started
	Failure      api.Failure
}

func (e *ChildWorkflowError) Error() string {
	if e.Status == "" {
		return fmt.Sprintf("child workflow %s (%s) did not start: %s", e.WorkflowID, e.WorkflowType, e.Failure.Error())
	}
	return fmt.Sprintf("child workflow %s (%s) %s: %s", e.WorkflowID, e.WorkflowType, e.Status, e.Failure.Error())
}

// ExecuteChildWorkflow starts workflowType as a child workflow and returns
// a future for its result (ADR-0030). The child is a workflow of its own,
// with its own history and ID, run by whichever worker polls its task queue;
// it may live on another shard. Its result reaches the parent as a history
// event, so the parent can wait for it across restarts like an activity.
//
// The child outlives a parent that closes first (it is abandoned, not
// stopped). Cancelling the parent does not cancel the child.
func ExecuteChildWorkflow(ctx Context, workflowType string, input any, opts ...ChildWorkflowOptions) Future {
	c := ctx.impl()
	e := c.env
	f := &future{}
	if c.canceled() {
		f.settle(nil, ErrCanceled)
		return f
	}
	var o ChildWorkflowOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	raw, err := marshalInput(input)
	if err != nil {
		f.settle(nil, fmt.Errorf("encode input of child workflow %s: %w", workflowType, err))
		return f
	}
	seq := e.nextSeq
	e.nextSeq++
	if o.WorkflowID == "" {
		run := e.info.RunID
		if len(run) > 8 {
			run = run[:8]
		}
		o.WorkflowID = fmt.Sprintf("%s-child%d-%s", e.info.WorkflowID, seq, run)
	}
	e.pending[seq] = f
	e.issue(api.Command{Type: api.CommandStartChildWorkflow, Seq: seq, ChildWorkflowID: o.WorkflowID,
		WorkflowType: workflowType, TaskQueue: o.TaskQueue, Input: raw})
	return f
}

// ContinueAsNewError, returned by a workflow function, closes the run and
// starts a new run of the same workflow ID with fresh history and Input
// (ADR-0030). Create it with NewContinueAsNewError.
type ContinueAsNewError struct {
	Input json.RawMessage
	// WorkflowType and TaskQueue of the next run (default: this run's).
	WorkflowType string
	TaskQueue    string
}

func (e *ContinueAsNewError) Error() string { return "continue as new" }

// NewContinueAsNewError returns the error a workflow returns to continue as
// a new run with input: long-lived agents and loops use it to keep history
// bounded. Signals the workflow has seen but not received are not carried
// over (drain channels with ReceiveAsync first); signals it has not seen yet
// make the server refuse the close and run another task, so none are lost
// unseen.
func NewContinueAsNewError(ctx Context, input any) error {
	raw, err := marshalInput(input)
	if err != nil {
		return fmt.Errorf("encode continue-as-new input: %w", err)
	}
	return &ContinueAsNewError{Input: raw}
}

// HistoryLength is the number of history events the current workflow task
// can see. It is deterministic, so workflows can use it to decide when to
// continue as new.
func HistoryLength(ctx Context) int64 { return ctx.impl().env.historyLen }
