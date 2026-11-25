// Package api defines the wire types shared by the server, the SDK and the CLI.
// Everything here is JSON-encoded over HTTP (see docs/ADR/0005).
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Status of a workflow run.
type Status string

const (
	StatusRunning   Status = "RUNNING"
	StatusCompleted Status = "COMPLETED"
	StatusFailed    Status = "FAILED"
	// StatusCanceled: the workflow returned workflow.ErrCanceled after a cancel
	// request (ADR-0029).
	StatusCanceled Status = "CANCELED"
	// StatusTerminated: an operator closed the run; no workflow code ran.
	StatusTerminated Status = "TERMINATED"
	// StatusContinuedAsNew: the run closed by starting a new run of the same
	// workflow ID with fresh history (ADR-0030).
	StatusContinuedAsNew Status = "CONTINUED_AS_NEW"
)

// EventType enumerates history events. History is append-only (invariant I1).
type EventType string

const (
	EventWorkflowStarted       EventType = "WorkflowStarted"
	EventWorkflowTaskCompleted EventType = "WorkflowTaskCompleted"
	EventActivityScheduled     EventType = "ActivityScheduled"
	EventActivityAttemptFailed EventType = "ActivityAttemptFailed"
	EventActivityCompleted     EventType = "ActivityCompleted"
	EventActivityFailed        EventType = "ActivityFailed"
	EventTimerStarted          EventType = "TimerStarted"
	EventTimerFired            EventType = "TimerFired"
	EventSignalReceived        EventType = "SignalReceived"
	EventWorkflowCompleted     EventType = "WorkflowCompleted"
	EventWorkflowFailed        EventType = "WorkflowFailed"
	// EventMarkerRecorded records a decision workflow code made once and must
	// see again on replay, such as the version chosen by workflow.GetVersion.
	EventMarkerRecorded EventType = "MarkerRecorded"
	// EventWorkflowCancelRequested asks the workflow to stop (ADR-0029). It is
	// a result event: the workflow sees it in its next task. The reason is in
	// Failure.Message.
	EventWorkflowCancelRequested EventType = "WorkflowCancelRequested"
	// EventWorkflowTerminated closes the run without running workflow code.
	// The reason is in Failure.Message.
	EventWorkflowTerminated EventType = "WorkflowTerminated"
	// EventWorkflowContinuedAsNew closes the run and names the run that
	// continues it (NewRunID), started in the same transaction (ADR-0030).
	EventWorkflowContinuedAsNew EventType = "WorkflowContinuedAsNew"
	// EventChildWorkflowScheduled records the decision to start a child
	// workflow (ChildWorkflowID, WorkflowType, TaskQueue, Input).
	EventChildWorkflowScheduled EventType = "ChildWorkflowScheduled"
	// EventChildWorkflowStarted is informational: the child's first run
	// (ChildRunID) exists. It does not wake the workflow.
	EventChildWorkflowStarted EventType = "ChildWorkflowStarted"
	// EventChildWorkflowCompleted delivers the child's result.
	EventChildWorkflowCompleted EventType = "ChildWorkflowCompleted"
	// EventChildWorkflowFailed delivers the child's failure (ChildStatus says
	// how it closed), or a failure to start it.
	EventChildWorkflowFailed EventType = "ChildWorkflowFailed"
)

// IsCommandEvent reports whether an event was produced by a workflow command
// (and therefore must be reproduced exactly on replay).
func IsCommandEvent(t EventType) bool {
	switch t {
	case EventActivityScheduled, EventTimerStarted, EventWorkflowCompleted, EventWorkflowFailed, EventMarkerRecorded,
		EventChildWorkflowScheduled, EventWorkflowContinuedAsNew:
		return true
	}
	return false
}

// IsResultEvent reports whether an event delivers a result to workflow code
// and therefore requires a new workflow task.
func IsResultEvent(t EventType) bool {
	switch t {
	case EventActivityCompleted, EventActivityFailed, EventTimerFired, EventSignalReceived, EventWorkflowCancelRequested,
		EventChildWorkflowCompleted, EventChildWorkflowFailed:
		return true
	}
	return false
}

// ResultEventTypes lists every result event type.
var ResultEventTypes = []EventType{EventActivityCompleted, EventActivityFailed, EventTimerFired, EventSignalReceived,
	EventWorkflowCancelRequested, EventChildWorkflowCompleted, EventChildWorkflowFailed}

// IsTerminal reports whether the event closes the run.
func IsTerminal(t EventType) bool {
	return t == EventWorkflowCompleted || t == EventWorkflowFailed || t == EventWorkflowTerminated || t == EventWorkflowContinuedAsNew
}

// IsClosed reports whether a run with this status is closed.
func (s Status) IsClosed() bool { return s != StatusRunning && s != "" }

// RetryPolicy controls activity retries. Zero fields take server defaults.
// MaximumAttempts: 0 = server default, negative = unlimited.
type RetryPolicy struct {
	InitialInterval    time.Duration `json:"initial_interval,omitempty"`
	BackoffCoefficient float64       `json:"backoff_coefficient,omitempty"`
	MaximumInterval    time.Duration `json:"maximum_interval,omitempty"`
	MaximumAttempts    int           `json:"maximum_attempts,omitempty"`
}

// Failure is a serialisable error.
type Failure struct {
	Message      string `json:"message"`
	Type         string `json:"type,omitempty"`
	NonRetryable bool   `json:"non_retryable,omitempty"`
	Details      string `json:"details,omitempty"`
}

func (f *Failure) Error() string {
	if f == nil {
		return "<nil failure>"
	}
	if f.Type != "" {
		return f.Type + ": " + f.Message
	}
	return f.Message
}

// Failure types produced by the engine.
const (
	FailureApplication    = "ApplicationError"
	FailureTimeout        = "StartToCloseTimeout"
	FailureHeartbeat      = "HeartbeatTimeout"
	FailureNonDeterminism = "NonDeterminism"
	FailurePanic          = "Panic"
	// FailureUnsupportedVersion: the run's recorded version for a change is
	// outside what the worker's code supports (workflow.GetVersion).
	FailureUnsupportedVersion = "UnsupportedVersion"
	FailureUnknownType        = "UnknownType"
	// FailureCanceled: the workflow stopped after a cancel request.
	FailureCanceled = "Canceled"
	// FailureTerminated: an operator terminated the run.
	FailureTerminated = "Terminated"
	FailureInternal   = "Internal"
	// FailureChildStart: a child workflow could not be started (its
	// workflow ID already has an open run, or the server refused it).
	FailureChildStart = "ChildWorkflowStartFailed"
)

// Event is one entry in a run's history. It is a flat struct; which fields are
// set depends on Type.
type Event struct {
	ID   int64     `json:"id"`
	Type EventType `json:"type"`
	Time time.Time `json:"time"`

	// WorkflowStarted
	WorkflowType string          `json:"workflow_type,omitempty"`
	TaskQueue    string          `json:"task_queue,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`

	// WorkflowTaskCompleted: the last event ID the worker had seen when it
	// produced the commands that follow this event. Replay uses it to deliver
	// results in exactly the batches the original execution saw.
	SeenEventID int64  `json:"seen_event_id,omitempty"`
	WorkerID    string `json:"worker_id,omitempty"`

	// Activity* events
	Seq                 int64           `json:"seq,omitempty"`
	ActivityName        string          `json:"activity_name,omitempty"`
	IdempotencyKey      string          `json:"idempotency_key,omitempty"`
	RetryPolicy         *RetryPolicy    `json:"retry_policy,omitempty"`
	StartToCloseTimeout time.Duration   `json:"start_to_close_timeout,omitempty"`
	HeartbeatTimeout    time.Duration   `json:"heartbeat_timeout,omitempty"`
	Attempt             int             `json:"attempt,omitempty"`
	Result              json.RawMessage `json:"result,omitempty"`
	Failure             *Failure        `json:"failure,omitempty"`

	// TimerStarted: requested duration and the absolute fire time the server
	// computed. TimerFired.Time - FireAt is the firing lag.
	TimerDuration time.Duration `json:"timer_duration,omitempty"`
	FireAt        *time.Time    `json:"fire_at,omitempty"`

	// SignalReceived: signal name; payload is in Input.
	SignalName string `json:"signal_name,omitempty"`

	// MarkerRecorded: the marker's name; its value is in Input.
	MarkerName string `json:"marker_name,omitempty"`

	// WorkflowStarted of a run that continues another (ADR-0030), of a child
	// workflow's run, or of a run a schedule started.
	ContinuedFromRunID string     `json:"continued_from_run_id,omitempty"`
	Parent             *ParentRef `json:"parent,omitempty"`
	ScheduleID         string     `json:"schedule_id,omitempty"`

	// WorkflowContinuedAsNew: the run that continues this one. Its type,
	// queue and input are in WorkflowType, TaskQueue and Input.
	NewRunID string `json:"new_run_id,omitempty"`

	// ChildWorkflow* events. Seq is the command's sequence number; the
	// child's type, queue and input are in WorkflowType, TaskQueue, Input.
	ChildWorkflowID string `json:"child_workflow_id,omitempty"`
	ChildRunID      string `json:"child_run_id,omitempty"`
	ChildStatus     Status `json:"child_status,omitempty"`
}

// ParentRef points from a child workflow's runs to the parent run and the
// command that started the child.
type ParentRef struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	Seq        int64  `json:"seq"`
}

// CommandType enumerates what workflow code can ask the server to do.
type CommandType string

const (
	CommandScheduleActivity CommandType = "ScheduleActivity"
	CommandStartTimer       CommandType = "StartTimer"
	CommandCompleteWorkflow CommandType = "CompleteWorkflow"
	CommandFailWorkflow     CommandType = "FailWorkflow"
	// CommandRecordMarker records MarkerName with Input (ADR-0027).
	CommandRecordMarker CommandType = "RecordMarker"
	// CommandStartChildWorkflow starts ChildWorkflowID running WorkflowType
	// on TaskQueue with Input; its result is delivered at Seq (ADR-0030).
	CommandStartChildWorkflow CommandType = "StartChildWorkflow"
	// CommandContinueAsNew closes the run and starts a new run of the same
	// workflow ID with Input. WorkflowType and TaskQueue default to the
	// current run's.
	CommandContinueAsNew CommandType = "ContinueAsNew"
)

// EventTypeFor returns the history event a command is recorded as.
func (c CommandType) EventTypeFor() EventType {
	switch c {
	case CommandScheduleActivity:
		return EventActivityScheduled
	case CommandStartTimer:
		return EventTimerStarted
	case CommandCompleteWorkflow:
		return EventWorkflowCompleted
	case CommandFailWorkflow:
		return EventWorkflowFailed
	case CommandRecordMarker:
		return EventMarkerRecorded
	case CommandStartChildWorkflow:
		return EventChildWorkflowScheduled
	case CommandContinueAsNew:
		return EventWorkflowContinuedAsNew
	}
	return ""
}

// Command is produced by workflow code during a workflow task.
type Command struct {
	Type                CommandType     `json:"type"`
	Seq                 int64           `json:"seq,omitempty"`
	ActivityName        string          `json:"activity_name,omitempty"`
	Input               json.RawMessage `json:"input,omitempty"`
	RetryPolicy         *RetryPolicy    `json:"retry_policy,omitempty"`
	StartToCloseTimeout time.Duration   `json:"start_to_close_timeout,omitempty"`
	HeartbeatTimeout    time.Duration   `json:"heartbeat_timeout,omitempty"`
	TimerDuration       time.Duration   `json:"timer_duration,omitempty"`
	Result              json.RawMessage `json:"result,omitempty"`
	Failure             *Failure        `json:"failure,omitempty"`
	// RecordMarker: the marker's name; its value is in Input.
	MarkerName string `json:"marker_name,omitempty"`
	// StartChildWorkflow and ContinueAsNew.
	ChildWorkflowID string `json:"child_workflow_id,omitempty"`
	WorkflowType    string `json:"workflow_type,omitempty"`
	TaskQueue       string `json:"task_queue,omitempty"`
}

// IdempotencyKey derives the stable key for an activity. It is a pure function
// of history, so every attempt on every worker carries the same key (ADR-0003).
func IdempotencyKey(workflowID, runID string, seq int64) string {
	return fmt.Sprintf("%s/%s/%d", workflowID, runID, seq)
}

// ---- Requests / responses ----

type StartWorkflowRequest struct {
	WorkflowID   string          `json:"workflow_id"`
	WorkflowType string          `json:"workflow_type"`
	TaskQueue    string          `json:"task_queue"`
	Tenant       string          `json:"tenant,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`
}

type StartWorkflowResponse struct {
	RunID string `json:"run_id"`
}

type PollRequest struct {
	TaskQueue string `json:"task_queue"`
	WorkerID  string `json:"worker_id"`
	// Sticky: the worker keeps executions cached between workflow tasks and
	// accepts a history tail (ADR-0023).
	Sticky bool `json:"sticky,omitempty"`
}

type WorkflowTask struct {
	TaskID       int64   `json:"task_id"`
	LeaseToken   int64   `json:"lease_token"`
	RunID        string  `json:"run_id"`
	WorkflowID   string  `json:"workflow_id"`
	WorkflowType string  `json:"workflow_type"`
	TaskQueue    string  `json:"task_queue"`
	Attempt      int     `json:"attempt"`
	History      []Event `json:"history"`
	// HistoryStart is the ID of History[0]. Above 1, History is only the
	// tail after the event the worker's cached execution has seen; a worker
	// without that execution fetches the rest (ADR-0023).
	HistoryStart int64 `json:"history_start,omitempty"`
}

// TaskHistoryRequest asks for the full history of a leased workflow task.
type TaskHistoryRequest struct {
	TaskID     int64 `json:"task_id"`
	LeaseToken int64 `json:"lease_token"`
}

// StickyStats counts how workflow-task histories were served (ADR-0023).
type StickyStats struct {
	TailTasks  int64 `json:"tail_tasks"`
	FullTasks  int64 `json:"full_tasks"`
	TailEvents int64 `json:"tail_events"`
	FullEvents int64 `json:"full_events"`
	Fetches    int64 `json:"full_history_fetches"` // tails a worker could not use
	Runs       int64 `json:"runs_tracked"`
}

type CompleteWorkflowTaskRequest struct {
	TaskID      int64     `json:"task_id"`
	LeaseToken  int64     `json:"lease_token"`
	WorkerID    string    `json:"worker_id"`
	SeenEventID int64     `json:"seen_event_id"`
	Commands    []Command `json:"commands"`
}

type FailWorkflowTaskRequest struct {
	TaskID     int64   `json:"task_id"`
	LeaseToken int64   `json:"lease_token"`
	Failure    Failure `json:"failure"`
}

type ActivityTask struct {
	TaskID              int64           `json:"task_id"`
	LeaseToken          int64           `json:"lease_token"`
	RunID               string          `json:"run_id"`
	WorkflowID          string          `json:"workflow_id"`
	Seq                 int64           `json:"seq"`
	ActivityName        string          `json:"activity_name"`
	Input               json.RawMessage `json:"input,omitempty"`
	Attempt             int             `json:"attempt"`
	IdempotencyKey      string          `json:"idempotency_key"`
	StartToCloseTimeout time.Duration   `json:"start_to_close_timeout"`
	// HeartbeatTimeout > 0: the worker must heartbeat at least this often or
	// the attempt is considered dead (worker crash detection).
	HeartbeatTimeout time.Duration `json:"heartbeat_timeout,omitempty"`
	// VisibleAt is when this attempt became dispatchable (the
	// ActivityScheduled commit for attempt 1, the retry due time after);
	// DispatchedAt is when the server granted the lease. Both are server
	// clock; DispatchedAt - VisibleAt is the dispatch latency (DESIGN 8).
	VisibleAt    time.Time `json:"visible_at,omitempty"`
	DispatchedAt time.Time `json:"dispatched_at,omitempty"`
}

// HeartbeatRequest extends an activity lease.
type HeartbeatRequest struct {
	TaskID     int64 `json:"task_id"`
	LeaseToken int64 `json:"lease_token"`
}

// LeasedTask describes a task currently leased (used by tooling/chaos).
type LeasedTask struct {
	TaskID           int64     `json:"task_id"`
	Shard            int       `json:"shard"`
	Kind             string    `json:"kind"`
	RunID            string    `json:"run_id"`
	WorkflowID       string    `json:"workflow_id"`
	ScheduledEventID int64     `json:"scheduled_event_id"`
	Seq              int64     `json:"seq,omitempty"`
	Attempt          int       `json:"attempt"`
	LeaseOwner       string    `json:"lease_owner"`
	LeaseExpiresAt   time.Time `json:"lease_expires_at"`
}

type CompleteActivityTaskRequest struct {
	TaskID     int64           `json:"task_id"`
	LeaseToken int64           `json:"lease_token"`
	Result     json.RawMessage `json:"result,omitempty"`
}

type FailActivityTaskRequest struct {
	TaskID     int64   `json:"task_id"`
	LeaseToken int64   `json:"lease_token"`
	Failure    Failure `json:"failure"`
}

// RunInfo describes a workflow run.
type RunInfo struct {
	WorkflowID      string          `json:"workflow_id"`
	RunID           string          `json:"run_id"`
	WorkflowType    string          `json:"workflow_type"`
	TaskQueue       string          `json:"task_queue"`
	Tenant          string          `json:"tenant"`
	Status          Status          `json:"status"`
	NextEventID     int64           `json:"next_event_id"`
	Result          json.RawMessage `json:"result,omitempty"`
	Failure         *Failure        `json:"failure,omitempty"`
	LastTaskFailure *Failure        `json:"last_task_failure,omitempty"`
	CreatedAt       time.Time       `json:"created_at"`
	ClosedAt        *time.Time      `json:"closed_at,omitempty"`
	// Parent is set on a child workflow's runs (ADR-0030).
	Parent *ParentRef `json:"parent,omitempty"`
}

type ListRunsResponse struct {
	Runs []RunInfo `json:"runs"`
}

// SignalRequest sends a signal to the open run of a workflow.
type SignalRequest struct {
	Name    string          `json:"name"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// CancelRequest asks a workflow's open run to stop (ADR-0029).
type CancelRequest struct {
	Reason string `json:"reason,omitempty"`
}

// TerminateRequest closes a workflow's open run at once (ADR-0029).
type TerminateRequest struct {
	Reason string `json:"reason,omitempty"`
}

// OverlapPolicy says what a schedule does when it is due while the run it
// started last is still open (ADR-0030).
type OverlapPolicy string

const (
	// OverlapSkip (the default) skips the fire and counts it.
	OverlapSkip OverlapPolicy = "skip"
	// OverlapAllow starts the new run anyway.
	OverlapAllow OverlapPolicy = "allow"
)

// ScheduleSpec says when a schedule fires: a five-field cron expression
// (minute hour day-of-month month day-of-week, in UTC) or a fixed interval.
// Exactly one is set.
type ScheduleSpec struct {
	Cron  string        `json:"cron,omitempty"`
	Every time.Duration `json:"every,omitempty"`
}

// Schedule starts a workflow on a spec (ADR-0030). The fire due at t starts
// the workflow ID ScheduleWorkflowID(ScheduleID, t).
type Schedule struct {
	ScheduleID   string          `json:"schedule_id"`
	Spec         ScheduleSpec    `json:"spec"`
	WorkflowType string          `json:"workflow_type"`
	TaskQueue    string          `json:"task_queue"`
	Tenant       string          `json:"tenant,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`
	Overlap      OverlapPolicy   `json:"overlap,omitempty"`
	Paused       bool            `json:"paused,omitempty"`

	// Set by the server.
	NextFireAt     *time.Time `json:"next_fire_at,omitempty"`
	LastFireAt     *time.Time `json:"last_fire_at,omitempty"`
	LastWorkflowID string     `json:"last_workflow_id,omitempty"`
	Fires          int64      `json:"fires"`
	Skips          int64      `json:"skips"`
	CreatedAt      time.Time  `json:"created_at"`
}

// ScheduleWorkflowID is the workflow ID a schedule's fire due at t starts.
func ScheduleWorkflowID(scheduleID string, t time.Time) string {
	return scheduleID + "-" + t.UTC().Format("20060102T150405Z")
}

type ListSchedulesResponse struct {
	Schedules []Schedule `json:"schedules"`
}

type HistoryResponse struct {
	RunID  string  `json:"run_id"`
	Events []Event `json:"events"`
}

// ---- Errors ----

// Error codes returned by the server.
const (
	CodeNotFound       = "not_found"
	CodeAlreadyStarted = "already_started"
	CodeStaleLease     = "stale_lease"
	CodeConflict       = "conflict"
	CodeBadRequest     = "bad_request"
	// CodeNotRunning: the workflow has no open run (e.g. signalling a closed workflow).
	CodeNotRunning = "not_running"
	// CodeUnhandledEvents: a workflow task tried to close the workflow although
	// events it had not seen (signals, results) arrived meanwhile. The server
	// discarded the commands and re-dispatched the task; the worker should
	// drop it.
	CodeUnhandledEvents = "unhandled_events"
	CodeInternal        = "internal"
	// CodeNotOwner: cluster mode, the shard is served by another node (the
	// receiving node normally forwards the request; clients rarely see it).
	CodeNotOwner = "not_owner"
	// CodeUnavailable: retry later (e.g. the shard's owner is failing over).
	CodeUnavailable = "unavailable"
	// CodeUnauthenticated: no API key, or an unknown one (HTTP 401, ADR-0025).
	CodeUnauthenticated = "unauthenticated"
	// CodePermissionDenied: the key's role may not make this call (HTTP 403).
	CodePermissionDenied = "permission_denied"
)

// Error is the error body returned by the server and surfaced by the client.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Shard   *int   `json:"shard,omitempty"` // with not_owner
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// IsCode reports whether err is an *Error with the given code.
func IsCode(err error, code string) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == code
}

// Errorf builds an *Error.
func Errorf(code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// OwnershipStatus is a cluster node's view, served at GET /v1/admin/ownership
// (cluster mode only, ADR-0014).
type OwnershipStatus struct {
	Node       string         `json:"node"`
	Held       map[int]uint64 `json:"held"` // shard -> epoch this node serves
	RaftState  string         `json:"raft_state"`
	RaftTerm   uint64         `json:"raft_term"`
	RaftLeader string         `json:"raft_leader"`
}

// CommitStats counts group commits on one shard (ADR-0020), served at
// GET /v1/admin/store. Each batch is one SQLite COMMIT (one fsync at FULL).
type CommitStats struct {
	Shard   int      `json:"shard"`
	Batches int64    `json:"batches"`
	Empty   int64    `json:"empty"`   // batches that changed no rows (no WAL frames, no fsync)
	Relaxed int64    `json:"relaxed"` // batches that wrote but committed without fsync (ADR-0021)
	Txs     int64    `json:"txs"`
	Hist    [8]int64 `json:"batch_size_hist"` // sizes 1, 2-3, 4-7, 8-15, 16-31, 32-63, 64-127, 128+
}

// StoreStats is the body of GET /v1/admin/store: per-shard commit counters
// and how many transactions each server operation ran (all shards).
type StoreStats struct {
	Shards []CommitStats    `json:"shards"`
	Ops    map[string]int64 `json:"txs_by_op"`
	Sticky StickyStats      `json:"sticky"`
}
