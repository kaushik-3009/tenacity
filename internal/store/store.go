// Package store defines Tenacity's persistence interface (ADR-0002).
//
// The interface is transactional over domain primitives: the service layer
// composes "append events + create/delete tasks + update run" inside one Tx so
// that a crash can never leave history and tasks disagreeing.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

var (
	ErrNotFound       = errors.New("not found")
	ErrAlreadyStarted = errors.New("workflow already running")
	// ErrConflict is returned when an optimistic-concurrency check fails.
	ErrConflict = errors.New("concurrent modification")
	// ErrFenced: this handle's ownership epoch is no longer the shard's
	// current epoch (another node claimed the shard). Nothing was written;
	// the caller must stop serving the shard.
	ErrFenced = errors.New("shard ownership lost (fenced)")
)

// TaskKind distinguishes workflow tasks from activity tasks.
type TaskKind string

const (
	KindWorkflow TaskKind = "WORKFLOW"
	KindActivity TaskKind = "ACTIVITY"
	// KindTransfer is server-internal work that must happen on another
	// shard after this shard's transaction commits: start a child workflow,
	// deliver a child's result to its parent, start a scheduled run
	// (ADR-0030). Workers never poll it. Its RunID is empty, so closing or
	// deleting a run never drops it.
	KindTransfer TaskKind = "TRANSFER"
)

// Run is the mutable summary row of a workflow run. History is authoritative;
// this row is a materialised view updated in the same transaction.
type Run struct {
	RunID           string
	WorkflowID      string
	Tenant          string
	WorkflowType    string
	TaskQueue       string
	Status          api.Status
	NextEventID     int64
	Result          json.RawMessage
	Failure         *api.Failure
	LastTaskFailure *api.Failure
	CreatedAt       time.Time
	UpdatedAt       time.Time
	ClosedAt        *time.Time
	// Parent: the run is (a continuation of) a child workflow (ADR-0030).
	Parent *api.ParentRef
}

// Info converts to the wire type.
func (r Run) Info() api.RunInfo {
	return api.RunInfo{
		WorkflowID: r.WorkflowID, RunID: r.RunID, WorkflowType: r.WorkflowType,
		TaskQueue: r.TaskQueue, Tenant: r.Tenant, Status: r.Status,
		NextEventID: r.NextEventID, Result: r.Result, Failure: r.Failure,
		LastTaskFailure: r.LastTaskFailure, CreatedAt: r.CreatedAt, ClosedAt: r.ClosedAt,
		Parent: r.Parent,
	}
}

// Task is a unit of work leased to a worker.
type Task struct {
	ID               int64
	Kind             TaskKind
	TaskQueue        string
	Tenant           string
	RunID            string
	WorkflowID       string
	ScheduledEventID int64
	Attempt          int
	VisibleAt        time.Time
	LeaseOwner       string // "" = not leased
	LeaseToken       int64  // incremented on every lease grant; fencing token
	LeaseExpiresAt   time.Time
	StartedAt        time.Time       // when the current lease was granted (attempt start)
	Payload          json.RawMessage // activity: copy of the ActivityScheduled event
	CreatedAt        time.Time
}

// Leased reports whether the task currently has an owner.
func (t Task) Leased() bool { return t.LeaseOwner != "" }

// TaskFilter filters ListTasks. Empty fields match everything.
type TaskFilter struct {
	LeaseOwner string
	Unleased   bool // only tasks with no current lease
	RunID      string
}

// Timer is a pending durable timer.
type Timer struct {
	RunID  string
	Seq    int64
	FireAt time.Time
}

// ListFilter filters ListRuns.
type ListFilter struct {
	Status api.Status // "" = any
	Limit  int
	// ClosedBefore, if set, lists only closed runs with closed_at before it,
	// oldest-closed first (retention, ADR-0029).
	ClosedBefore time.Time
}

// Store is the persistence interface.
type Store interface {
	// Tx runs fn in a serializable read-write transaction. If fn returns an
	// error, nothing it did is persisted.
	Tx(ctx context.Context, fn func(Tx) error) error
	// TxRelaxed is Tx for writes that may be lost on power failure but not
	// on a process crash: leases and heartbeats (ADR-0021).
	TxRelaxed(ctx context.Context, fn func(Tx) error) error

	// Read-only helpers outside a transaction.
	GetRunByWorkflowID(ctx context.Context, workflowID string) (Run, error)
	ListRuns(ctx context.Context, f ListFilter) ([]Run, error)
	ReadHistory(ctx context.Context, runID string) ([]api.Event, error)
	// NextVisibleAt returns the earliest visible_at among unleased tasks of
	// the queue, so long polls can wake when a backed-off task becomes due.
	NextVisibleAt(ctx context.Context, kind TaskKind, queue string) (time.Time, bool, error)
	// ListTasks lists tasks (tooling, chaos harness, invariant checker).
	ListTasks(ctx context.Context, f TaskFilter) ([]Task, error)
	// NextTimer returns the earliest pending fire_at.
	NextTimer(ctx context.Context) (time.Time, bool, error)
	// ListTimers lists pending timers (all runs if runID is "").
	ListTimers(ctx context.Context, runID string) ([]Timer, error)
	CountTimers(ctx context.Context) (int, error)
	// ListSchedules lists the shard's schedules by ID (ADR-0030).
	ListSchedules(ctx context.Context) ([]api.Schedule, error)

	Close() error
}

// Tx is the set of primitives available inside a transaction.
type Tx interface {
	InsertRun(r Run) error // ErrAlreadyStarted if an open run has the same workflow ID
	GetRun(runID string) (Run, error)
	// GetLatestRun returns the newest run of a workflow ID.
	GetLatestRun(workflowID string) (Run, error)
	CloseRun(runID string, status api.Status, result json.RawMessage, failure *api.Failure, now time.Time) error
	SetLastTaskFailure(runID string, f *api.Failure, now time.Time) error
	// DeleteRun deletes a closed run: its row, history, tasks and timers
	// (retention, ADR-0029). ErrConflict if the run is still open.
	DeleteRun(runID string) error

	// AppendEvents assigns contiguous IDs starting at the run's next_event_id,
	// stamps Time=now, persists the events and advances next_event_id with a
	// compare-and-swap (ErrConflict if it moved underneath us).
	AppendEvents(runID string, now time.Time, events []api.Event) ([]api.Event, error)
	HasEventsAfter(runID string, afterID int64, types []api.EventType) (bool, error)
	ReadHistory(runID string) ([]api.Event, error)
	// ReadHistoryFrom reads the events with ID >= from.
	ReadHistoryFrom(runID string, from int64) ([]api.Event, error)
	// EventsOfType reads the run's events of the given types, in order.
	EventsOfType(runID string, types []api.EventType) ([]api.Event, error)

	InsertTask(t Task) (int64, error)
	// EnsureWorkflowTask creates the run's workflow task unless one exists
	// (there is at most one per run; invariant I9).
	// Returns the new task ID and created=true, or created=false if the run
	// already had one.
	EnsureWorkflowTask(run Run, now time.Time) (id int64, created bool, err error)
	GetTask(id int64) (Task, error)
	// LeaseNextTask leases the oldest visible unleased task, incrementing its token.
	LeaseNextTask(kind TaskKind, queue, owner string, now, leaseUntil time.Time) (*Task, error)
	// LeaseTask leases one specific task if it is unleased and visible at now.
	// Returns (nil, false) if the task no longer exists, (task, false) if it
	// exists but is leased or not yet visible, (task, true) if leased now.
	LeaseTask(id int64, owner string, now, leaseUntil time.Time) (*Task, bool, error)
	UpdateTask(t Task) error
	DeleteTask(id int64) error
	DeleteRunTasks(runID string) error
	ExpiredLeases(now time.Time, limit int) ([]Task, error)

	InsertTimer(t Timer) error
	// DueTimers returns up to limit timers with fire_at <= now, earliest first.
	DueTimers(now time.Time, limit int) ([]Timer, error)
	DeleteTimer(runID string, seq int64) error
	DeleteRunTimers(runID string) error

	// PutSchedule inserts or replaces a schedule. It is due at NextFireAt
	// unless Paused (ADR-0030).
	PutSchedule(s api.Schedule) error
	GetSchedule(id string) (api.Schedule, error) // ErrNotFound
	DeleteSchedule(id string) error              // ErrNotFound
	// DueSchedules returns up to limit unpaused schedules with
	// NextFireAt <= now, earliest first.
	DueSchedules(now time.Time, limit int) ([]api.Schedule, error)
}
