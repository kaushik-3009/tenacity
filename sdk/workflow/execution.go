package workflow

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/kaushik-3009/tenacity/api"
)

// ErrStale means a cached Execution cannot continue with the history it
// was given (another worker ran a task in between, our completion was not
// recorded, or anything else unexpected). The caller replays from scratch.
var ErrStale = errors.New("workflow: cached execution is stale")

// Execution is a workflow run whose code is kept in memory, blocked where
// the last workflow task left it, so the next task only has to deliver the
// new events instead of replaying the whole history (sticky cache,
// ADR-0023). It is not safe for concurrent use; a run has at most one
// workflow task at a time (I9).
type Execution struct {
	e         *env
	lastID    int64 // last history event the code has seen
	tasks     int   // workflow tasks executed (recorded + the last new one)
	closed    bool  // history has a terminal event
	delivered []api.Event
}

// LastEventID is the last history event the execution has consumed.
func (x *Execution) LastEventID() int64 { return x.lastID }

// Close stops the execution's coroutines. Safe to call more than once.
func (x *Execution) Close() {
	if x.e != nil {
		x.e.disp.close()
		x.e = nil
	}
}

// ReplayWith is Replay with an observer (used by the replay debugger and by
// the worker to emit non-replayed log lines).
func ReplayWith(fn Func, info Info, history []api.Event, opts ReplayOptions) (*Result, error) {
	x, res, err := Start(fn, info, history, opts)
	if x != nil {
		x.Close()
	}
	return res, err
}

// Start replays history like ReplayWith and, on success, returns the
// execution still alive so Continue can run the next workflow task. The
// caller must Close it. On error the execution is already closed (nil).
func Start(fn Func, info Info, history []api.Event, opts ReplayOptions) (*Execution, *Result, error) {
	if len(history) == 0 || history[0].Type != api.EventWorkflowStarted {
		return nil, nil, fmt.Errorf("history must start with %s", api.EventWorkflowStarted)
	}
	if err := contiguous(history, 1); err != nil {
		return nil, nil, err
	}
	batches, results, closed, err := split(history)
	if err != nil {
		return nil, nil, err
	}

	e := &env{
		info: info, disp: &dispatcher{}, nextSeq: 1,
		pending: map[int64]*future{}, now: history[0].Time,
		signals: map[string][]json.RawMessage{},
		markers: map[string]int{}, versions: map[string]int{},
		historyLen: 1,
	}
	e.info.Parent, e.info.ContinuedFromRunID, e.info.ScheduleID = history[0].Parent, history[0].ContinuedFromRunID, history[0].ScheduleID
	for _, ev := range history {
		if id, v, ok := VersionOf(ev); ok {
			e.markers[VersionMarker(id)] = v
		}
	}
	x := &Execution{e: e}
	fail := func(err error) (*Execution, *Result, error) {
		x.Close()
		return nil, nil, err
	}

	input := history[0].Input
	root := &wctx{env: e}
	e.disp.spawn("root", func() {
		res, err := fn(root, input)
		e.done = true
		var can *ContinueAsNewError
		if errors.As(err, &can) {
			e.continueAs = can
			return
		}
		if err != nil {
			e.failure = failureOf(err)
			return
		}
		raw, mErr := json.Marshal(res)
		if mErr != nil {
			e.failure = &api.Failure{Type: api.FailureApplication, Message: "encode workflow result: " + mErr.Error()}
			return
		}
		e.result = raw
	})

	ri := 0
	e.replaying = true
	for _, b := range batches {
		seen := b.wtc.SeenEventID
		if seen < 1 || seen >= b.wtc.ID {
			return fail(fmt.Errorf("event %d: invalid seen_event_id %d", b.wtc.ID, seen))
		}
		x.tasks++
		e.now = history[seen-1].Time
		e.historyLen = seen
		if err := x.deliverUpTo(results, &ri, seen); err != nil {
			err = e.wrapND(err, x.tasks)
			x.observe(opts, b.cmds, false, err)
			return fail(err)
		}
		if err := x.step(); err != nil {
			x.observe(opts, b.cmds, false, err)
			return fail(err)
		}
		if err := e.match(x.tasks, b.cmds); err != nil {
			x.observe(opts, b.cmds, false, err)
			return fail(err)
		}
		x.observe(opts, b.cmds, false, nil)
		e.issued = nil
	}
	e.replaying = false

	last := history[len(history)-1]
	x.lastID = last.ID
	if closed {
		x.closed = true
		return x, &Result{SeenEventID: last.ID, Closed: true, Versions: e.versionsCopy()}, nil
	}
	res, err := x.newTask(opts, results, &ri, last)
	if err != nil {
		return fail(err)
	}
	return x, res, nil
}

// Continue runs the next workflow task on a cached execution. tail must be
// the history after LastEventID: it starts with the events recorded for the
// previous task's completion (whose commands must be exactly the ones this
// execution issued) followed by new results. Any mismatch returns an error
// wrapping ErrStale and closes the execution; the caller then replays the
// full history with Start, which also reports real non-determinism.
func (x *Execution) Continue(tail []api.Event, opts ReplayOptions) (*Result, error) {
	res, err := x.cont(tail, opts)
	if err != nil {
		x.Close()
	}
	return res, err
}

func (x *Execution) cont(tail []api.Event, opts ReplayOptions) (*Result, error) {
	if x.e == nil || x.closed || x.e.terminal {
		return nil, fmt.Errorf("%w: execution is closed", ErrStale)
	}
	if len(tail) == 0 {
		return nil, fmt.Errorf("%w: no new events", ErrStale)
	}
	if err := contiguous(tail, x.lastID+1); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrStale, err)
	}
	// Exactly one completion must have been recorded since: ours.
	var wtc *api.Event
	var cmds, results []api.Event
	closed := false
	for i := range tail {
		ev := tail[i]
		switch {
		case ev.Type == api.EventWorkflowTaskCompleted:
			if wtc != nil {
				return nil, fmt.Errorf("%w: more than one workflow task completed since event %d", ErrStale, x.lastID)
			}
			wtc = &tail[i]
		case api.IsCommandEvent(ev.Type):
			if wtc == nil {
				return nil, fmt.Errorf("%w: command event %d before the completion", ErrStale, ev.ID)
			}
			cmds = append(cmds, ev)
			closed = closed || api.IsTerminal(ev.Type)
		case api.IsResultEvent(ev.Type):
			results = append(results, ev)
		}
	}
	if wtc == nil || wtc.SeenEventID != x.lastID {
		return nil, fmt.Errorf("%w: the previous task's completion is not the one this execution ran", ErrStale)
	}
	e := x.e
	if err := e.match(x.tasks, cmds); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrStale, err)
	}
	e.issued = nil
	last := tail[len(tail)-1]
	x.lastID = last.ID
	if closed {
		x.closed = true
		return &Result{SeenEventID: last.ID, Closed: true}, nil
	}
	ri := 0
	return x.newTask(opts, results, &ri, last)
}

// newTask delivers every remaining result up to last and runs the code
// until it blocks: the workflow task after the end of history.
func (x *Execution) newTask(opts ReplayOptions, results []api.Event, ri *int, last api.Event) (*Result, error) {
	e := x.e
	x.tasks++
	e.now = last.Time
	e.historyLen = last.ID
	if err := x.deliverUpTo(results, ri, last.ID); err != nil {
		err = e.wrapND(err, x.tasks)
		x.observe(opts, nil, true, err)
		return nil, err
	}
	if err := x.step(); err != nil {
		x.observe(opts, nil, true, err)
		return nil, err
	}
	x.observe(opts, nil, true, nil)
	return &Result{Commands: e.issued, SeenEventID: last.ID, Versions: e.versionsCopy()}, nil
}

func (x *Execution) deliverUpTo(results []api.Event, ri *int, id int64) error {
	for *ri < len(results) && results[*ri].ID <= id {
		x.delivered = append(x.delivered, results[*ri])
		if err := x.e.deliver(results[*ri]); err != nil {
			return err
		}
		*ri++
	}
	return nil
}

func (x *Execution) step() error {
	e := x.e
	if err := e.disp.runUntilBlocked(); err != nil {
		return err
	}
	if e.done && !e.terminal {
		e.terminal = true
		if c := e.continueAs; c != nil {
			e.issue(api.Command{Type: api.CommandContinueAsNew, Input: c.Input, WorkflowType: c.WorkflowType, TaskQueue: c.TaskQueue})
		} else if e.failure != nil {
			e.issue(api.Command{Type: api.CommandFailWorkflow, Failure: e.failure})
		} else {
			e.issue(api.Command{Type: api.CommandCompleteWorkflow, Result: e.result})
		}
	}
	return nil
}

func (x *Execution) observe(opts ReplayOptions, recorded []api.Event, isNew bool, err error) {
	e := x.e
	if opts.OnTask != nil {
		opts.OnTask(TaskTrace{Task: x.tasks, Now: e.now, Delivered: x.delivered, Logs: e.logs,
			Issued: append([]api.Command(nil), e.issued...), Recorded: recorded, New: isNew, Err: err})
	}
	x.delivered, e.logs = nil, nil
}

type batch struct {
	wtc  api.Event
	cmds []api.Event
}

// split groups history into recorded workflow tasks (each completion with
// its command events) and the result events.
func split(history []api.Event) (batches []batch, results []api.Event, closed bool, err error) {
	for _, ev := range history {
		switch {
		case ev.Type == api.EventWorkflowTaskCompleted:
			batches = append(batches, batch{wtc: ev})
		case api.IsCommandEvent(ev.Type):
			if len(batches) == 0 {
				return nil, nil, false, fmt.Errorf("command event %d before any workflow task", ev.ID)
			}
			batches[len(batches)-1].cmds = append(batches[len(batches)-1].cmds, ev)
			if api.IsTerminal(ev.Type) {
				closed = true
			}
		case ev.Type == api.EventWorkflowTerminated:
			closed = true
		case api.IsResultEvent(ev.Type):
			results = append(results, ev)
		}
	}
	return batches, results, closed, nil
}

func contiguous(events []api.Event, first int64) error {
	for i, ev := range events {
		if ev.ID != first+int64(i) {
			return fmt.Errorf("history is not contiguous: position %d has event id %d, want %d", i, ev.ID, first+int64(i))
		}
	}
	return nil
}
