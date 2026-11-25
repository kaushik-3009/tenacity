// Package verify checks the invariants of DESIGN.md §6 over a whole store.
// It is used by `tenacity verify`, the chaos harness and tests.
package verify

import (
	"context"
	"fmt"
	"sort"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// Violation is one broken invariant.
type Violation struct {
	Invariant  string `json:"invariant"`
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	EventID    int64  `json:"event_id,omitempty"`
	Detail     string `json:"detail"`
}

func (v Violation) String() string {
	s := fmt.Sprintf("[%s] workflow=%s run=%s", v.Invariant, v.WorkflowID, v.RunID)
	if v.EventID > 0 {
		s += fmt.Sprintf(" event=%d", v.EventID)
	}
	return s + ": " + v.Detail
}

// Options control which checks run.
type Options struct {
	// Workflows enables the I4 replay check for the registered types.
	Workflows map[string]workflow.Func
	// Quiescent: the system is idle, so a RUNNING run without pending tasks
	// is reported as an I7 violation (otherwise it is only listed as idle).
	Quiescent bool
}

// Report summarises a check.
type Report struct {
	Shards     int                `json:"shards"`
	Runs       int                `json:"runs"`
	Events     int                `json:"events"`
	ByStatus   map[api.Status]int `json:"by_status"`
	Replayed   int                `json:"replayed"`
	Idle       []string           `json:"idle_running_runs,omitempty"` // RUNNING with no tasks
	Violations []Violation        `json:"violations"`
}

// OK reports whether no invariant was violated.
func (r Report) OK() bool { return len(r.Violations) == 0 }

// Check scans every run in every shard. shards[i] must be shard i.
func Check(ctx context.Context, shards []store.Store, opts Options) (Report, error) {
	rep := Report{ByStatus: map[api.Status]int{}, Violations: []Violation{}, Shards: len(shards)}
	seenWF := map[string]int{} // open run per workflow ID -> shard (I10 cross-check)
	for i, st := range shards {
		if err := checkShard(ctx, st, i, len(shards), opts, &rep, seenWF); err != nil {
			return rep, fmt.Errorf("shard %d: %w", i, err)
		}
	}
	return rep, nil
}

func checkShard(ctx context.Context, st store.Store, shard, numShards int, opts Options, rep *Report, seenWF map[string]int) error {
	runs, err := st.ListRuns(ctx, store.ListFilter{Limit: 1 << 30})
	if err != nil {
		return err
	}
	tasks, err := st.ListTasks(ctx, store.TaskFilter{})
	if err != nil {
		return err
	}
	timers, err := st.ListTimers(ctx, "")
	if err != nil {
		return err
	}
	timersByRun := map[string][]store.Timer{}
	for _, tm := range timers {
		timersByRun[tm.RunID] = append(timersByRun[tm.RunID], tm)
	}
	tasksByRun := map[string][]store.Task{}
	for _, t := range tasks {
		tasksByRun[t.RunID] = append(tasksByRun[t.RunID], t)
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].RunID < runs[j].RunID })
	for _, run := range runs {
		rep.Runs++
		rep.ByStatus[run.Status]++
		hist, err := st.ReadHistory(ctx, run.RunID)
		if err != nil {
			return err
		}
		rep.Events += len(hist)
		vs := checkRun(run, hist, tasksByRun[run.RunID], timersByRun[run.RunID])
		if want := store.ShardOf(run.WorkflowID, numShards); want != shard {
			vs = append(vs, Violation{Invariant: "I10", Detail: fmt.Sprintf("run stored in shard %d but workflow ID hashes to shard %d", shard, want)})
		}
		if run.Status == api.StatusRunning {
			if other, dup := seenWF[run.WorkflowID]; dup {
				vs = append(vs, Violation{Invariant: "I10", Detail: fmt.Sprintf("workflow ID also has an open run in shard %d", other)})
			}
			seenWF[run.WorkflowID] = shard
		}
		if run.Status == api.StatusRunning && len(tasksByRun[run.RunID]) == 0 && len(timersByRun[run.RunID]) == 0 {
			if opts.Quiescent {
				vs = append(vs, Violation{Invariant: "I7", Detail: "RUNNING run has no pending task or timer (stuck or user-code deadlock)"})
			} else {
				rep.Idle = append(rep.Idle, run.WorkflowID)
			}
		}
		if fn, ok := opts.Workflows[run.WorkflowType]; ok && len(vs) == 0 {
			rep.Replayed++
			info := workflow.Info{WorkflowID: run.WorkflowID, RunID: run.RunID, WorkflowType: run.WorkflowType, TaskQueue: run.TaskQueue}
			if _, err := workflow.Replay(fn, info, hist); err != nil {
				vs = append(vs, Violation{Invariant: "I4", Detail: "replay of full history failed: " + err.Error()})
			}
		}
		for _, v := range vs {
			v.WorkflowID, v.RunID = run.WorkflowID, run.RunID
			rep.Violations = append(rep.Violations, v)
		}
	}
	return nil
}

// checkRun checks I1, I2, I3, I9 and history/row consistency for one run.
func checkRun(run store.Run, hist []api.Event, tasks []store.Task, timers []store.Timer) []Violation {
	var vs []Violation
	bad := func(inv string, id int64, format string, args ...any) {
		vs = append(vs, Violation{Invariant: inv, EventID: id, Detail: fmt.Sprintf(format, args...)})
	}
	if len(hist) == 0 {
		bad("I1", 0, "empty history")
		return vs
	}
	if hist[0].Type != api.EventWorkflowStarted {
		bad("I1", hist[0].ID, "first event is %s", hist[0].Type)
	}
	if run.NextEventID != int64(len(hist))+1 {
		bad("I1", 0, "next_event_id=%d but history has %d events", run.NextEventID, len(hist))
	}

	scheduled := map[int64]int64{} // seq -> event id
	outcome := map[int64]int64{}   // seq -> event id
	var terminal *api.Event
	cancelAsked := false
	prevWasCmdOrWTC := false
	for i := range hist {
		ev := &hist[i]
		if ev.ID != int64(i+1) {
			bad("I1", ev.ID, "event at position %d has id %d (gap or duplicate)", i, ev.ID)
		}
		if terminal != nil {
			bad("I2", ev.ID, "%s after terminal event %d", ev.Type, terminal.ID)
		}
		if api.IsCommandEvent(ev.Type) && !prevWasCmdOrWTC {
			bad("I4", ev.ID, "command event %s not preceded by WorkflowTaskCompleted", ev.Type)
		}
		switch ev.Type {
		case api.EventWorkflowTaskCompleted:
			if ev.SeenEventID < 1 || ev.SeenEventID >= ev.ID {
				bad("I4", ev.ID, "seen_event_id=%d out of range", ev.SeenEventID)
			}
		case api.EventActivityScheduled, api.EventTimerStarted, api.EventChildWorkflowScheduled:
			if prev, ok := scheduled[ev.Seq]; ok {
				bad("I3", ev.ID, "seq %d already scheduled at event %d", ev.Seq, prev)
			}
			scheduled[ev.Seq] = ev.ID
		case api.EventActivityCompleted, api.EventActivityFailed, api.EventActivityAttemptFailed, api.EventTimerFired,
			api.EventChildWorkflowCompleted, api.EventChildWorkflowFailed:
			if _, ok := scheduled[ev.Seq]; !ok {
				bad("I3", ev.ID, "%s for unscheduled seq %d", ev.Type, ev.Seq)
			}
			if prev, ok := outcome[ev.Seq]; ok {
				bad("I3", ev.ID, "%s for seq %d which already has outcome event %d", ev.Type, ev.Seq, prev)
			}
			if ev.Type != api.EventActivityAttemptFailed {
				outcome[ev.Seq] = ev.ID
			}
		case api.EventChildWorkflowStarted:
			if _, ok := scheduled[ev.Seq]; !ok {
				bad("I3", ev.ID, "%s for unscheduled seq %d", ev.Type, ev.Seq)
			}
		case api.EventWorkflowCancelRequested:
			cancelAsked = true
		case api.EventWorkflowCompleted, api.EventWorkflowFailed, api.EventWorkflowTerminated, api.EventWorkflowContinuedAsNew:
			terminal = ev
		}
		prevWasCmdOrWTC = ev.Type == api.EventWorkflowTaskCompleted || api.IsCommandEvent(ev.Type)
	}

	want := api.StatusRunning
	if terminal != nil {
		switch terminal.Type {
		case api.EventWorkflowCompleted:
			want = api.StatusCompleted
		case api.EventWorkflowFailed:
			want = api.StatusFailed
			if cancelAsked && terminal.Failure != nil && terminal.Failure.Type == api.FailureCanceled {
				want = api.StatusCanceled
			}
		case api.EventWorkflowTerminated:
			want = api.StatusTerminated
		case api.EventWorkflowContinuedAsNew:
			want = api.StatusContinuedAsNew
		}
	}
	if run.Status != want {
		bad("I2", 0, "status %s disagrees with history (expected %s)", run.Status, want)
	}

	for _, tm := range timers {
		if run.Status != api.StatusRunning {
			bad("I2", 0, "closed run still has pending timer seq %d", tm.Seq)
		}
		if _, ok := scheduled[tm.Seq]; !ok {
			bad("I3", 0, "pending timer seq %d has no TimerStarted event", tm.Seq)
		} else if _, fired := outcome[tm.Seq]; fired {
			bad("I3", 0, "timer seq %d is pending but already fired", tm.Seq)
		}
	}
	wfTasks := 0
	for _, t := range tasks {
		if t.Kind == store.KindWorkflow {
			wfTasks++
		}
		if run.Status != api.StatusRunning {
			bad("I2", 0, "closed run still has %s task %d", t.Kind, t.ID)
		}
		if t.Kind == store.KindActivity {
			seq, ok := seqOfEvent(hist, t.ScheduledEventID)
			if !ok {
				bad("I3", 0, "activity task %d points at event %d which is not ActivityScheduled", t.ID, t.ScheduledEventID)
			} else if _, done := outcome[seq]; done {
				bad("I3", 0, "activity task %d still pending for seq %d which already has an outcome", t.ID, seq)
			}
		}
	}
	if wfTasks > 1 {
		bad("I9", 0, "%d workflow tasks for one run", wfTasks)
	}
	return vs
}

func seqOfEvent(hist []api.Event, id int64) (int64, bool) {
	if id < 1 || id > int64(len(hist)) {
		return 0, false
	}
	ev := hist[id-1]
	return ev.Seq, ev.Type == api.EventActivityScheduled
}
