package workflow

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// env is the per-workflow-task execution environment.
type env struct {
	info      Info
	disp      *dispatcher
	nextSeq   int64
	coSeq     int
	pending   map[int64]*future
	signals   map[string][]json.RawMessage
	issued    []api.Command
	now       time.Time
	replaying bool

	// markers holds every MarkerRecorded value in history by name; versions
	// the versions GetVersion has settled on in this execution (ADR-0027).
	markers  map[string]int
	versions map[string]int

	logs []LogLine

	// canceled: a WorkflowCancelRequested event has been delivered (ADR-0029).
	canceled     bool
	cancelReason string

	done     bool
	result   json.RawMessage
	failure  *api.Failure
	terminal bool // terminal command already issued

	// continueAs: the workflow returned a ContinueAsNewError (ADR-0030).
	continueAs *ContinueAsNewError
	// historyLen: events visible to the current workflow task.
	historyLen int64
}

func (e *env) issue(c api.Command) { e.issued = append(e.issued, c) }

// Result is the output of Replay.
type Result struct {
	// Commands are the new commands produced after the end of history.
	Commands []api.Command
	// SeenEventID is the last history event the replay consumed.
	SeenEventID int64
	// Closed is true if history already contains a terminal event.
	Closed bool
	// Versions are the versions GetVersion returned, by change ID (ADR-0027).
	Versions map[string]int
}

// NonDeterminismError reports that replayed workflow code diverged from
// recorded history (ADR-0004). It is never retried automatically into
// success; the run stays blocked until the code is fixed.
type NonDeterminismError struct {
	RunID        string
	WorkflowTask int   // 1-based index of the recorded workflow task
	EventID      int64 // history event involved, 0 if none
	Seq          int64
	HistoryDesc  string
	ReplayedDesc string
	Reason       string
}

func (e *NonDeterminismError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "non-determinism in run %s at workflow task %d", e.RunID, e.WorkflowTask)
	if e.Seq > 0 {
		fmt.Fprintf(&b, ", seq=%d", e.Seq)
	}
	fmt.Fprintf(&b, ": %s\n", e.Reason)
	if e.EventID > 0 {
		fmt.Fprintf(&b, "  history : %s  (event %d)\n", e.HistoryDesc, e.EventID)
	} else {
		fmt.Fprintf(&b, "  history : %s\n", e.HistoryDesc)
	}
	fmt.Fprintf(&b, "  replayed: %s", e.ReplayedDesc)
	return b.String()
}

// Replay re-executes fn against history and returns the new commands.
//
// History is consumed in the batches the original executions saw: each
// WorkflowTaskCompleted event records SeenEventID, the last event visible to
// that task. Results are delivered only up to that point before running the
// code, so constructs whose behaviour depends on which results had arrived
// (e.g. "first of two activities to finish") replay identically.
// Replay re-executes fn against history and returns the commands it issues
// after the end of history.
func Replay(fn Func, info Info, history []api.Event) (*Result, error) {
	return ReplayWith(fn, info, history, ReplayOptions{})
}

// LogLine is one call to Log made by workflow code.
type LogLine struct {
	Msg       string
	Attrs     []any
	Replaying bool // the line was emitted while re-executing recorded history
}

// TaskTrace is what one workflow task did during a replay: the result events
// delivered to the code, what it logged, the commands it issued, and the
// command events history recorded for that task.
type TaskTrace struct {
	Task      int       // 1-based workflow task index
	Now       time.Time // workflow time during the task
	Delivered []api.Event
	Logs      []LogLine
	Issued    []api.Command
	Recorded  []api.Event // nil for the new task after the end of history
	New       bool        // the task after the end of history (not recorded yet)
	Err       error       // non-determinism detected in this task, if any
}

// ReplayOptions observe a replay.
type ReplayOptions struct {
	// OnTask is called after each workflow task, including the one that
	// fails and the new task after the end of history.
	OnTask func(TaskTrace)
}

type deliverErr struct {
	ev     api.Event
	reason string
}

func (d *deliverErr) Error() string { return d.reason }

func (e *env) wrapND(err error, wt int) error {
	if de, ok := err.(*deliverErr); ok {
		return &NonDeterminismError{
			RunID: e.info.RunID, WorkflowTask: wt, EventID: de.ev.ID, Seq: de.ev.Seq,
			HistoryDesc: describeEvent(de.ev), ReplayedDesc: "<no matching command>", Reason: de.reason,
		}
	}
	return err
}

func (e *env) deliver(ev api.Event) error {
	if ev.Type == api.EventWorkflowCancelRequested {
		e.canceled = true
		if ev.Failure != nil {
			e.cancelReason = ev.Failure.Message
		}
		return nil
	}
	if ev.Type == api.EventSignalReceived {
		// Signals are buffered per name in arrival order; the workflow
		// consumes them through GetSignalChannel.
		e.signals[ev.SignalName] = append(e.signals[ev.SignalName], ev.Input)
		return nil
	}
	f, ok := e.pending[ev.Seq]
	if !ok {
		return &deliverErr{ev: ev, reason: "history has a result for a step the replayed code never started"}
	}
	delete(e.pending, ev.Seq)
	switch ev.Type {
	case api.EventActivityCompleted, api.EventChildWorkflowCompleted:
		f.settle(ev.Result, nil)
	case api.EventChildWorkflowFailed:
		fl := api.Failure{}
		if ev.Failure != nil {
			fl = *ev.Failure
		}
		f.settle(nil, &ChildWorkflowError{WorkflowID: ev.ChildWorkflowID, RunID: ev.ChildRunID,
			WorkflowType: ev.WorkflowType, Status: ev.ChildStatus, Failure: fl})
	case api.EventActivityFailed:
		fl := api.Failure{}
		if ev.Failure != nil {
			fl = *ev.Failure
		}
		f.settle(nil, &ActivityError{ActivityName: ev.ActivityName, Seq: ev.Seq, Attempt: ev.Attempt, Failure: fl})
	case api.EventTimerFired:
		f.settle(nil, nil)
	}
	return nil
}

// match compares the commands issued while replaying one recorded workflow
// task against the command events that task recorded.
func (e *env) match(wt int, recorded []api.Event) error {
	n := max(len(recorded), len(e.issued))
	for k := 0; k < n; k++ {
		switch {
		case k >= len(recorded):
			c := e.issued[k]
			return &NonDeterminismError{RunID: e.info.RunID, WorkflowTask: wt, Seq: c.Seq,
				HistoryDesc: "<nothing>", ReplayedDesc: describeCommand(c),
				Reason: "replayed code issued a command that is not in history"}
		case k >= len(e.issued):
			ev := recorded[k]
			return &NonDeterminismError{RunID: e.info.RunID, WorkflowTask: wt, EventID: ev.ID, Seq: ev.Seq,
				HistoryDesc: describeEvent(ev), ReplayedDesc: "<nothing>",
				Reason: "history has a command the replayed code did not issue"}
		}
		ev, c := recorded[k], e.issued[k]
		if reason := diff(ev, c); reason != "" {
			return &NonDeterminismError{RunID: e.info.RunID, WorkflowTask: wt, EventID: ev.ID, Seq: ev.Seq,
				HistoryDesc: describeEvent(ev), ReplayedDesc: describeCommand(c), Reason: reason}
		}
	}
	return nil
}

func diff(ev api.Event, c api.Command) string {
	if c.Type.EventTypeFor() != ev.Type {
		return "command type differs"
	}
	switch ev.Type {
	case api.EventActivityScheduled:
		if ev.Seq != c.Seq {
			return "sequence number differs"
		}
		if ev.ActivityName != c.ActivityName {
			return "activity name differs"
		}
		if hashJSON(ev.Input) != hashJSON(c.Input) {
			return "activity input differs"
		}
	case api.EventTimerStarted:
		if ev.Seq != c.Seq {
			return "sequence number differs"
		}
		if ev.TimerDuration != c.TimerDuration {
			return "timer duration differs"
		}
	case api.EventChildWorkflowScheduled:
		if ev.Seq != c.Seq {
			return "sequence number differs"
		}
		if ev.WorkflowType != c.WorkflowType {
			return "child workflow type differs"
		}
		if ev.ChildWorkflowID != c.ChildWorkflowID {
			return "child workflow ID differs"
		}
		if hashJSON(ev.Input) != hashJSON(c.Input) {
			return "child workflow input differs"
		}
	case api.EventWorkflowContinuedAsNew:
		if c.WorkflowType != "" && ev.WorkflowType != c.WorkflowType {
			return "continue-as-new workflow type differs"
		}
		if hashJSON(ev.Input) != hashJSON(c.Input) {
			return "continue-as-new input differs"
		}
	case api.EventMarkerRecorded:
		if ev.MarkerName != c.MarkerName {
			return "marker name differs"
		}
		if hashJSON(ev.Input) != hashJSON(c.Input) {
			return "marker value differs"
		}
	case api.EventWorkflowCompleted:
		if hashJSON(ev.Result) != hashJSON(c.Result) {
			return "workflow result differs"
		}
	}
	return ""
}

// hashJSON hashes the compacted JSON so formatting never causes false alarms.
func hashJSON(raw json.RawMessage) string {
	var buf bytes.Buffer
	if len(raw) > 0 {
		if err := json.Compact(&buf, raw); err != nil {
			buf.Reset()
			buf.Write(raw)
		}
	}
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])[:12]
}

func describeEvent(ev api.Event) string {
	switch ev.Type {
	case api.EventMarkerRecorded:
		return fmt.Sprintf("%s %s=%s", ev.Type, ev.MarkerName, ev.Input)
	case api.EventTimerStarted, api.EventTimerFired:
		return fmt.Sprintf("%s seq=%d duration=%v", ev.Type, ev.Seq, ev.TimerDuration)
	case api.EventActivityScheduled, api.EventActivityCompleted, api.EventActivityFailed:
		return fmt.Sprintf("%s seq=%d name=%q input_sha=%s", ev.Type, ev.Seq, ev.ActivityName, hashJSON(ev.Input))
	case api.EventWorkflowCompleted:
		return fmt.Sprintf("%s result_sha=%s", ev.Type, hashJSON(ev.Result))
	case api.EventChildWorkflowScheduled:
		return fmt.Sprintf("%s seq=%d type=%q id=%q input_sha=%s", ev.Type, ev.Seq, ev.WorkflowType, ev.ChildWorkflowID, hashJSON(ev.Input))
	case api.EventChildWorkflowCompleted, api.EventChildWorkflowFailed:
		return fmt.Sprintf("%s seq=%d id=%q", ev.Type, ev.Seq, ev.ChildWorkflowID)
	case api.EventWorkflowContinuedAsNew:
		return fmt.Sprintf("%s input_sha=%s", ev.Type, hashJSON(ev.Input))
	}
	return string(ev.Type)
}

func describeCommand(c api.Command) string {
	switch c.Type {
	case api.CommandRecordMarker:
		return fmt.Sprintf("%s %s=%s", c.Type.EventTypeFor(), c.MarkerName, c.Input)
	case api.CommandStartTimer:
		return fmt.Sprintf("%s seq=%d duration=%v", c.Type.EventTypeFor(), c.Seq, c.TimerDuration)
	case api.CommandScheduleActivity:
		return fmt.Sprintf("%s seq=%d name=%q input_sha=%s", c.Type.EventTypeFor(), c.Seq, c.ActivityName, hashJSON(c.Input))
	case api.CommandCompleteWorkflow:
		return fmt.Sprintf("%s result_sha=%s", c.Type.EventTypeFor(), hashJSON(c.Result))
	case api.CommandStartChildWorkflow:
		return fmt.Sprintf("%s seq=%d type=%q id=%q input_sha=%s", c.Type.EventTypeFor(), c.Seq, c.WorkflowType, c.ChildWorkflowID, hashJSON(c.Input))
	case api.CommandContinueAsNew:
		return fmt.Sprintf("%s input_sha=%s", c.Type.EventTypeFor(), hashJSON(c.Input))
	}
	return string(c.Type.EventTypeFor())
}
