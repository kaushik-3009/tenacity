package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/kaushik-3009/tenacity/api"
)

func (h *hb) childSched(seq int64, typ, id, input string) *hb {
	return h.add(api.Event{Type: api.EventChildWorkflowScheduled, Seq: seq, WorkflowType: typ, ChildWorkflowID: id, TaskQueue: "q", Input: json.RawMessage(input)})
}

func (h *hb) childStarted(seq int64, id string) *hb {
	return h.add(api.Event{Type: api.EventChildWorkflowStarted, Seq: seq, ChildWorkflowID: id, ChildRunID: "child-run"})
}

func (h *hb) childDone(seq int64, id, result string) *hb {
	return h.add(api.Event{Type: api.EventChildWorkflowCompleted, Seq: seq, ChildWorkflowID: id, ChildRunID: "child-run",
		ChildStatus: api.StatusCompleted, Result: json.RawMessage(result)})
}

// parentWF runs a child, then an activity with the child's result.
func parentWF(ctx Context, _ json.RawMessage) (any, error) {
	var out string
	if err := ExecuteChildWorkflow(ctx, "Child", "in").Get(ctx, &out); err != nil {
		var ce *ChildWorkflowError
		if errors.As(err, &ce) {
			return nil, fmt.Errorf("child %s %s: %s", ce.WorkflowID, ce.Status, ce.Failure.Message)
		}
		return nil, err
	}
	return out + "!", ExecuteActivity(ctx, "Use", out).Get(ctx, nil)
}

func TestChildWorkflowCommandAndResult(t *testing.T) {
	h := (&hb{}).started(`null`)
	res := mustReplay(t, parentWF, h)
	if len(res.Commands) != 1 {
		t.Fatalf("commands = %+v", res.Commands)
	}
	c := res.Commands[0]
	if c.Type != api.CommandStartChildWorkflow || c.Seq != 1 || c.WorkflowType != "Child" || c.ChildWorkflowID != "wf-child1-run" ||
		string(c.Input) != `"in"` {
		t.Fatalf("command = %+v", c)
	}
	// The informational Started event does not wake the workflow; the
	// result does, and replay matches the recorded command.
	h.wtc(1).childSched(1, "Child", "wf-child1-run", `"in"`).childStarted(1, "wf-child1-run")
	if res := mustReplay(t, parentWF, h); len(res.Commands) != 0 {
		t.Fatalf("woken by ChildWorkflowStarted: %+v", res.Commands)
	}
	h.childDone(1, "wf-child1-run", `"out"`)
	res = mustReplay(t, parentWF, h)
	if len(res.Commands) != 1 || res.Commands[0].ActivityName != "Use" || string(res.Commands[0].Input) != `"out"` {
		t.Fatalf("after result = %+v", res.Commands)
	}
}

func TestChildWorkflowFailure(t *testing.T) {
	h := (&hb{}).started(`null`).wtc(1).childSched(1, "Child", "wf-child1-run", `"in"`).
		add(api.Event{Type: api.EventChildWorkflowFailed, Seq: 1, ChildWorkflowID: "wf-child1-run", ChildStatus: api.StatusTerminated,
			Failure: &api.Failure{Type: api.FailureTerminated, Message: "ops"}})
	res := mustReplay(t, parentWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandFailWorkflow ||
		res.Commands[0].Failure.Message != "child wf-child1-run TERMINATED: ops" {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

// A changed child type or ID is non-determinism, like a changed activity.
func TestChildWorkflowNonDeterminism(t *testing.T) {
	h := (&hb{}).started(`null`).wtc(1).childSched(1, "OtherChild", "wf-child1-run", `"in"`)
	_, err := Replay(parentWF, info, h.evs)
	var nd *NonDeterminismError
	if !errors.As(err, &nd) || nd.Reason != "child workflow type differs" {
		t.Fatalf("err = %v", err)
	}
	h = (&hb{}).started(`null`).wtc(1).childSched(1, "Child", "other-id", `"in"`)
	if _, err := Replay(parentWF, info, h.evs); !errors.As(err, &nd) || nd.Reason != "child workflow ID differs" {
		t.Fatalf("err = %v", err)
	}
}

// counterWF counts to its input in steps of 1, continuing as new every 3.
func counterWF(ctx Context, raw json.RawMessage) (any, error) {
	var n int
	_ = json.Unmarshal(raw, &n)
	for i := 0; i < 3; i++ {
		if n >= 10 {
			return n, nil
		}
		if err := ExecuteActivity(ctx, "Tick", n).Get(ctx, nil); err != nil {
			return nil, err
		}
		n++
	}
	return nil, NewContinueAsNewError(ctx, n)
}

func TestContinueAsNew(t *testing.T) {
	h := (&hb{}).started(`7`).wtc(1).sched(1, "Tick", `7`).done(1, `null`)
	h.wtc(h.last()).sched(2, "Tick", `8`).done(2, `null`)
	h.wtc(h.last()).sched(3, "Tick", `9`).done(3, `null`)
	res := mustReplay(t, counterWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandContinueAsNew || string(res.Commands[0].Input) != `10` {
		t.Fatalf("commands = %+v", res.Commands)
	}
	// Recorded, it replays as closed; a different input is non-determinism.
	h.wtc(h.last()).add(api.Event{Type: api.EventWorkflowContinuedAsNew, Input: json.RawMessage(`10`), NewRunID: "next"})
	if res := mustReplay(t, counterWF, h); !res.Closed {
		t.Fatalf("not closed: %+v", res)
	}
	h.evs[len(h.evs)-1].Input = json.RawMessage(`11`)
	var nd *NonDeterminismError
	if _, err := Replay(counterWF, info, h.evs); !errors.As(err, &nd) || nd.Reason != "continue-as-new input differs" {
		t.Fatalf("err = %v", err)
	}
	// The next run starts from the carried input and finishes.
	h2 := (&hb{}).add(api.Event{Type: api.EventWorkflowStarted, Input: json.RawMessage(`10`), ContinuedFromRunID: "run"})
	res = mustReplay(t, counterWF, h2)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandCompleteWorkflow || string(res.Commands[0].Result) != `10` {
		t.Fatalf("next run = %+v", res.Commands)
	}
}

// HistoryLength is what the task could see, so it replays identically; Info
// carries the run's lineage from WorkflowStarted.
func TestHistoryLengthAndInfo(t *testing.T) {
	var lens []int64
	var got Info
	wf := func(ctx Context, _ json.RawMessage) (any, error) {
		got = GetInfo(ctx)
		lens = append(lens, HistoryLength(ctx))
		_ = Sleep(ctx, 1)
		lens = append(lens, HistoryLength(ctx))
		_ = Sleep(ctx, 1)
		return nil, nil
	}
	h := (&hb{}).add(api.Event{Type: api.EventWorkflowStarted, Parent: &api.ParentRef{WorkflowID: "p", RunID: "pr", Seq: 4},
		ContinuedFromRunID: "prev", ScheduleID: "nightly"})
	h.wtc(1).timerStarted(1, 1).timerFired(1).wtc(4).timerStarted(2, 1)
	mustReplay(t, wf, h)
	if fmt.Sprint(lens) != "[1 4]" {
		t.Fatalf("history lengths = %v", lens)
	}
	if got.Parent == nil || got.Parent.Seq != 4 || got.ContinuedFromRunID != "prev" || got.ScheduleID != "nightly" {
		t.Fatalf("info = %+v", got)
	}
}

// A child started after a cancel request on a cancelable context is not.
func TestChildAfterCancel(t *testing.T) {
	h := (&hb{}).started(`null`).cancelRequested("")
	res := mustReplay(t, parentWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandFailWorkflow || res.Commands[0].Failure.Type != api.FailureCanceled {
		t.Fatalf("commands = %+v", res.Commands)
	}
}
