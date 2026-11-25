package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

func (h *hb) cancelRequested(reason string) *hb {
	return h.add(api.Event{Type: api.EventWorkflowCancelRequested, Failure: &api.Failure{Type: api.FailureCanceled, Message: reason}})
}

// cleanupWF runs Work; if canceled, it runs Release on a context that
// ignores the cancel, then stops with ErrCanceled.
func cleanupWF(ctx Context, _ json.RawMessage) (any, error) {
	var out string
	err := ExecuteActivity(ctx, "Work", nil).Get(ctx, &out)
	if errors.Is(err, ErrCanceled) {
		clean := WithoutCancel(ctx)
		if err := ExecuteActivity(clean, "Release", CancelReason(ctx)).Get(clean, nil); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("stopped: %w", err)
	}
	return out, err
}

func TestCancelWakesBlockedGetAndCleanupRuns(t *testing.T) {
	h := (&hb{}).started(`null`).wtc(1).sched(1, "Work", `null`).cancelRequested("user hit stop")
	res := mustReplay(t, cleanupWF, h)
	if len(res.Commands) != 1 || res.Commands[0].ActivityName != "Release" || res.Commands[0].Seq != 2 ||
		string(res.Commands[0].Input) != `"user hit stop"` {
		t.Fatalf("commands = %+v", res.Commands)
	}
	h.wtc(h.last()).sched(2, "Release", `"user hit stop"`).done(2, `null`)
	res = mustReplay(t, cleanupWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandFailWorkflow {
		t.Fatalf("commands = %+v", res.Commands)
	}
	if f := res.Commands[0].Failure; f == nil || f.Type != api.FailureCanceled || f.Message != "stopped: workflow canceled" {
		t.Fatalf("failure = %+v", f)
	}
}

// A result that arrived in the same batch as the cancel request wins: the
// workflow sees the value, not ErrCanceled.
func TestReadyResultBeatsCancel(t *testing.T) {
	h := (&hb{}).started(`null`).wtc(1).sched(1, "Work", `null`).done(1, `"ok"`).cancelRequested("")
	res := mustReplay(t, cleanupWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandCompleteWorkflow || string(res.Commands[0].Result) != `"ok"` {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

// After a cancel request, blocking calls return ErrCanceled and new steps
// on a cancelable context are not scheduled; IsCanceled reports it.
func TestBlockingCallsAfterCancel(t *testing.T) {
	var got []string
	wf := func(ctx Context, _ json.RawMessage) (any, error) {
		ok, err := AwaitWithTimeout(ctx, time.Hour, func() bool { return false }) // seq 1: timer
		got = append(got, fmt.Sprint("await:", ok, err))
		got = append(got, fmt.Sprint("receive:", GetSignalChannel(ctx, "go").Receive(ctx, nil)))
		got = append(got, fmt.Sprint("sleep:", Sleep(ctx, time.Minute)))
		got = append(got, fmt.Sprint("activity:", ExecuteActivity(ctx, "Late", nil).Get(ctx, nil)))
		got = append(got, fmt.Sprintf("canceled:%v %s", IsCanceled(ctx), CancelReason(ctx)))
		got = append(got, fmt.Sprint("await2:", Await(ctx, func() bool { return false })))
		return nil, ErrCanceled
	}
	h := (&hb{}).started(`null`).wtc(1).timerStarted(1, time.Hour).cancelRequested("why")
	res := mustReplay(t, wf, h)
	want := []string{"await:false workflow canceled", "receive:workflow canceled", "sleep:workflow canceled",
		"activity:workflow canceled", "canceled:true why", "await2:workflow canceled"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %q\nwant %q", got, want)
	}
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandFailWorkflow || res.Commands[0].Failure.Type != api.FailureCanceled {
		t.Fatalf("commands = %+v (nothing but the close should be issued)", res.Commands)
	}
}

// A step started after the request, on a cancelable context, is not
// scheduled: seqWF's Shout fails at once and the workflow stops.
func TestStepsAfterCancelAreNotScheduled(t *testing.T) {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"Hello bob"`).cancelRequested("")
	res := mustReplay(t, seqWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandFailWorkflow || res.Commands[0].Failure.Type != api.FailureCanceled {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

// A terminated run replays as closed and issues nothing.
func TestTerminatedHistoryIsClosed(t *testing.T) {
	h := (&hb{}).started(`null`).wtc(1).sched(1, "Work", `null`).
		add(api.Event{Type: api.EventWorkflowTerminated, Failure: &api.Failure{Type: api.FailureTerminated, Message: "ops"}})
	res := mustReplay(t, cleanupWF, h)
	if !res.Closed || len(res.Commands) != 0 {
		t.Fatalf("result = %+v", res)
	}
}

// The cached-execution path (sticky workers) delivers the request too.
func TestCancelOnCachedExecution(t *testing.T) {
	h := (&hb{}).started(`null`)
	x, res, err := Start(cleanupWF, info, h.evs, ReplayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer x.Close()
	if len(res.Commands) != 1 || res.Commands[0].ActivityName != "Work" {
		t.Fatalf("first task = %+v", res.Commands)
	}
	h.wtc(1).sched(1, "Work", `null`).cancelRequested("stop")
	res, err = x.Continue(h.evs[1:], ReplayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Commands) != 1 || res.Commands[0].ActivityName != "Release" {
		t.Fatalf("after cancel = %+v", res.Commands)
	}
}
