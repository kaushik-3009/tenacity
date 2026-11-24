package workflow

import (
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// hb builds histories with contiguous IDs.
type hb struct{ evs []api.Event }

func (h *hb) add(ev api.Event) *hb {
	ev.ID = int64(len(h.evs) + 1)
	ev.Time = time.Unix(1_700_000_000+ev.ID, 0).UTC()
	h.evs = append(h.evs, ev)
	return h
}
func (h *hb) started(input string) *hb {
	return h.add(api.Event{Type: api.EventWorkflowStarted, Input: json.RawMessage(input)})
}
func (h *hb) wtc(seen int64) *hb {
	return h.add(api.Event{Type: api.EventWorkflowTaskCompleted, SeenEventID: seen})
}
func (h *hb) sched(seq int64, name, input string) *hb {
	return h.add(api.Event{Type: api.EventActivityScheduled, Seq: seq, ActivityName: name, Input: json.RawMessage(input)})
}
func (h *hb) done(seq int64, result string) *hb {
	return h.add(api.Event{Type: api.EventActivityCompleted, Seq: seq, Result: json.RawMessage(result)})
}
func (h *hb) failed(seq int64, msg string) *hb {
	return h.add(api.Event{Type: api.EventActivityFailed, Seq: seq, Attempt: 3, Failure: &api.Failure{Message: msg}})
}
func (h *hb) last() int64 { return int64(len(h.evs)) }

var info = Info{WorkflowID: "wf", RunID: "run"}

// seqWF: a := Greet(name); return Shout(a)
func seqWF(ctx Context, raw json.RawMessage) (any, error) {
	var name string
	_ = json.Unmarshal(raw, &name)
	var g, s string
	if err := ExecuteActivity(ctx, "Greet", name).Get(ctx, &g); err != nil {
		return nil, err
	}
	if err := ExecuteActivity(ctx, "Shout", g).Get(ctx, &s); err != nil {
		return nil, err
	}
	return s, nil
}

func mustReplay(t *testing.T, fn Func, h *hb) *Result {
	t.Helper()
	res, err := Replay(fn, info, h.evs)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	return res
}

func TestReplayFreshSchedulesFirstActivity(t *testing.T) {
	h := (&hb{}).started(`"bob"`)
	res := mustReplay(t, seqWF, h)
	if len(res.Commands) != 1 || res.Commands[0].ActivityName != "Greet" || res.Commands[0].Seq != 1 || string(res.Commands[0].Input) != `"bob"` {
		t.Fatalf("commands = %+v", res.Commands)
	}
	if res.SeenEventID != 1 {
		t.Fatalf("seen = %d", res.SeenEventID)
	}
}

func TestReplayUsesRecordedResults(t *testing.T) {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"Hello bob"`)
	res := mustReplay(t, seqWF, h)
	if len(res.Commands) != 1 || res.Commands[0].ActivityName != "Shout" || string(res.Commands[0].Input) != `"Hello bob"` {
		t.Fatalf("commands = %+v", res.Commands)
	}
	h.wtc(h.last()).sched(2, "Shout", `"Hello bob"`).done(2, `"HELLO BOB"`)
	res = mustReplay(t, seqWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandCompleteWorkflow || string(res.Commands[0].Result) != `"HELLO BOB"` {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

func TestReplayActivityFailureSurfacesToWorkflow(t *testing.T) {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).failed(1, "boom")
	res := mustReplay(t, seqWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandFailWorkflow {
		t.Fatalf("commands = %+v", res.Commands)
	}
	if !strings.Contains(res.Commands[0].Failure.Message, "boom") {
		t.Fatalf("failure = %+v", res.Commands[0].Failure)
	}
}

func TestReplayClosedHistory(t *testing.T) {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"a"`).
		wtc(4).sched(2, "Shout", `"a"`).done(2, `"A"`)
	h.wtc(h.last()).add(api.Event{Type: api.EventWorkflowCompleted, Result: json.RawMessage(`"A"`)})
	res := mustReplay(t, seqWF, h)
	if !res.Closed || len(res.Commands) != 0 {
		t.Fatalf("res = %+v", res)
	}
	// Changing the recorded result is detected even on a closed history.
	h.evs[len(h.evs)-1].Result = json.RawMessage(`"B"`)
	if _, err := Replay(seqWF, info, h.evs); err == nil {
		t.Fatal("expected non-determinism on changed workflow result")
	}
}

func asND(t *testing.T, err error) *NonDeterminismError {
	t.Helper()
	var nd *NonDeterminismError
	if !errors.As(err, &nd) {
		t.Fatalf("want NonDeterminismError, got %v", err)
	}
	return nd
}

func TestNonDeterminismActivityNameDiff(t *testing.T) {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet_v2", `"bob"`)
	_, err := Replay(seqWF, info, h.evs)
	nd := asND(t, err)
	msg := nd.Error()
	for _, want := range []string{"activity name differs", `name="Greet_v2"`, `name="Greet"`, "event 3", "seq=1"} {
		if !strings.Contains(msg, want) {
			t.Errorf("diff missing %q:\n%s", want, msg)
		}
	}
	t.Logf("example diff:\n%s", msg)
}

func TestNonDeterminismInputDiff(t *testing.T) {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"alice"`)
	nd := asND(t, func() error { _, err := Replay(seqWF, info, h.evs); return err }())
	if nd.Reason != "activity input differs" {
		t.Fatalf("reason = %q", nd.Reason)
	}
}

func TestNonDeterminismMissingAndExtraCommands(t *testing.T) {
	// History has two commands in the first task; code issues one.
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).sched(2, "Other", `1`)
	nd := asND(t, func() error { _, err := Replay(seqWF, info, h.evs); return err }())
	if !strings.Contains(nd.Reason, "did not issue") {
		t.Fatalf("reason = %q", nd.Reason)
	}
	// History has no command in the first task; code issues one.
	h2 := (&hb{}).started(`"bob"`).wtc(1)
	nd = asND(t, func() error { _, err := Replay(seqWF, info, h2.evs); return err }())
	if !strings.Contains(nd.Reason, "not in history") {
		t.Fatalf("reason = %q", nd.Reason)
	}
}

func TestNonDeterminismResultForUnscheduledActivity(t *testing.T) {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).done(7, `"x"`)
	asND(t, func() error { _, err := Replay(seqWF, info, h.evs); return err }())
}

// raceWF starts A and B; whichever result the workflow sees first wins and is
// passed to C. Correct replay depends on delivering results in the same
// batches the original execution saw.
func raceWF(ctx Context, _ json.RawMessage) (any, error) {
	first, setFirst := NewFuture(ctx)
	won := false
	for _, name := range []string{"A", "B"} {
		f := ExecuteActivity(ctx, name, name)
		Go(ctx, func(ctx Context) {
			_ = f.Get(ctx, nil)
			if !won {
				won = true
				setFirst.Set(name, nil)
			}
		})
	}
	var winner string
	if err := first.Get(ctx, &winner); err != nil {
		return nil, err
	}
	var out string
	if err := ExecuteActivity(ctx, "C", winner).Get(ctx, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func TestReplayRespectsWorkflowTaskBatches(t *testing.T) {
	// Original execution: B completed first (event 5) and the second workflow
	// task saw only that (seen=5), so it scheduled C("B"). A's result
	// (event 8) arrived later. Delivering all results before running would
	// run A's coroutine first and schedule C("A") -> false non-determinism.
	h := (&hb{}).started(`null`).wtc(1).sched(1, "A", `"A"`).sched(2, "B", `"B"`).
		done(2, `"b"`).wtc(5).sched(3, "C", `"B"`).done(1, `"a"`)
	res := mustReplay(t, raceWF, h)
	if len(res.Commands) != 0 {
		t.Fatalf("unexpected commands %+v", res.Commands)
	}
	h.done(3, `"c"`)
	res = mustReplay(t, raceWF, h)
	if len(res.Commands) != 1 || string(res.Commands[0].Result) != `"c"` {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

func TestPanicIsReported(t *testing.T) {
	fn := func(ctx Context, _ json.RawMessage) (any, error) { panic("kaboom") }
	_, err := Replay(fn, info, (&hb{}).started(`null`).evs)
	var pe *PanicError
	if !errors.As(err, &pe) || !strings.Contains(pe.Error(), "kaboom") || pe.Stack == "" {
		t.Fatalf("got %v", err)
	}
}

func TestNoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	h := (&hb{}).started(`null`).wtc(1).sched(1, "A", `"A"`).sched(2, "B", `"B"`)
	for i := 0; i < 200; i++ {
		mustReplay(t, raceWF, h) // leaves 3 blocked coroutines each time
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before+2 {
		t.Fatalf("goroutines: before=%d after=%d", before, n)
	}
}

func TestMalformedHistoryRejected(t *testing.T) {
	h := (&hb{}).started(`null`)
	h.evs[0].ID = 2
	if _, err := Replay(seqWF, info, h.evs); err == nil {
		t.Fatal("non-contiguous history accepted")
	}
	if _, err := Replay(seqWF, info, nil); err == nil {
		t.Fatal("empty history accepted")
	}
}

func sleepWF(ctx Context, _ json.RawMessage) (any, error) {
	if err := Sleep(ctx, 5*time.Second); err != nil {
		return nil, err
	}
	var r string
	err := ExecuteActivity(ctx, "After", "x").Get(ctx, &r)
	return r, err
}

func (h *hb) timerStarted(seq int64, d time.Duration) *hb {
	return h.add(api.Event{Type: api.EventTimerStarted, Seq: seq, TimerDuration: d})
}

func (h *hb) timerFired(seq int64) *hb {
	return h.add(api.Event{Type: api.EventTimerFired, Seq: seq})
}

func TestReplayTimers(t *testing.T) {
	h := (&hb{}).started(`null`)
	res := mustReplay(t, sleepWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandStartTimer || res.Commands[0].TimerDuration != 5*time.Second || res.Commands[0].Seq != 1 {
		t.Fatalf("commands = %+v", res.Commands)
	}
	h.wtc(1).timerStarted(1, 5*time.Second)
	if res := mustReplay(t, sleepWF, h); len(res.Commands) != 0 {
		t.Fatalf("workflow did not wait for the timer: %+v", res.Commands)
	}
	h.timerFired(1)
	res = mustReplay(t, sleepWF, h)
	if len(res.Commands) != 1 || res.Commands[0].ActivityName != "After" || res.Commands[0].Seq != 2 {
		t.Fatalf("after firing: %+v", res.Commands)
	}
	// Changing the duration in code is detected.
	bad := (&hb{}).started(`null`).wtc(1).timerStarted(1, 7*time.Second)
	nd := asND(t, func() error { _, err := Replay(sleepWF, info, bad.evs); return err }())
	if nd.Reason != "timer duration differs" {
		t.Fatalf("reason = %q", nd.Reason)
	}
}

func TestZeroTimerIsImmediateAndUnrecorded(t *testing.T) {
	fn := func(ctx Context, _ json.RawMessage) (any, error) {
		return "ok", Sleep(ctx, 0)
	}
	res := mustReplay(t, fn, (&hb{}).started(`null`))
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandCompleteWorkflow {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

// approvalWF waits up to 1h for an "approve" signal.
func approvalWF(ctx Context, _ json.RawMessage) (any, error) {
	ch := GetSignalChannel(ctx, "approve")
	ok, err := AwaitWithTimeout(ctx, time.Hour, func() bool { return ch.Len() > 0 })
	if err != nil {
		return nil, err
	}
	if !ok {
		return "timed out", nil
	}
	var who string
	if err := ch.Receive(ctx, &who); err != nil {
		return nil, err
	}
	return "approved by " + who, nil
}

func (h *hb) signal(name, payload string) *hb {
	return h.add(api.Event{Type: api.EventSignalReceived, SignalName: name, Input: json.RawMessage(payload)})
}

func TestApprovalSignalPath(t *testing.T) {
	h := (&hb{}).started(`null`)
	res := mustReplay(t, approvalWF, h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandStartTimer {
		t.Fatalf("commands = %+v", res.Commands)
	}
	h.wtc(1).timerStarted(1, time.Hour).signal("approve", `"ada"`)
	res = mustReplay(t, approvalWF, h)
	if len(res.Commands) != 1 || string(res.Commands[0].Result) != `"approved by ada"` {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

func TestApprovalTimeoutPath(t *testing.T) {
	h := (&hb{}).started(`null`).wtc(1).timerStarted(1, time.Hour).timerFired(1)
	res := mustReplay(t, approvalWF, h)
	if len(res.Commands) != 1 || string(res.Commands[0].Result) != `"timed out"` {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

func TestSignalsBufferedInOrder(t *testing.T) {
	fn := func(ctx Context, _ json.RawMessage) (any, error) {
		ch := GetSignalChannel(ctx, "s")
		var a, b int
		if err := ch.Receive(ctx, &a); err != nil {
			return nil, err
		}
		if err := ch.Receive(ctx, &b); err != nil {
			return nil, err
		}
		if ok, _ := ch.ReceiveAsync(nil); ok {
			return nil, errors.New("extra signal")
		}
		return a*10 + b, nil
	}
	h := (&hb{}).started(`null`).signal("s", `1`).signal("other", `9`).signal("s", `2`)
	res := mustReplay(t, fn, h)
	if len(res.Commands) != 1 || string(res.Commands[0].Result) != `12` {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

func TestReplayWithReportsEachTask(t *testing.T) {
	wf := func(ctx Context, raw json.RawMessage) (any, error) {
		Log(ctx, "start", "n", 1)
		var g string
		if err := ExecuteActivity(ctx, "Greet", "bob").Get(ctx, &g); err != nil {
			return nil, err
		}
		Log(ctx, "greeted", "g", g)
		return nil, ExecuteActivity(ctx, "Shout", g).Get(ctx, nil)
	}
	h := (&hb{}).started(`null`).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"Hello bob"`)
	var traces []TaskTrace
	if _, err := ReplayWith(wf, info, h.evs, ReplayOptions{OnTask: func(tt TaskTrace) { traces = append(traces, tt) }}); err != nil {
		t.Fatal(err)
	}
	if len(traces) != 2 {
		t.Fatalf("traces = %+v", traces)
	}
	t1, t2 := traces[0], traces[1]
	if t1.Task != 1 || t1.New || len(t1.Recorded) != 1 || len(t1.Issued) != 1 || len(t1.Logs) != 1 || !t1.Logs[0].Replaying {
		t.Fatalf("task 1 = %+v", t1)
	}
	if t2.Task != 2 || !t2.New || len(t2.Delivered) != 1 || t2.Delivered[0].Type != api.EventActivityCompleted ||
		len(t2.Issued) != 1 || t2.Issued[0].ActivityName != "Shout" || len(t2.Logs) != 1 || t2.Logs[0].Replaying {
		t.Fatalf("task 2 = %+v", t2)
	}

	// A divergence is reported on the task where it happens.
	changed := func(ctx Context, raw json.RawMessage) (any, error) {
		return nil, ExecuteActivity(ctx, "Wave", "bob").Get(ctx, nil)
	}
	traces = nil
	_, err := ReplayWith(changed, info, h.evs, ReplayOptions{OnTask: func(tt TaskTrace) { traces = append(traces, tt) }})
	var nd *NonDeterminismError
	if !errors.As(err, &nd) || len(traces) != 1 || traces[0].Err == nil {
		t.Fatalf("err=%v traces=%+v", err, traces)
	}
}
