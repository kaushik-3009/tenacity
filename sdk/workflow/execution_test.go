package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// fanWF schedules n activities in parallel, waits on a signal or a timer,
// then runs one more activity with the joined results: parallel futures,
// coroutines, signals, timers and failures in one workflow.
func fanWF(ctx Context, raw json.RawMessage) (any, error) {
	var n int
	_ = json.Unmarshal(raw, &n)
	futs := make([]Future, n)
	for i := range futs {
		futs[i] = ExecuteActivity(ctx, fmt.Sprintf("Fan%d", i), i)
	}
	got := make([]string, n)
	for i, f := range futs {
		var s string
		if err := f.Get(ctx, &s); err != nil {
			s = "err"
		}
		got[i] = s
	}
	ch := GetSignalChannel(ctx, "go")
	if _, err := AwaitWithTimeout(ctx, time.Minute, func() bool { return ch.Len() > 0 }); err != nil {
		return nil, err
	}
	var out string
	err := ExecuteActivity(ctx, "Join", got).Get(ctx, &out)
	return out, err
}

// longWF runs k sequential activities: long histories.
func longWF(ctx Context, raw json.RawMessage) (any, error) {
	var k int
	_ = json.Unmarshal(raw, &k)
	acc := ""
	for i := 0; i < k; i++ {
		var s string
		if err := ExecuteActivity(ctx, "Step", acc).Get(ctx, &s); err != nil {
			return nil, err
		}
		acc = s
	}
	return acc, nil
}

// sim is a minimal server: it records completions as events and produces
// results for outstanding activities and timers in random batches.
type sim struct {
	rng      *rand.Rand
	h        hb
	open     map[int64]api.Command // outstanding activities and timers by seq
	signaled bool
	closed   bool
}

func (s *sim) record(res *Result) {
	s.h.wtc(res.SeenEventID)
	for _, c := range res.Commands {
		ev := api.Event{Type: c.Type.EventTypeFor(), Seq: c.Seq, ActivityName: c.ActivityName, Input: c.Input,
			TimerDuration: c.TimerDuration, Result: c.Result, Failure: c.Failure}
		s.h.add(ev)
		switch c.Type {
		case api.CommandScheduleActivity, api.CommandStartTimer:
			s.open[c.Seq] = c
		case api.CommandCompleteWorkflow, api.CommandFailWorkflow:
			s.closed = true
		}
	}
}

// results adds up to n result events (activity done/failed, timer fired,
// the signal), in random order.
func (s *sim) results(n int) {
	for ; n > 0; n-- {
		var seqs []int64
		for q := range s.open {
			seqs = append(seqs, q)
		}
		if len(seqs) == 0 && s.signaled {
			return
		}
		if !s.signaled && (len(seqs) == 0 || s.rng.IntN(4) == 0) {
			s.h.signal("go", `"now"`)
			s.signaled = true
			continue
		}
		// Sort for determinism, then pick.
		for i := range seqs {
			for j := i + 1; j < len(seqs); j++ {
				if seqs[j] < seqs[i] {
					seqs[i], seqs[j] = seqs[j], seqs[i]
				}
			}
		}
		q := seqs[s.rng.IntN(len(seqs))]
		c := s.open[q]
		delete(s.open, q)
		switch {
		case c.Type == api.CommandStartTimer:
			s.h.timerFired(q)
		case s.rng.IntN(5) == 0:
			s.h.failed(q, "boom")
		default:
			s.h.done(q, fmt.Sprintf(`"r%d"`, q))
		}
	}
}

func sameResult(a, b *Result) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb)
}

// TestContinueMatchesFullReplay drives workflows task by task. At every
// task the cached execution's commands must equal a full replay's, under
// random result batching (including results that arrive while a task runs,
// before its completion is recorded) and random cache loss.
func TestContinueMatchesFullReplay(t *testing.T) {
	wfs := map[string]struct {
		fn    Func
		input string
	}{
		"seq": {seqWF, `"bob"`}, "race": {raceWF, `null`}, "sleep": {sleepWF, `null`},
		"approval": {approvalWF, `null`}, "fan": {fanWF, `4`}, "loop": {longWF, `30`},
	}
	var hits, misses int
	for name, w := range wfs {
		for seed := uint64(1); seed <= 60; seed++ {
			s := &sim{rng: rand.New(rand.NewPCG(seed, 7)), open: map[int64]api.Command{}}
			s.h.started(w.input)
			var x *Execution
			for task := 0; !s.closed; task++ {
				if task > 200 {
					t.Fatalf("%s seed %d: did not finish", name, seed)
				}
				full, err := ReplayWith(w.fn, info, s.h.evs, ReplayOptions{})
				if err != nil {
					t.Fatalf("%s seed %d task %d: full replay: %v", name, seed, task, err)
				}
				var got *Result
				if x != nil {
					got, err = x.Continue(s.h.evs[x.LastEventID():], ReplayOptions{})
					if err != nil {
						t.Fatalf("%s seed %d task %d: continue: %v", name, seed, task, err)
					}
					hits++
				} else {
					x, got, err = Start(w.fn, info, s.h.evs, ReplayOptions{})
					if err != nil {
						t.Fatalf("%s seed %d task %d: start: %v", name, seed, task, err)
					}
					misses++
				}
				if !sameResult(got, full) {
					t.Fatalf("%s seed %d task %d:\ncached %+v\nfull   %+v", name, seed, task, got, full)
				}
				if s.rng.IntN(10) == 0 { // cache evicted, or the next task goes to another worker
					x.Close()
					x = nil
				}
				// Some results arrive while the task runs: before its completion.
				s.results(s.rng.IntN(2))
				s.record(full)
				if s.closed {
					break
				}
				s.results(1 + s.rng.IntN(3))
			}
			if x != nil {
				x.Close()
			}
		}
	}
	t.Logf("%d tasks continued from cache, %d started", hits, misses)
	if hits < 500 { // most starts are first tasks, which cannot hit
		t.Fatalf("too few cache hits: %d vs %d", hits, misses)
	}
}

func TestContinueRejectsStaleHistory(t *testing.T) {
	h := (&hb{}).started(`"bob"`)
	x, res, err := Start(seqWF, info, h.evs, ReplayOptions{})
	if err != nil || len(res.Commands) != 1 {
		t.Fatal(res, err)
	}
	cases := map[string]func() []api.Event{
		// Our completion was rejected and another worker's attempt completed
		// with different commands (it cannot, deterministically, but a code
		// change could): the recorded commands do not match ours.
		"other commands": func() []api.Event {
			g := (&hb{evs: append([]api.Event(nil), h.evs...)}).wtc(1).sched(1, "Other", `"bob"`).done(1, `"x"`)
			return g.evs[1:]
		},
		"two completions": func() []api.Event {
			g := (&hb{evs: append([]api.Event(nil), h.evs...)}).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"x"`).wtc(3).sched(2, "Shout", `"x"`).done(2, `"y"`)
			return g.evs[1:]
		},
		"completion saw other events": func() []api.Event {
			g := (&hb{evs: append([]api.Event(nil), h.evs...)}).signal("s", `1`).wtc(2).sched(1, "Greet", `"bob"`)
			return g.evs[1:]
		},
		"gap": func() []api.Event {
			g := (&hb{evs: append([]api.Event(nil), h.evs...)}).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"x"`)
			return g.evs[2:]
		},
		"no completion": func() []api.Event {
			g := (&hb{evs: append([]api.Event(nil), h.evs...)}).signal("s", `1`)
			return g.evs[1:]
		},
		"empty": func() []api.Event { return nil },
	}
	for name, tail := range cases {
		t.Run(name, func(t *testing.T) {
			x, _, err := Start(seqWF, info, h.evs, ReplayOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := x.Continue(tail(), ReplayOptions{}); !errors.Is(err, ErrStale) {
				t.Fatalf("err = %v", err)
			}
			// A failed Continue closes the execution.
			if _, err := x.Continue(tail(), ReplayOptions{}); !errors.Is(err, ErrStale) {
				t.Fatalf("second err = %v", err)
			}
		})
	}
	x.Close()
}

func TestContinueReportsEachNewTask(t *testing.T) {
	h := (&hb{}).started(`"bob"`)
	x, _, err := Start(seqWF, info, h.evs, ReplayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer x.Close()
	h.wtc(1).sched(1, "Greet", `"bob"`).done(1, `"Hello bob"`)
	var traces []TaskTrace
	res, err := x.Continue(h.evs[1:], ReplayOptions{OnTask: func(tt TaskTrace) { traces = append(traces, tt) }})
	if err != nil {
		t.Fatal(err)
	}
	if len(traces) != 1 || !traces[0].New || traces[0].Task != 2 || len(traces[0].Delivered) != 1 ||
		!reflect.DeepEqual(traces[0].Issued, res.Commands) || res.SeenEventID != 4 {
		t.Fatalf("traces %+v res %+v", traces, res)
	}
}

func TestExecutionsDoNotLeakGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	for i := 0; i < 200; i++ {
		x, _, err := Start(fanWF, info, (&hb{}).started(`3`).evs, ReplayOptions{})
		if err != nil {
			t.Fatal(err)
		}
		x.Close()
		x.Close() // idempotent
	}
	time.Sleep(50 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+5 {
		t.Fatalf("goroutines %d -> %d", before, after)
	}
}
