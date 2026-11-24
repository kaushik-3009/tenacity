// Package property contains property-based tests that drive the real server
// and the real replay engine through random interleavings.
package property

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// ---- the workflow under test: an interpreter for random programs ----

type step struct {
	Kind int `json:"k"` // 0 = single, 1 = parallel, 2 = race, 3 = durable sleep
	N    int `json:"n"`
	V    int `json:"v"`
}

var unlimited = &api.RetryPolicy{MaximumAttempts: -1}

func progWF(ctx workflow.Context, prog []step) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{RetryPolicy: unlimited})
	sum := 0
	for i, s := range prog {
		switch s.Kind {
		case 0:
			var r int
			if err := workflow.ExecuteActivity(ctx, "Echo", s.V).Get(ctx, &r); err != nil {
				return 0, err
			}
			sum += r
		case 1:
			fs := make([]workflow.Future, s.N)
			for j := range fs {
				fs[j] = workflow.ExecuteActivity(ctx, "Echo", s.V+j)
			}
			for _, f := range fs {
				var r int
				if err := f.Get(ctx, &r); err != nil {
					return 0, err
				}
				sum += r
			}
		case 2:
			// Outcome depends on result arrival order: exercises batch replay.
			first, set := workflow.NewFuture(ctx)
			won, failed := false, 0
			for j := 0; j < s.N; j++ {
				f := workflow.ExecuteActivity(ctx, "Echo", s.V+j)
				workflow.Go(ctx, func(ctx workflow.Context) {
					err := f.Get(ctx, nil)
					failed++
					switch {
					case won:
					case err == nil:
						won = true
						set.Set(j, nil)
					case failed == s.N:
						// Every branch failed: resolve the race with the
						// error, otherwise the workflow deadlocks on
						// `first` (a user-code bug the engine can't fix).
						won = true
						set.Set(nil, err)
					}
				})
			}
			var w int
			if err := first.Get(ctx, &w); err != nil {
				return 0, err
			}
			var r int
			if err := workflow.ExecuteActivity(ctx, "Echo", 1000*(i+1)+w).Get(ctx, &r); err != nil {
				return 0, err
			}
			sum += r
		case 3:
			if err := workflow.Sleep(ctx, time.Duration(1+s.V%5)*time.Second); err != nil {
				return 0, err
			}
		}
	}
	return sum, nil
}

func progFunc() workflow.Func {
	return func(ctx workflow.Context, raw json.RawMessage) (any, error) {
		var p []step
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, err
		}
		return progWF(ctx, p)
	}
}

// ---- harness ----

type harness struct {
	t   *rapid.T
	ctx context.Context
	svc *server.Service
	clk *clock.Fake
	w   *worker.Worker
	st  *store.SQLite

	abandonedAct []*api.ActivityTask
	stats        stats
}

type stats struct {
	wfTasks, wfCrashes, actCompletes, actFails, actNonRetry, actCrashes, lateAccepted, lateRejected, advances, timersFired int
}

var dbSeq atomic.Int64

func newHarness(t *rapid.T, dir string) *harness {
	st, err := store.OpenSQLite(filepath.Join(dir, fmt.Sprintf("p%d.db", dbSeq.Add(1))), store.SQLiteOptions{Synchronous: "OFF"})
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.NewFake(time.Unix(1_700_000_000, 0))
	svc := server.New([]store.Store{st}, clk, server.Config{
		Seed:                1,
		WorkflowTaskTimeout: 10 * time.Second,
		DefaultStartToClose: 30 * time.Second,
		DefaultRetry:        api.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 10 * time.Second},
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	w := worker.New(svc, worker.Options{TaskQueue: "q", WorkerID: "w", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	worker.RegisterWorkflow(w, "prog", progWF)
	return &harness{t: t, ctx: context.Background(), svc: svc, clk: clk, w: w, st: st}
}

func (h *harness) poll() req { return req{TaskQueue: "q", WorkerID: "w"} }

type req = api.PollRequest

func (h *harness) closed() bool {
	info, err := h.svc.Describe(h.ctx, "wf")
	if err != nil {
		h.t.Fatal(err)
	}
	return info.Status != api.StatusRunning
}

// workflowTask processes (or crashes on) one workflow task.
func (h *harness) workflowTask(crash bool) {
	wt, err := h.svc.PollWorkflowTask(h.ctx, h.poll())
	if err != nil {
		h.t.Fatal(err)
	}
	if wt == nil {
		return
	}
	if crash {
		h.stats.wfCrashes++
		return // lease will expire
	}
	h.stats.wfTasks++
	if err := h.w.ProcessWorkflowTask(h.ctx, wt); err != nil {
		h.t.Fatalf("process workflow task: %v", err)
	}
	if info, _ := h.svc.Describe(h.ctx, "wf"); info.LastTaskFailure != nil {
		h.t.Fatalf("workflow task failed: %+v", info.LastTaskFailure)
	}
}

func echo(at *api.ActivityTask) json.RawMessage { return at.Input }

// activityTask processes one activity task with the given outcome:
// 0 complete, 1 retryable failure, 2 crash, 3 non-retryable failure.
func (h *harness) activityTask(outcome int) {
	at, err := h.svc.PollActivityTask(h.ctx, h.poll())
	if err != nil {
		h.t.Fatal(err)
	}
	if at == nil {
		return
	}
	switch outcome {
	case 0:
		h.stats.actCompletes++
		err = h.svc.CompleteActivityTask(h.ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Result: echo(at)})
	case 1:
		h.stats.actFails++
		err = h.svc.FailActivityTask(h.ctx, api.FailActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Failure: api.Failure{Message: "transient"}})
	case 2:
		h.stats.actCrashes++
		h.abandonedAct = append(h.abandonedAct, at)
	case 3:
		h.stats.actNonRetry++
		err = h.svc.FailActivityTask(h.ctx, api.FailActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Failure: api.Failure{Message: "fatal", NonRetryable: true}})
	}
	if err != nil {
		h.t.Fatalf("activity outcome %d: %v", outcome, err)
	}
}

// lateComplete: a "crashed" worker comes back and reports. It must either be
// accepted (its lease is still the current one) or fenced off — never both
// accepted and duplicated (checked by I3 at the end).
func (h *harness) lateComplete(i int) {
	if len(h.abandonedAct) == 0 {
		return
	}
	i %= len(h.abandonedAct)
	at := h.abandonedAct[i]
	h.abandonedAct = append(h.abandonedAct[:i], h.abandonedAct[i+1:]...)
	err := h.svc.CompleteActivityTask(h.ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken, Result: echo(at)})
	switch {
	case err == nil:
		h.stats.lateAccepted++
	case api.IsCode(err, api.CodeStaleLease):
		h.stats.lateRejected++
	default:
		h.t.Fatalf("late completion: %v", err)
	}
}

func (h *harness) advance(d time.Duration) {
	h.stats.advances++
	h.clk.Advance(d)
	if _, err := h.svc.ReapExpiredLeases(h.ctx); err != nil {
		h.t.Fatal(err)
	}
	fired, err := h.svc.FireDueTimers(h.ctx)
	if err != nil {
		h.t.Fatal(err)
	}
	h.stats.timersFired += fired
}

// drain runs the system fault-free until the workflow closes.
func (h *harness) drain() {
	for i := 0; i < 2000 && !h.closed(); i++ {
		h.workflowTask(false)
		h.activityTask(0)
		h.advance(11 * time.Second)
	}
	if !h.closed() {
		hist, _ := h.svc.History(h.ctx, "wf")
		var b strings.Builder
		for _, ev := range hist.Events {
			fmt.Fprintf(&b, "\n  %d %s seq=%d", ev.ID, ev.Type, ev.Seq)
		}
		h.t.Fatalf("workflow did not close after drain (I7 liveness); history:%s", b.String())
	}
}

// ---- generators ----

func genProgram(t *rapid.T) []step {
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) step {
		k := rapid.IntRange(0, 3).Draw(t, "kind")
		n := 1
		if k == 1 || k == 2 {
			n = rapid.IntRange(2, 3).Draw(t, "n")
		}
		return step{Kind: k, N: n, V: rapid.IntRange(0, 50).Draw(t, "v")}
	}), 1, 6).Draw(t, "program")
}

// ---- invariant checks ----

func checkInvariants(t *rapid.T, hist []api.Event) {
	terminals := 0
	scheduled := map[int64]bool{}
	outcomes := map[int64]int{}
	for i, ev := range hist {
		if ev.ID != int64(i+1) {
			t.Fatalf("I1: event at %d has id %d", i, ev.ID)
		}
		switch ev.Type {
		case api.EventActivityScheduled:
			if scheduled[ev.Seq] {
				t.Fatalf("seq %d scheduled twice", ev.Seq)
			}
			scheduled[ev.Seq] = true
		case api.EventActivityCompleted, api.EventActivityFailed:
			if !scheduled[ev.Seq] {
				t.Fatalf("outcome for unscheduled seq %d", ev.Seq)
			}
			outcomes[ev.Seq]++
			if outcomes[ev.Seq] > 1 {
				t.Fatalf("I3: seq %d has %d outcomes", ev.Seq, outcomes[ev.Seq])
			}
		}
		if api.IsTerminal(ev.Type) {
			terminals++
			if i != len(hist)-1 {
				t.Fatalf("I2: terminal event %d is not last (len %d)", ev.ID, len(hist))
			}
		}
	}
	if terminals != 1 {
		t.Fatalf("I2: %d terminal events", terminals)
	}
}

func TestPropReplayUnderFaults(t *testing.T) {
	dir := t.TempDir()
	fn := progFunc()
	var total stats
	rapid.Check(t, func(t *rapid.T) {
		prog := genProgram(t)
		h := newHarness(t, dir)
		defer h.st.Close()
		in, _ := json.Marshal(prog)
		if _, err := h.svc.StartWorkflow(h.ctx, api.StartWorkflowRequest{WorkflowID: "wf", WorkflowType: "prog", TaskQueue: "q", Input: in}); err != nil {
			t.Fatal(err)
		}
		steps := rapid.IntRange(0, 150).Draw(t, "steps")
		for i := 0; i < steps && !h.closed(); i++ {
			switch rapid.IntRange(0, 9).Draw(t, "action") {
			case 0, 1, 2:
				h.workflowTask(rapid.IntRange(0, 9).Draw(t, "wfCrash") == 0)
			case 3, 4, 5, 6:
				// Mostly successes; non-retryable failures are rare.
				o := rapid.SampledFrom([]int{0, 0, 0, 0, 1, 1, 2, 2, 3}).Draw(t, "outcome")
				h.activityTask(o)
			case 7:
				h.lateComplete(rapid.IntRange(0, 100).Draw(t, "late"))
			default:
				h.advance(time.Duration(rapid.IntRange(0, 40).Draw(t, "secs")) * time.Second)
			}
		}
		h.drain()

		hist, err := h.svc.History(h.ctx, "wf")
		if err != nil {
			t.Fatal(err)
		}
		checkInvariants(t, hist.Events)

		// I4: replaying every committed prefix of the final history succeeds.
		// A WorkflowTaskCompleted and its commands are appended atomically,
		// so a prefix that ends between them never existed and is skipped.
		info := workflow.Info{WorkflowID: "wf", RunID: hist.RunID}
		for j := 1; j <= len(hist.Events); j++ {
			if j < len(hist.Events) && api.IsCommandEvent(hist.Events[j].Type) {
				continue
			}
			if _, err := workflow.Replay(fn, info, hist.Events[:j]); err != nil {
				t.Fatalf("I4: replay of prefix [:%d] failed: %v", j, err)
			}
		}
		// Negative: corrupting any recorded command is detected.
		var cmdIdx []int
		for i, ev := range hist.Events {
			if ev.Type == api.EventActivityScheduled {
				cmdIdx = append(cmdIdx, i)
			}
		}
		if len(cmdIdx) > 0 {
			k := rapid.SampledFrom(cmdIdx).Draw(t, "corrupt")
			bad := append([]api.Event(nil), hist.Events...)
			bad[k].Input = json.RawMessage(`"corrupted"`)
			_, err := workflow.Replay(fn, info, bad)
			var nd *workflow.NonDeterminismError
			if !errors.As(err, &nd) {
				t.Fatalf("corrupted event %d not detected: %v", bad[k].ID, err)
			}
		}
		s := h.stats
		total.wfTasks += s.wfTasks
		total.wfCrashes += s.wfCrashes
		total.actCompletes += s.actCompletes
		total.actFails += s.actFails
		total.actNonRetry += s.actNonRetry
		total.actCrashes += s.actCrashes
		total.lateAccepted += s.lateAccepted
		total.lateRejected += s.lateRejected
		total.advances += s.advances
		total.timersFired += s.timersFired
	})
	// Shows the faults actually happened (a property test that never
	// exercises its fault paths proves nothing).
	t.Logf("fault coverage: %+v", total)
	if total.wfCrashes == 0 || total.actCrashes == 0 || total.actFails == 0 || total.timersFired == 0 {
		t.Fatalf("fault paths not exercised: %+v", total)
	}
	// A rejected late completion needs a crash plus a re-lease plus the old
	// attempt finishing: rapid's 20 cases under -short miss it on ~7% of
	// random seeds (measured 2/30), so only full runs require it.
	if total.lateRejected == 0 && !testing.Short() {
		t.Fatalf("late-rejection path not exercised: %+v", total)
	}
}
