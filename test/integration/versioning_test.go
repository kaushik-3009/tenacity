package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/debugger"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// docWF builds one deploy of a "Doc" workflow: draft, wait for a "go"
// signal, then publish. reviewMax < 0 means the code predates the review
// step; otherwise a Review step after Draft is guarded by
// GetVersion("review", reviewMin, reviewMax). A run parked on the signal has
// passed the change point; one that reaches it only after a deploy takes the
// new version, as GetVersion intends.
func docWF(reviewMin, reviewMax int) func(workflow.Context, string) (string, error) {
	return func(ctx workflow.Context, topic string) (string, error) {
		var draft string
		if err := workflow.ExecuteActivity(ctx, "Draft", topic).Get(ctx, &draft); err != nil {
			return "", err
		}
		if reviewMax >= 0 {
			if v := workflow.GetVersion(ctx, "review", reviewMin, reviewMax); v >= 1 {
				if err := workflow.ExecuteActivity(ctx, "Review", draft).Get(ctx, &draft); err != nil {
					return "", err
				}
			}
		}
		if err := workflow.GetSignalChannel(ctx, "go").Receive(ctx, nil); err != nil {
			return "", err
		}
		var out string
		err := workflow.ExecuteActivity(ctx, "Publish", draft).Get(ctx, &out)
		return out, err
	}
}

// TestVersioningAcrossDeploy runs the deploy sequence from ADR-0027 against a
// real server: a run started on old code finishes on the old branch after
// new code ships, new runs take the new branch, the replay gate counts the
// versions in use, and code that dropped a branch too early parks the run
// (UnsupportedVersion) until a worker that supports it comes back.
func TestVersioningAcrossDeploy(t *testing.T) {
	// The setup worker serves another queue; each deploy below is its own
	// worker on "docs", stopped before the next starts.
	e := setup(t, func(*worker.Worker) {}, func(o *worker.Options) { o.TaskQueue = "idle" })
	register := func(minV, maxV int) func(*worker.Worker) {
		return func(w *worker.Worker) {
			worker.RegisterActivity(w, "Draft", func(_ context.Context, s string) (string, error) { return "draft of " + s, nil })
			worker.RegisterActivity(w, "Review", func(_ context.Context, s string) (string, error) { return s + ", reviewed", nil })
			worker.RegisterActivity(w, "Publish", func(_ context.Context, s string) (string, error) { return strings.ToUpper(s), nil })
			worker.RegisterWorkflow(w, "Doc", docWF(minV, maxV))
		}
	}
	oldCode, newCode, strictCode := register(-1, -1), register(workflow.DefaultVersion, 1), register(1, 1)
	deploys := 0
	deploy := func(reg func(*worker.Worker)) (stop func()) {
		deploys++
		ctx, cancel := context.WithCancel(e.ctx)
		w := worker.New(e.c, worker.Options{TaskQueue: "docs", WorkerID: fmt.Sprintf("deploy-%d", deploys), Logger: quiet})
		reg(w)
		done := make(chan struct{})
		go func() { _ = w.Run(ctx); close(done) }()
		return func() { cancel(); <-done }
	}
	start := func(id string) {
		if _, err := e.c.StartWorkflow(e.ctx, id, "Doc", "docs", id); err != nil {
			t.Fatal(err)
		}
		// Parked on the signal: Draft done and the task after it completed.
		waitFor(t, func() bool {
			h, _ := e.c.History(e.ctx, id)
			n := len(h.Events)
			return n > 0 && h.Events[n-1].Type == api.EventWorkflowTaskCompleted &&
				hasEvent(h.Events, api.EventActivityCompleted)
		})
	}
	finish := func(id, want string) {
		t.Helper()
		if err := e.c.SignalWorkflow(e.ctx, id, "go", nil); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(e.ctx, 20*time.Second)
		defer cancel()
		info, err := e.c.WaitForClose(ctx, id, 20*time.Millisecond)
		if err != nil || info.Status != api.StatusCompleted || string(info.Result) != want {
			t.Fatalf("%s: %v %+v", id, err, info)
		}
	}
	check := func(reg func(*worker.Worker), args ...string) (string, error) {
		var out bytes.Buffer
		err := debugger.Main(append(args, "-check", "-server", e.url), reg, nil, &out)
		return out.String(), err
	}

	// Old code; one run parks before the change point.
	stop := deploy(oldCode)
	start("old-1")
	start("old-2")
	stop()

	// Deploy the change. The old run replays to DefaultVersion and skips
	// Review; a new run records version 1 and takes it.
	stop = deploy(newCode)
	start("new-1")
	finish("old-1", `"DRAFT OF OLD-1"`)
	finish("new-1", `"DRAFT OF NEW-1, REVIEWED"`)
	h, err := e.c.History(e.ctx, "new-1")
	if err != nil {
		t.Fatal(err)
	}
	if !hasMarker(h.Events, "version/review", `{"version":1}`) {
		t.Fatalf("new-1 has no version marker: %+v", h.Events)
	}
	if h, _ := e.c.History(e.ctx, "old-1"); hasEvent(h.Events, api.EventMarkerRecorded) {
		t.Fatal("old-1 recorded a marker")
	}

	// The gate counts versions in use: old-1 and old-2 (still running) passed
	// the change on old code; new-1 took version 1.
	out, err := check(newCode)
	t.Logf("check with the new code:\n%s", out)
	if err != nil || !strings.Contains(out, "review") || !strings.Contains(out, "default: 2, 1: 1") {
		t.Fatalf("check: %v\n%s", err, out)
	}
	// Dropping the old branch now would strand old-2, still running: the gate
	// says so before the deploy.
	out, err = check(strictCode)
	t.Logf("check with the old branch removed:\n%s", out)
	if !errors.Is(err, debugger.ErrDiverged) || !strings.Contains(out, "UNSUPPORTED_VERSION") {
		t.Fatalf("strict check: %v\n%s", err, out)
	}
	stop()

	// Ship it anyway: old-2 (started on old code) cannot replay, so its task
	// fails as UnsupportedVersion and the run waits, still RUNNING.
	stop = deploy(strictCode)
	if err := e.c.SignalWorkflow(e.ctx, "old-2", "go", nil); err != nil {
		t.Fatal(err)
	}
	var parked api.RunInfo
	waitFor(t, func() bool {
		parked, _ = e.c.Describe(e.ctx, "old-2")
		return parked.LastTaskFailure != nil
	})
	if parked.Status != api.StatusRunning || parked.LastTaskFailure.Type != api.FailureUnsupportedVersion {
		t.Fatalf("old-2 = %+v / %+v", parked, parked.LastTaskFailure)
	}
	t.Logf("old-2 parked: %s: %s", parked.LastTaskFailure.Type, parked.LastTaskFailure.Message)
	stop()

	// Roll back to the code that still has the old branch: old-2 finishes.
	stop = deploy(newCode)
	defer stop()
	ctx, cancel := context.WithTimeout(e.ctx, 20*time.Second)
	defer cancel()
	info, err := e.c.WaitForClose(ctx, "old-2", 20*time.Millisecond)
	if err != nil || info.Status != api.StatusCompleted || string(info.Result) != `"DRAFT OF OLD-2"` {
		t.Fatalf("old-2: %v %+v", err, info)
	}
}

func hasEvent(evs []api.Event, typ api.EventType) bool {
	for _, ev := range evs {
		if ev.Type == typ {
			return true
		}
	}
	return false
}

func hasMarker(evs []api.Event, name, value string) bool {
	for _, ev := range evs {
		if ev.Type == api.EventMarkerRecorded && ev.MarkerName == name && string(ev.Input) == value {
			return true
		}
	}
	return false
}
