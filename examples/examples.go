// Package examples contains demo workflows registered by `tenacity worker`.
package examples

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// Register adds all example workflows and activities to w.
func Register(w *worker.Worker) {
	worker.RegisterWorkflow(w, "Greeting", Greeting)
	worker.RegisterActivity(w, "Greet", Greet)
	worker.RegisterActivity(w, "Shout", Shout)

	worker.RegisterWorkflow(w, "Flaky", Flaky)
	worker.RegisterActivity(w, "FlakyOp", FlakyOp)

	worker.RegisterWorkflow(w, "FanOut", FanOut)
	worker.RegisterActivity(w, "Square", Square)

	worker.RegisterWorkflow(w, "Reminder", Reminder)

	worker.RegisterWorkflow(w, "GreetAll", GreetAll)
	worker.RegisterWorkflow(w, "Countdown", Countdown)
}

// Greeting runs two activities in sequence.
func Greeting(ctx workflow.Context, name string) (string, error) {
	var g, s string
	if err := workflow.ExecuteActivity(ctx, "Greet", name).Get(ctx, &g); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, "Shout", g).Get(ctx, &s); err != nil {
		return "", err
	}
	return s, nil
}

func Greet(_ context.Context, name string) (string, error) { return "Hello, " + name, nil }
func Shout(_ context.Context, s string) (string, error)    { return strings.ToUpper(s) + "!", nil }

// FlakyInput controls how many attempts of FlakyOp fail.
type FlakyInput struct {
	FailTimes   int  `json:"fail_times"`
	NonRetrying bool `json:"non_retrying,omitempty"`
}

// Flaky demonstrates retries with backoff: FlakyOp fails FailTimes times.
func Flaky(ctx workflow.Context, in FlakyInput) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &api.RetryPolicy{
			InitialInterval: 100 * time.Millisecond, BackoffCoefficient: 2,
			MaximumInterval: time.Second, MaximumAttempts: 5,
		},
	})
	var attempts int
	if err := workflow.ExecuteActivity(ctx, "FlakyOp", in).Get(ctx, &attempts); err != nil {
		return "", err
	}
	return fmt.Sprintf("succeeded on attempt %d", attempts), nil
}

// FlakyOp fails until attempt > FailTimes, deterministically.
func FlakyOp(ctx context.Context, in FlakyInput) (int, error) {
	info := activity.GetInfo(ctx)
	if in.NonRetrying {
		return 0, activity.NewNonRetryableError("permanent failure", nil)
	}
	if info.Attempt <= in.FailTimes {
		return 0, fmt.Errorf("transient failure on attempt %d (key %s)", info.Attempt, info.IdempotencyKey)
	}
	return info.Attempt, nil
}

// FanOut squares 1..n in parallel and sums the results.
func FanOut(ctx workflow.Context, n int) (int, error) {
	fs := make([]workflow.Future, n)
	for i := range fs {
		fs[i] = workflow.ExecuteActivity(ctx, "Square", i+1)
	}
	sum := 0
	for _, f := range fs {
		var v int
		if err := f.Get(ctx, &v); err != nil {
			return 0, err
		}
		sum += v
	}
	return sum, nil
}

func Square(_ context.Context, x int) (int, error) { return x * x, nil }

// Reminder waits an hour on a durable timer, then greets name. It shows
// cancellation (ADR-0029): `tenacity cancel ID` wakes the wait with
// workflow.ErrCanceled, the workflow records a note on a context that ignores
// the request, and the run closes as CANCELED. `tenacity terminate ID` closes
// it at once instead, without running this code.
func Reminder(ctx workflow.Context, name string) (string, error) {
	err := workflow.Sleep(ctx, time.Hour)
	if errors.Is(err, workflow.ErrCanceled) {
		clean := workflow.WithoutCancel(ctx)
		var note string
		if err := workflow.ExecuteActivity(clean, "Greet", name+" (reminder canceled: "+workflow.CancelReason(ctx)+")").Get(clean, &note); err != nil {
			return "", err
		}
		workflow.Log(ctx, "reminder canceled", "note", note)
		return "", err
	}
	if err != nil {
		return "", err
	}
	var g string
	err = workflow.ExecuteActivity(ctx, "Greet", name).Get(ctx, &g)
	return g, err
}

// GreetAll runs a Greeting child workflow per name, all at once, and
// collects their results in order (ADR-0030). Each child is a workflow of
// its own: it has its own history and ID ("<parent>-child<n>-..."), and
// can live on another shard.
func GreetAll(ctx workflow.Context, names []string) ([]string, error) {
	futures := make([]workflow.Future, len(names))
	for i, n := range names {
		futures[i] = workflow.ExecuteChildWorkflow(ctx, "Greeting", n)
	}
	out := make([]string, len(names))
	for i, f := range futures {
		if err := f.Get(ctx, &out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Countdown counts down from n, one second per step, continuing as a new
// run every 3 steps so its history stays short however long it runs
// (ADR-0030). The last run returns "liftoff".
func Countdown(ctx workflow.Context, n int) (string, error) {
	for i := 0; i < 3; i++ {
		if n <= 0 {
			return "liftoff", nil
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		n--
	}
	return "", workflow.NewContinueAsNewError(ctx, n)
}
