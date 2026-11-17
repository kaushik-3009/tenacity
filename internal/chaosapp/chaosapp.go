// Package chaosapp is the agent-shaped workflow used by the chaos harness:
// a fake LLM "plan" step, parallel tool calls, then two side effects
// (send email, charge card) against the mock effector.
package chaosapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"net/http"
	"time"

	"tenacity/api"
	"tenacity/internal/effector"
	"tenacity/sdk/activity"
	"tenacity/sdk/worker"
	"tenacity/sdk/workflow"
)

// TaskQueue used by the chaos harness.
const TaskQueue = "chaos"

// WorkflowType of the agent workflow.
const WorkflowType = "ChaosAgent"

// Input configures timeouts so the harness controls failure detection.
type Input struct {
	HeartbeatTimeout    time.Duration `json:"heartbeat_timeout"`
	StartToCloseTimeout time.Duration `json:"start_to_close_timeout"`
	RetryInitial        time.Duration `json:"retry_initial"`
	RetryMax            time.Duration `json:"retry_max"`
}

// Result is what the workflow returns.
type Result struct {
	Tools         int    `json:"tools"`
	EmailReceipt  string `json:"email_receipt"`
	ChargeReceipt string `json:"charge_receipt"`
}

// Plan is the fake LLM output.
type Plan struct {
	Tools int `json:"tools"`
}

// EffectInput is sent to side-effecting activities.
type EffectInput struct {
	LogicalID string `json:"logical_id"`
	Body      string `json:"body"`
}

// LogicalEffects returns the logical side effects a completed workflow must
// have applied exactly once.
func LogicalEffects(workflowID string) []string {
	return []string{workflowID + "/email", workflowID + "/charge"}
}

// Agent is the workflow.
func Agent(ctx workflow.Context, in Input) (Result, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: in.StartToCloseTimeout,
		HeartbeatTimeout:    in.HeartbeatTimeout,
		RetryPolicy: &api.RetryPolicy{
			InitialInterval: in.RetryInitial, BackoffCoefficient: 2,
			MaximumInterval: in.RetryMax, MaximumAttempts: -1, // never give up: losing work is the failure we test for
		},
	})
	id := workflow.GetInfo(ctx).WorkflowID
	var plan Plan
	if err := workflow.ExecuteActivity(ctx, "Plan", id).Get(ctx, &plan); err != nil {
		return Result{}, err
	}
	fs := make([]workflow.Future, plan.Tools)
	for i := range fs {
		fs[i] = workflow.ExecuteActivity(ctx, "Tool", i)
	}
	for _, f := range fs {
		if err := f.Get(ctx, nil); err != nil {
			return Result{}, err
		}
	}
	res := Result{Tools: plan.Tools}
	effects := LogicalEffects(id)
	if err := workflow.ExecuteActivity(ctx, "SendEmail", EffectInput{LogicalID: effects[0], Body: "report for " + id}).Get(ctx, &res.EmailReceipt); err != nil {
		return Result{}, err
	}
	if err := workflow.ExecuteActivity(ctx, "Charge", EffectInput{LogicalID: effects[1], Body: "$0.42"}).Get(ctx, &res.ChargeReceipt); err != nil {
		return Result{}, err
	}
	return res, nil
}

func sleepRand(ctx context.Context, lo, hi time.Duration) error {
	d := lo + time.Duration(rand.Int64N(int64(hi-lo)+1))
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Register adds the workflow and activities to w. effectorURL may be empty
// when only replay is needed.
func Register(w *worker.Worker, effectorURL string) {
	worker.RegisterWorkflow(w, WorkflowType, Agent)
	worker.RegisterActivity(w, "Plan", func(ctx context.Context, workflowID string) (Plan, error) {
		if err := sleepRand(ctx, 5*time.Millisecond, 40*time.Millisecond); err != nil {
			return Plan{}, err
		}
		h := fnv.New32a()
		h.Write([]byte(workflowID))
		return Plan{Tools: 2 + int(h.Sum32()%3)}, nil
	})
	worker.RegisterActivity(w, "Tool", func(ctx context.Context, i int) (string, error) {
		if err := sleepRand(ctx, 10*time.Millisecond, 80*time.Millisecond); err != nil {
			return "", err
		}
		return fmt.Sprintf("tool-%d-ok", i), nil
	})
	hc := &http.Client{Timeout: 5 * time.Second}
	effect := func(ctx context.Context, in EffectInput) (string, error) {
		body, _ := json.Marshal(effector.Request{
			Key:       activity.GetInfo(ctx).IdempotencyKey, // stable across attempts (ADR-0003)
			LogicalID: in.LogicalID,
			Payload:   json.RawMessage(fmt.Sprintf("%q", in.Body)),
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, effectorURL+"/apply", bytes.NewReader(body))
		if err != nil {
			return "", err
		}
		resp, err := hc.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("effector: http %d", resp.StatusCode)
		}
		var out effector.Response
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return "", err
		}
		// Widen the window between "effect applied" and "result recorded"
		// (failure mode F3) so random kills land in it.
		if err := sleepRand(ctx, 0, 30*time.Millisecond); err != nil {
			return "", err
		}
		return out.Receipt, nil
	}
	worker.RegisterActivity(w, "SendEmail", effect)
	worker.RegisterActivity(w, "Charge", effect)
}
