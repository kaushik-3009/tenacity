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

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/effector"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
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
	// SleepMax > 0 adds a durable sleep of up to SleepMax (derived from the
	// workflow ID, so deterministic) between tools and effects.
	SleepMax time.Duration `json:"sleep_max,omitempty"`
	// ApprovalTimeout > 0 makes the workflow wait for an "approve" signal
	// (up to this long) before charging; no approval = no charge.
	ApprovalTimeout time.Duration `json:"approval_timeout,omitempty"`
}

// Result is what the workflow returns.
type Result struct {
	Tools         int    `json:"tools"`
	SleptMs       int64  `json:"slept_ms,omitempty"`
	Approved      bool   `json:"approved"`
	ApprovedBy    string `json:"approved_by,omitempty"`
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

// EmailEffect and ChargeEffect name the logical side effects of a workflow.
func EmailEffect(workflowID string) string  { return workflowID + "/email" }
func ChargeEffect(workflowID string) string { return workflowID + "/charge" }

// ApprovalSignal is the signal that authorises the charge.
const ApprovalSignal = "approve"

func fnvMod(s string, n uint32) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32() % n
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
	if in.SleepMax > 0 {
		// Durable timer; may span server restarts.
		d := time.Duration(1+fnvMod(id, uint32(in.SleepMax/time.Millisecond))) * time.Millisecond
		if err := workflow.Sleep(ctx, d); err != nil {
			return Result{}, err
		}
		res.SleptMs = d.Milliseconds()
	}
	if err := workflow.ExecuteActivity(ctx, "SendEmail", EffectInput{LogicalID: EmailEffect(id), Body: "report for " + id}).Get(ctx, &res.EmailReceipt); err != nil {
		return Result{}, err
	}
	res.Approved = true
	if in.ApprovalTimeout > 0 {
		ch := workflow.GetSignalChannel(ctx, ApprovalSignal)
		ok, err := workflow.AwaitWithTimeout(ctx, in.ApprovalTimeout, func() bool { return ch.Len() > 0 })
		if err != nil {
			return Result{}, err
		}
		res.Approved = ok
		if ok {
			if err := ch.Receive(ctx, &res.ApprovedBy); err != nil {
				return Result{}, err
			}
		}
	}
	if res.Approved {
		if err := workflow.ExecuteActivity(ctx, "Charge", EffectInput{LogicalID: ChargeEffect(id), Body: "$0.42"}).Get(ctx, &res.ChargeReceipt); err != nil {
			return Result{}, err
		}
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
