package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// ActivityLLM is the activity name CallLLM schedules.
const ActivityLLM = "agent.llm"

// FailureNotBilled marks an LLM failure the provider did not charge for
// (rate limited, overloaded, rejected before generation). The reservation
// is released instead of kept.
const FailureNotBilled = "agent.NotBilled"

// IdempotencyHeader carries the activity's idempotency key on provider
// requests. Providers ignore it; test servers use it to count calls.
const IdempotencyHeader = "X-Tenacity-Idempotency-Key"

// ToolSpec describes a tool the model may call.
type ToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// ToolCall is a model's request to run a tool.
type ToolCall struct {
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

// ToolResult answers a ToolCall.
type ToolResult struct {
	CallID  string `json:"call_id"`
	Content string `json:"content"`
	IsError bool   `json:"is_error,omitempty"`
}

// Message is one turn of the conversation. Assistant turns may carry tool
// calls; user turns may carry their results.
type Message struct {
	Role        string       `json:"role"` // "user" or "assistant"
	Content     string       `json:"content,omitempty"`
	ToolCalls   []ToolCall   `json:"tool_calls,omitempty"`
	ToolResults []ToolResult `json:"tool_results,omitempty"`
	// Native is the provider's own form of an assistant turn, sent back
	// unchanged by a provider that recognizes it (thinking blocks must be
	// returned as they came). Others use Content and ToolCalls.
	Native *Native `json:"native,omitempty"`
}

// Native is opaque, provider-specific content of an assistant turn.
type Native struct {
	Provider string          `json:"provider"`
	Content  json.RawMessage `json:"content"`
}

// LLMRequest is the provider-neutral input of one model call.
type LLMRequest struct {
	Model     string     `json:"model"`
	System    string     `json:"system,omitempty"`
	Messages  []Message  `json:"messages"`
	MaxTokens int        `json:"max_tokens"`
	Tools     []ToolSpec `json:"tools,omitempty"`
}

// LLMResponse is the provider-neutral output of one model call.
type LLMResponse struct {
	Text       string     `json:"text,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	StopReason string     `json:"stop_reason,omitempty"`
	Usage      Usage      `json:"usage"`
	// Model is the model that answered (a router may pick a fallback).
	Model string `json:"model,omitempty"`
	// Native is the provider's form of this turn (see Message.Native).
	Native *Native `json:"native,omitempty"`
}

// Message returns the response as the assistant turn to append to the
// conversation before the tool results.
func (r LLMResponse) Message() Message {
	return Message{Role: "assistant", Content: r.Text, ToolCalls: r.ToolCalls, Native: r.Native}
}

// Per-request and per-message overhead added to the byte count when
// estimating input tokens (role markers, tool framing).
const (
	requestOverheadTokens = 64
	messageOverheadTokens = 16
)

// EstimateInputTokens is an upper bound on the input tokens of req: one
// token per byte of text plus fixed overheads. Byte-level BPE tokenizers
// never produce more tokens than bytes of text, so this over-estimates
// (about 4x for English) and never under-estimates (ADR-0017).
func EstimateInputTokens(req LLMRequest) int64 {
	n := int64(requestOverheadTokens + len(req.System))
	for _, t := range req.Tools {
		n += int64(len(t.Name) + len(t.Description) + len(t.InputSchema) + messageOverheadTokens)
	}
	for _, m := range req.Messages {
		n += int64(messageOverheadTokens + len(m.Content))
		if m.Native != nil {
			n += int64(len(m.Native.Content))
		}
		for _, c := range m.ToolCalls {
			n += int64(messageOverheadTokens + len(c.ID) + len(c.Name) + len(c.Input))
		}
		for _, r := range m.ToolResults {
			n += int64(messageOverheadTokens + len(r.CallID) + len(r.Content))
		}
	}
	return n
}

// CallOptions configure CallLLM. Zero values take the defaults.
type CallOptions struct {
	MaxAttempts      int           // default 3; each attempt is reserved separately
	Timeout          time.Duration // per attempt, default 2m
	HeartbeatTimeout time.Duration // 0 = none
	InitialBackoff   time.Duration // default 1s, doubled per attempt, max 1m
	// Ref names the call in the budget ledger; default "llm#<n>".
	Ref string
}

// CallLLM runs one model call as an activity, charged to b (nil = no
// budget). Each attempt is a separate activity with a single server-side
// attempt, so every call the provider may have billed is recorded and
// reserved (ADR-0017 decision 4). It returns *BudgetExceededError, without
// calling the provider, when the next attempt does not fit.
func CallLLM(ctx workflow.Context, b *Budget, req LLMRequest, opts CallOptions) (LLMResponse, error) {
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 3
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 2 * time.Minute
	}
	if opts.InitialBackoff <= 0 {
		opts.InitialBackoff = time.Second
	}
	if req.MaxTokens <= 0 {
		return LLMResponse{}, fmt.Errorf("agent: MaxTokens must be > 0 (it bounds the reservation)")
	}
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: opts.Timeout,
		HeartbeatTimeout:    opts.HeartbeatTimeout,
		RetryPolicy:         &api.RetryPolicy{MaximumAttempts: 1},
	})
	ref := opts.Ref
	if ref == "" && b != nil {
		ref = fmt.Sprintf("llm#%d", b.nextID+1)
	}
	estimate := Usage{InputTokens: EstimateInputTokens(req), OutputTokens: int64(req.MaxTokens)}
	backoff := opts.InitialBackoff
	var lastErr error
	for attempt := 1; attempt <= opts.MaxAttempts; attempt++ {
		var r *Reservation
		if b != nil {
			need, err := b.Cost(req.Model, estimate)
			if err != nil {
				return LLMResponse{}, err
			}
			if r, err = b.Reserve(ref, need); err != nil {
				return LLMResponse{}, err
			}
		}
		var resp LLMResponse
		err := workflow.ExecuteActivity(actx, ActivityLLM, req).Get(ctx, &resp)
		if err == nil {
			if r != nil {
				actual, cErr := b.Cost(req.Model, resp.Usage)
				if cErr != nil {
					r.Keep()
					return resp, cErr
				}
				u := resp.Usage
				r.Settle(actual, &u)
			}
			return resp, nil
		}
		lastErr = err
		var ae *workflow.ActivityError
		isAct := errors.As(err, &ae)
		if r != nil {
			if isAct && ae.Failure.Type == FailureNotBilled {
				r.Release()
			} else {
				r.Keep()
			}
		}
		if !isAct || ae.Failure.NonRetryable || attempt == opts.MaxAttempts {
			break
		}
		if err := workflow.Sleep(ctx, backoff); err != nil {
			return LLMResponse{}, err
		}
		backoff = min(2*backoff, time.Minute)
	}
	return LLMResponse{}, lastErr
}

// Provider calls a model. Implementations return NotBilled(err) for
// failures the provider did not charge for, and
// activity.NewNonRetryableError for requests that can never succeed.
type Provider interface {
	Complete(ctx context.Context, req LLMRequest) (LLMResponse, error)
}

// NotBilled marks err as a failure the provider did not charge for.
func NotBilled(err error) error {
	return &activity.Error{Message: err.Error(), Type: FailureNotBilled, Cause: err}
}

// NotBilledPermanent marks err as not billed and not worth retrying (bad
// request, authentication, unknown model).
func NotBilledPermanent(err error) error {
	return &activity.Error{Message: err.Error(), Type: FailureNotBilled, NonRetryable: true, Cause: err}
}

// RegisterLLM registers the activity that CallLLM schedules.
func RegisterLLM(w *worker.Worker, p Provider) {
	worker.RegisterActivity(w, ActivityLLM, p.Complete)
}
