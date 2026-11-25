package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// Tool is a tool the model may call. Each call runs as an activity, so a
// tool call is recorded, retried and never repeated after it completed
// (ADR-0028).
type Tool struct {
	Spec ToolSpec `json:"spec"`
	// Activity runs the tool; default ToolActivity(Spec.Name). It receives
	// the model's input as is, or a ToolInvocation when Invocation is set,
	// and returns a ToolOutput.
	Activity   string `json:"activity,omitempty"`
	Invocation bool   `json:"invocation,omitempty"`
	// RequireApproval asks a human (RequestApproval) before each call. A
	// rejected or timed-out call is answered to the model as an error.
	RequireApproval bool `json:"require_approval,omitempty"`
}

// ToolInvocation is the input of a tool activity shared by several tools
// (an MCP server's tools, for example).
type ToolInvocation struct {
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

// ToolOutput is what a tool activity returns. IsError results are sent to
// the model as errors; the loop goes on.
type ToolOutput struct {
	Content string `json:"content"`
	IsError bool   `json:"is_error,omitempty"`
}

// ToolActivity is the activity name RegisterTool uses for a tool.
func ToolActivity(name string) string { return "agent.tool/" + name }

// RegisterTool registers fn as the activity for tool name. In is decoded
// from the model's input; a decode error is returned to the model as a
// tool error rather than failing the activity.
func RegisterTool[In any](w *worker.Worker, name string, fn func(ctx context.Context, in In) (string, error)) {
	worker.RegisterActivity(w, ToolActivity(name), func(ctx context.Context, raw json.RawMessage) (ToolOutput, error) {
		var in In
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &in); err != nil {
				return ToolOutput{Content: "invalid input: " + err.Error(), IsError: true}, nil
			}
		}
		out, err := fn(ctx, in)
		if err != nil {
			return ToolOutput{}, err
		}
		return ToolOutput{Content: out}, nil
	})
}

// LoopOptions configure RunTools. Zero values take the defaults.
type LoopOptions struct {
	MaxTurns int         // model calls; default 10
	Call     CallOptions // for each model call
	// Tool is the activity options of tool calls; default a 2 minute
	// timeout and 3 attempts.
	Tool workflow.ActivityOptions
	// ApprovalTimeout bounds the wait for a human on RequireApproval tools;
	// default 24h.
	ApprovalTimeout time.Duration
}

// LoopResult is the outcome of RunTools.
type LoopResult struct {
	// Response is the last model response; its StopReason says why the
	// loop ended (end_turn, max_tokens, refusal, ...).
	Response LLMResponse `json:"response"`
	// Messages is the whole conversation, including the last response.
	Messages  []Message `json:"messages"`
	Turns     int       `json:"turns"`
	ToolCalls int       `json:"tool_calls"`
	Usage     Usage     `json:"usage"`
}

// ErrMaxTurns is returned (with the result so far) when the model still
// asks for tools after MaxTurns model calls.
var ErrMaxTurns = errors.New("agent: tool loop reached MaxTurns")

// stopReasonsNotRunning are stop reasons whose tool calls must not run:
// the input may be cut off, or the attempt was declined.
var stopReasonsNotRunning = map[string]bool{"max_tokens": true, "length": true, "refusal": true}

// RunTools runs a tool-calling loop as workflow steps: call the model; run
// the tools it asks for (all calls of one turn concurrently, each as an
// activity); send the results back; repeat until it answers without tool
// calls. Every model call is charged to b like CallLLM. A crash anywhere
// resumes the loop where it stopped: finished model and tool calls are
// replayed from history, not run again.
func RunTools(ctx workflow.Context, b *Budget, req LLMRequest, tools []Tool, opts LoopOptions) (LoopResult, error) {
	if opts.MaxTurns <= 0 {
		opts.MaxTurns = 10
	}
	if opts.Tool.StartToCloseTimeout <= 0 {
		opts.Tool.StartToCloseTimeout = 2 * time.Minute
	}
	if opts.Tool.RetryPolicy == nil {
		opts.Tool.RetryPolicy = &api.RetryPolicy{MaximumAttempts: 3}
	}
	if opts.ApprovalTimeout <= 0 {
		opts.ApprovalTimeout = 24 * time.Hour
	}
	byName := map[string]Tool{}
	for _, t := range tools {
		if _, dup := byName[t.Spec.Name]; dup {
			return LoopResult{}, fmt.Errorf("agent: tool %q listed twice", t.Spec.Name)
		}
		byName[t.Spec.Name] = t
		req.Tools = append(req.Tools, t.Spec)
	}
	tctx := workflow.WithActivityOptions(ctx, opts.Tool)
	res := LoopResult{Messages: append([]Message(nil), req.Messages...)}
	for res.Turns < opts.MaxTurns {
		req.Messages = res.Messages
		resp, err := CallLLM(ctx, b, req, opts.Call)
		if err != nil {
			return res, err
		}
		res.Turns++
		res.Usage.InputTokens += resp.Usage.InputTokens
		res.Usage.OutputTokens += resp.Usage.OutputTokens
		res.Response = resp
		res.Messages = append(res.Messages, resp.Message())
		if len(resp.ToolCalls) == 0 || stopReasonsNotRunning[resp.StopReason] {
			return res, nil
		}
		results, err := runCalls(ctx, tctx, byName, resp.ToolCalls, opts.ApprovalTimeout)
		if err != nil {
			return res, err
		}
		res.ToolCalls += len(resp.ToolCalls)
		res.Messages = append(res.Messages, Message{Role: "user", ToolResults: results})
	}
	return res, ErrMaxTurns
}

// runCalls runs one turn's tool calls. Approvals are asked for first (in
// order), then the approved calls run concurrently; results keep the
// model's order. A tool activity that fails after its retries is reported
// to the model as an error result.
func runCalls(ctx, tctx workflow.Context, byName map[string]Tool, calls []ToolCall, approvalTimeout time.Duration) ([]ToolResult, error) {
	results := make([]ToolResult, len(calls))
	futures := make([]workflow.Future, len(calls))
	for i, c := range calls {
		results[i].CallID = c.ID
		t, ok := byName[c.Name]
		if !ok {
			results[i].Content, results[i].IsError = fmt.Sprintf("unknown tool %q", c.Name), true
			continue
		}
		if t.RequireApproval {
			d, err := RequestApproval(ctx, ApprovalRequest{ID: "tool-" + c.ID,
				Summary: fmt.Sprintf("run tool %s", c.Name), Details: c.Input}, approvalTimeout)
			if err != nil {
				return nil, err
			}
			if !d.Approved {
				why := "rejected"
				if d.TimedOut {
					why = "not approved in time"
				}
				if d.Note != "" {
					why += ": " + d.Note
				}
				results[i].Content, results[i].IsError = "a human did not allow this call ("+why+")", true
				continue
			}
		}
		name := t.Activity
		if name == "" {
			name = ToolActivity(t.Spec.Name)
		}
		var input any = c.Input
		if t.Invocation {
			input = ToolInvocation{Name: c.Name, Input: c.Input}
		}
		futures[i] = workflow.ExecuteActivity(tctx, name, input)
	}
	for i, f := range futures {
		if f == nil {
			continue
		}
		var out ToolOutput
		if err := f.Get(ctx, &out); err != nil {
			var ae *workflow.ActivityError
			if !errors.As(err, &ae) {
				return nil, err // the workflow is being cancelled or failed
			}
			out = ToolOutput{Content: "tool failed: " + ae.Failure.Message, IsError: true}
		}
		results[i].Content, results[i].IsError = out.Content, out.IsError
	}
	return results, nil
}
