package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/agent/mcp"
	"github.com/kaushik-3009/tenacity/sdk/agent/mcp/mcptest"
	"github.com/kaushik-3009/tenacity/sdk/debugger"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

var calcTools = []agent.Tool{
	{Spec: agent.ToolSpec{Name: "add", Description: "add two numbers", InputSchema: json.RawMessage(`{"type":"object","properties":{"a":{"type":"number"},"b":{"type":"number"}}}`)}},
	{Spec: agent.ToolSpec{Name: "flaky", InputSchema: json.RawMessage(`{"type":"object"}`)}},
	{Spec: agent.ToolSpec{Name: "pay", InputSchema: json.RawMessage(`{"type":"object"}`)}, RequireApproval: true},
}

func calcWF(ctx workflow.Context, q string) (agent.LoopResult, error) {
	b := agent.NewBudget(agent.Limits{Tokens: 100_000}, nil)
	return agent.RunTools(ctx, b, agent.LLMRequest{Model: "m", MaxTokens: 100, Messages: []agent.Message{{Role: "user", Content: q}}},
		calcTools, agent.LoopOptions{Tool: workflow.ActivityOptions{StartToCloseTimeout: 5 * time.Second,
			RetryPolicy: &api.RetryPolicy{MaximumAttempts: 3, InitialInterval: 10 * time.Millisecond}}})
}

// TestToolLoop drives RunTools through a real server with a scripted model:
// turn 1 asks for four tools at once (one flaky, one unknown, one that
// needs approval); turn 2 sees every result in order and answers.
func TestToolLoop(t *testing.T) {
	var mu sync.Mutex
	var seen [][]agent.ToolResult
	var modelCalls, addRuns, flakyRuns, payRuns atomic.Int64
	model := providerFunc(func(_ context.Context, req agent.LLMRequest) (agent.LLMResponse, error) {
		modelCalls.Add(1)
		if len(req.Tools) != 3 {
			return agent.LLMResponse{}, fmt.Errorf("model got %d tools", len(req.Tools))
		}
		last := req.Messages[len(req.Messages)-1]
		if len(last.ToolResults) == 0 {
			return agent.LLMResponse{StopReason: "tool_use", Usage: agent.Usage{InputTokens: 10, OutputTokens: 5},
				ToolCalls: []agent.ToolCall{
					{ID: "c1", Name: "add", Input: json.RawMessage(`{"a":2,"b":3}`)},
					{ID: "c2", Name: "flaky", Input: json.RawMessage(`{}`)},
					{ID: "c3", Name: "nope", Input: json.RawMessage(`{}`)},
					{ID: "c4", Name: "pay", Input: json.RawMessage(`{"amount":5}`)},
				}}, nil
		}
		mu.Lock()
		seen = append(seen, last.ToolResults)
		mu.Unlock()
		return agent.LLMResponse{Text: "2+3=5", StopReason: "end_turn", Usage: agent.Usage{InputTokens: 30, OutputTokens: 4}}, nil
	})
	register := func(w *worker.Worker) {
		agent.RegisterLLM(w, model)
		agent.RegisterApproval(w, nil)
		agent.RegisterTool(w, "add", func(_ context.Context, in struct{ A, B float64 }) (string, error) {
			addRuns.Add(1)
			return fmt.Sprint(in.A + in.B), nil
		})
		agent.RegisterTool(w, "flaky", func(context.Context, struct{}) (string, error) {
			if flakyRuns.Add(1) == 1 {
				return "", errors.New("transient")
			}
			return "ok on retry", nil
		})
		agent.RegisterTool(w, "pay", func(context.Context, json.RawMessage) (string, error) {
			payRuns.Add(1)
			return "paid", nil
		})
		worker.RegisterWorkflow(w, "Calc", calcWF)
	}
	e := setup(t, register)
	if _, err := e.c.StartWorkflow(e.ctx, "calc-1", "Calc", "default", "2+3?"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		h, _ := e.c.History(e.ctx, "calc-1")
		return len(agent.PendingApprovals(h.Events, time.Now())) == 1
	})
	if payRuns.Load() != 0 {
		t.Fatal("pay ran before approval")
	}
	if err := e.c.SignalWorkflow(e.ctx, "calc-1", agent.ApprovalSignalPrefix+"tool-c4", agent.Decision{Approved: false, By: "ada", Note: "too much"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(e.ctx, 20*time.Second)
	defer cancel()
	info, err := e.c.WaitForClose(ctx, "calc-1", 20*time.Millisecond)
	if err != nil || info.Status != api.StatusCompleted {
		t.Fatalf("%v %+v", err, info)
	}
	var res agent.LoopResult
	if err := json.Unmarshal(info.Result, &res); err != nil {
		t.Fatal(err)
	}
	if res.Response.Text != "2+3=5" || res.Turns != 2 || res.ToolCalls != 4 || res.Usage != (agent.Usage{InputTokens: 40, OutputTokens: 9}) || len(res.Messages) != 4 {
		t.Fatalf("result = %+v", res)
	}
	if len(seen) != 1 {
		t.Fatalf("model saw results %d times", len(seen))
	}
	got := seen[0]
	want := []agent.ToolResult{
		{CallID: "c1", Content: "5"},
		{CallID: "c2", Content: "ok on retry"},
		{CallID: "c3", Content: `unknown tool "nope"`, IsError: true},
		{CallID: "c4", Content: "a human did not allow this call (rejected: too much)", IsError: true},
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("result %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if modelCalls.Load() != 2 || addRuns.Load() != 1 || flakyRuns.Load() != 2 || payRuns.Load() != 0 {
		t.Fatalf("runs: model %d add %d flaky %d pay %d", modelCalls.Load(), addRuns.Load(), flakyRuns.Load(), payRuns.Load())
	}

	// The recorded history replays against the same code (deploy gate).
	var out strings.Builder
	if err := debugger.Main([]string{"-check", "-server", e.url}, register, nil, &out); err != nil {
		t.Fatalf("replay check: %v\n%s", err, out.String())
	}
}

// TestMCPToolsInLoop: a workflow lists an MCP server's tools (a recorded
// step) and the model calls one through RunTools.
func TestMCPToolsInLoop(t *testing.T) {
	fake := &mcptest.Server{}
	srv := httptest.NewServer(fake.Handler())
	defer srv.Close()
	files := &mcp.Server{Name: "fake", URL: srv.URL, Prefix: "fake_"}
	defer files.Close()

	var sawTools atomic.Int64
	model := providerFunc(func(_ context.Context, req agent.LLMRequest) (agent.LLMResponse, error) {
		sawTools.Store(int64(len(req.Tools)))
		last := req.Messages[len(req.Messages)-1]
		if len(last.ToolResults) == 0 {
			return agent.LLMResponse{StopReason: "tool_use", ToolCalls: []agent.ToolCall{
				{ID: "m1", Name: "fake_echo", Input: json.RawMessage(`{"text":"from the model"}`)},
				{ID: "m2", Name: "fake_fail", Input: json.RawMessage(`{}`)}}}, nil
		}
		r := last.ToolResults
		return agent.LLMResponse{StopReason: "end_turn", Text: fmt.Sprintf("%s|%v|%s|%v", r[0].Content, r[0].IsError, r[1].Content, r[1].IsError)}, nil
	})
	wf := func(ctx workflow.Context, q string) (string, error) {
		tools, err := mcp.Tools(ctx, "fake")
		if err != nil {
			return "", err
		}
		res, err := agent.RunTools(ctx, nil, agent.LLMRequest{Model: "m", MaxTokens: 100, Messages: []agent.Message{{Role: "user", Content: q}}}, tools, agent.LoopOptions{})
		return res.Response.Text, err
	}
	register := func(w *worker.Worker) {
		agent.RegisterLLM(w, model)
		mcp.Register(w, files)
		worker.RegisterWorkflow(w, "MCPAgent", wf)
	}
	e := setup(t, register)
	info := e.run(t, "mcp-1", "MCPAgent", "go")
	if info.Status != api.StatusCompleted || string(info.Result) != `"from the model\nattached|false|it broke|true"` {
		t.Fatalf("info = %+v", info)
	}
	if sawTools.Load() != 3 || fake.Calls.Load() != 2 {
		t.Fatalf("model saw %d tools; server got %d calls", sawTools.Load(), fake.Calls.Load())
	}
	keys := fake.IdempotencyKeys()
	if len(keys) != 2 || keys[0] == "" || keys[0] == keys[1] {
		t.Fatalf("idempotency keys = %q", keys)
	}
	// The tool list is in history, so replay does not contact the server.
	h, _ := e.c.History(e.ctx, "mcp-1")
	listed := false
	for _, ev := range h.Events {
		listed = listed || (ev.Type == api.EventActivityCompleted && ev.ActivityName == mcp.ListActivity("fake"))
	}
	if !listed {
		t.Fatal("tool list not recorded")
	}
	srv.Close()
	var out strings.Builder
	if err := debugger.Main([]string{"mcp-1", "-server", e.url}, register, nil, &out); err != nil {
		t.Fatalf("replay with the MCP server down: %v\n%s", err, out.String())
	}
}
