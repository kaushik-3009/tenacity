package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/debugger"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// agentWF: one LLM call, a log line, an approval, done.
func agentWF(ctx workflow.Context, q string) (string, error) {
	b := agent.NewBudget(agent.Limits{Tokens: 10_000}, nil)
	resp, err := agent.CallLLM(ctx, b, agent.LLMRequest{Model: "m", Messages: []agent.Message{{Role: "user", Content: q}}, MaxTokens: 50}, agent.CallOptions{})
	if err != nil {
		return "", err
	}
	workflow.Log(ctx, "drafted", "tokens", b.Spent().Tokens)
	d, err := agent.RequestApproval(ctx, agent.ApprovalRequest{ID: "publish", Summary: resp.Text}, time.Hour)
	if err != nil || !d.Approved {
		return "rejected", err
	}
	return resp.Text, nil
}

// agentWFv2 is a later version that inserts a step: old runs diverge.
func agentWFv2(ctx workflow.Context, q string) (string, error) {
	if err := workflow.Sleep(ctx, time.Second); err != nil {
		return "", err
	}
	return agentWF(ctx, q)
}

func TestReplayDebugger(t *testing.T) {
	var calls atomic.Int64
	register := func(w *worker.Worker) {
		agent.RegisterLLM(w, providerFunc(func(context.Context, agent.LLMRequest) (agent.LLMResponse, error) {
			calls.Add(1)
			return agent.LLMResponse{Text: "draft", StopReason: "end_turn", Usage: agent.Usage{InputTokens: 7, OutputTokens: 3}}, nil
		}))
		agent.RegisterApproval(w, nil)
		worker.RegisterWorkflow(w, "Agent", agentWF)
	}
	e := setup(t, register)
	if _, err := e.c.StartWorkflow(e.ctx, "dbg-1", "Agent", "default", "q"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		h, _ := e.c.History(e.ctx, "dbg-1")
		return len(agent.PendingApprovals(h.Events, time.Now())) == 1
	})

	run := func(reg func(*worker.Worker), args ...string) (string, error) {
		var out bytes.Buffer
		err := debugger.Main(append(args, "-server", e.url), reg, agent.Annotate, &out)
		return out.String(), err
	}

	// Open run, same code: matches, and shows what the next task would do.
	out, err := run(register, "dbg-1")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	t.Logf("open-run timeline:\n%s", out)
	for _, want := range []string{
		"schedule activity seq=1 agent.llm",
		"[llm: 7 in + 3 out tokens, stop=end_turn, 0 tool call(s)]",
		"log      drafted tokens=10",
		"schedule activity seq=2 agent.approval.requested",
		"start timer seq=3 1h0m0s",
		"outcome: code matches history",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("timeline lacks %q:\n%s", want, out)
		}
	}

	// Finish the run, then replay from a saved history file.
	if err := e.c.SignalWorkflow(e.ctx, "dbg-1", agent.ApprovalSignalPrefix+"publish", agent.Decision{Approved: true, By: "ada"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(e.ctx, 10*time.Second)
	defer cancel()
	if _, err := e.c.WaitForClose(ctx, "dbg-1", 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	h, err := e.c.History(e.ctx, "dbg-1")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(h)
	file := filepath.Join(t.TempDir(), "h.json")
	if err := os.WriteFile(file, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = run(register, "-file", file)
	if err != nil || !strings.Contains(out, `[approval publish: approved by "ada"]`) || !strings.Contains(out, "run closed") {
		t.Fatalf("file replay: %v\n%s", err, out)
	}

	// New code that changed the order of steps: the debugger pinpoints it,
	// and -check fails as a deploy gate.
	v2 := func(w *worker.Worker) { worker.RegisterWorkflow(w, "Agent", agentWFv2) }
	out, err = run(v2, "dbg-1")
	if !errors.Is(err, debugger.ErrDiverged) || !strings.Contains(out, "DIVERGES at workflow task 1") {
		t.Fatalf("v2: %v\n%s", err, out)
	}
	out, err = run(v2, "-check")
	if !errors.Is(err, debugger.ErrDiverged) || !strings.Contains(out, "1 runs replayed, 1 diverged") {
		t.Fatalf("check v2: %v\n%s", err, out)
	}
	if out, err = run(register, "-check"); err != nil {
		t.Fatalf("check v1: %v\n%s", err, out)
	}
	// Replaying never re-runs activities.
	if calls.Load() != 1 {
		t.Fatalf("provider called %d times", calls.Load())
	}
}
