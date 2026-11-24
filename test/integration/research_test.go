package integration

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/examples/research"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/tracing"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

type countingModel struct{ n atomic.Int64 }

func (c *countingModel) Complete(ctx context.Context, req agent.LLMRequest) (agent.LLMResponse, error) {
	c.n.Add(1)
	return research.FakeModel{}.Complete(ctx, req)
}

// approveAll answers every pending approval of a run until it closes.
func approveAll(t *testing.T, e *env, id string, approve func(agent.PendingApproval) bool) api.RunInfo {
	t.Helper()
	answered := map[string]bool{}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		info, err := e.c.Describe(e.ctx, id)
		if err == nil && info.Status != api.StatusRunning {
			return info
		}
		h, _ := e.c.History(e.ctx, id)
		for _, p := range agent.PendingApprovals(h.Events, time.Now()) {
			if answered[p.ID] {
				continue
			}
			answered[p.ID] = true
			d := agent.Decision{Approved: approve(p), By: "tester"}
			if err := e.c.SignalWorkflow(e.ctx, id, agent.ApprovalSignalPrefix+p.ID, d); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("%s did not close", id)
	return api.RunInfo{}
}

func TestResearchAgentOffline(t *testing.T) {
	out := t.TempDir()
	model := &countingModel{}
	e := setup(t, func(w *worker.Worker) {
		agent.RegisterLLM(w, model)
		agent.RegisterApproval(w, nil)
		research.Register(w, research.FakeTools(out))
	})
	fast := agent.CallOptions{InitialBackoff: 10 * time.Millisecond}

	// Happy path: plan, 3 parallel investigations (search, read, answer),
	// synthesis, approval, publish.
	if _, err := e.c.StartWorkflow(e.ctx, "r-1", research.WorkflowName, "default",
		research.Input{Question: "durable execution", Model: "fake", Call: fast}); err != nil {
		t.Fatal(err)
	}
	res := decode[research.Output](t, approveAll(t, e, "r-1", func(agent.PendingApproval) bool { return true }))
	if len(res.Findings) != 3 || res.LLMCalls != 11 || model.n.Load() != 11 {
		t.Fatalf("findings=%d llm_calls=%d provider=%d", len(res.Findings), res.LLMCalls, model.n.Load())
	}
	for _, f := range res.Findings {
		if f.Answer == "" || len(f.Sources) != 1 || f.ToolCalls != 2 {
			t.Fatalf("finding %+v", f)
		}
	}
	if res.Decision != "approved by tester" || res.Published != filepath.Join(out, "r-1.md") {
		t.Fatalf("decision=%q published=%q", res.Decision, res.Published)
	}
	body, err := os.ReadFile(res.Published)
	if err != nil || !strings.Contains(string(body), "## Findings") {
		t.Fatalf("report file: %v\n%s", err, body)
	}

	// Tight budget: runs out mid-investigation, a human tops it up once, and
	// the run completes; rejecting publication writes nothing.
	model.n.Store(0)
	if _, err := e.c.StartWorkflow(e.ctx, "r-2", research.WorkflowName, "default",
		research.Input{Question: "durable execution", Model: "fake", Call: fast, Limits: agent.Limits{Tokens: 4000}}); err != nil {
		t.Fatal(err)
	}
	var asked []string
	res = decode[research.Output](t, approveAll(t, e, "r-2", func(p agent.PendingApproval) bool {
		asked = append(asked, p.ID)
		return p.ID != "publish"
	}))
	if len(asked) != 2 || asked[0] != "budget-1" || res.Limits.Tokens != 8000 || res.Decision != "rejected by tester" || res.Published != "" {
		t.Fatalf("asked=%v limits=%+v decision=%q published=%q", asked, res.Limits, res.Decision, res.Published)
	}
	if res.Spent.Tokens > res.Limits.Tokens {
		t.Fatalf("spent %d over limit %d", res.Spent.Tokens, res.Limits.Tokens)
	}
	t.Logf("tight budget: %d LLM calls, spent %d of %d tokens, ledger %d entries", res.LLMCalls, res.Spent.Tokens, res.Limits.Tokens, len(res.Ledger))
}

func TestResearchTrace(t *testing.T) {
	e := setup(t, func(w *worker.Worker) {
		agent.RegisterLLM(w, research.FakeModel{})
		agent.RegisterApproval(w, nil)
		research.Register(w, research.FakeTools(t.TempDir()))
	})
	if _, err := e.c.StartWorkflow(e.ctx, "rt-1", research.WorkflowName, "default", research.Input{Question: "q", Model: "fake"}); err != nil {
		t.Fatal(err)
	}
	approveAll(t, e, "rt-1", func(agent.PendingApproval) bool { return true })
	h, err := e.c.History(e.ctx, "rt-1")
	if err != nil {
		t.Fatal(err)
	}
	tr, err := tracing.FromHistory(tracing.Info{WorkflowID: "rt-1", RunID: h.RunID}, h.Events, time.Now(), agent.TraceEnricher)
	if err != nil {
		t.Fatal(err)
	}
	var chats int
	var in int64
	for _, s := range tr.Spans {
		if s.Name == "chat fake" && s.Kind == 3 {
			chats++
			for _, a := range s.Attrs {
				if a.Key == "gen_ai.usage.input_tokens" {
					in += a.Value.(int64)
				}
			}
		}
	}
	appr := tr.Find("approval/publish")
	if chats != 11 || in == 0 || appr == nil {
		t.Fatalf("chats=%d input_tokens=%d approval=%v", chats, in, appr)
	}
	var b strings.Builder
	tracing.Tree(&b, tr)
	if !strings.Contains(b.String(), "approval publish") || !strings.Contains(b.String(), "approved by tester") {
		t.Fatalf("tree:\n%s", b.String())
	}
}
