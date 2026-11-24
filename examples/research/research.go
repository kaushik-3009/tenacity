// Package research is the demo agent: a durable research workflow that plans
// sub-questions, investigates them in parallel with Wikipedia tools, writes
// a cited report under a token/dollar budget, and publishes it only after a
// human approves.
//
// Every model call, tool call, approval and timer is in the workflow's
// history, so the run survives worker and server crashes without repeating
// paid calls, and `research-agent replay ID` shows exactly what happened.
package research

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// Workflow and activity names.
const (
	WorkflowName    = "Research"
	ActivitySearch  = "research.wiki_search"
	ActivityRead    = "research.wiki_read"
	ActivityPublish = "research.publish"
)

// Input configures one research run. Zero values take defaults.
type Input struct {
	Question        string                 `json:"question"`
	Model           string                 `json:"model"`
	MaxSubQuestions int                    `json:"max_sub_questions,omitempty"` // default 3
	MaxToolSteps    int                    `json:"max_tool_steps,omitempty"`    // per sub-question, default 4
	Limits          agent.Limits           `json:"limits"`                      // default 150k tokens
	Prices          map[string]agent.Price `json:"prices,omitempty"`            // needed only under a dollar limit
	TopUps          int                    `json:"top_ups,omitempty"`           // human top-ups allowed, default 1
	ApprovalTimeout time.Duration          `json:"approval_timeout,omitempty"`  // default 24h
	// ReasoningTokens is added to every call's MaxTokens for models that
	// think before answering (reasoning counts against max_tokens).
	ReasoningTokens int `json:"reasoning_tokens,omitempty"`
	// Call tunes LLM retries; free models are rate limited, so the default
	// backs off from 5s over 5 attempts.
	Call agent.CallOptions `json:"call"`
}

// Finding is the answer to one sub-question.
type Finding struct {
	SubQuestion string   `json:"sub_question"`
	Answer      string   `json:"answer"`
	Sources     []string `json:"sources"`
	ToolCalls   int      `json:"tool_calls"`
	Err         string   `json:"err,omitempty"`
}

// Output is the workflow result.
type Output struct {
	Report    string        `json:"report"`
	Findings  []Finding     `json:"findings"`
	Published string        `json:"published,omitempty"` // file written after approval
	Decision  string        `json:"decision"`            // approved, rejected, timed out
	Spent     agent.Amount  `json:"spent"`
	Limits    agent.Limits  `json:"limits"`
	LLMCalls  int           `json:"llm_calls"`
	Ledger    []agent.Entry `json:"ledger"`
}

func (in *Input) defaults() {
	if in.MaxSubQuestions <= 0 {
		in.MaxSubQuestions = 3
	}
	if in.MaxToolSteps <= 0 {
		in.MaxToolSteps = 4
	}
	if in.Limits == (agent.Limits{}) {
		in.Limits = agent.Limits{Tokens: 150_000}
	}
	if in.TopUps == 0 {
		in.TopUps = 1
	}
	if in.ApprovalTimeout <= 0 {
		in.ApprovalTimeout = 24 * time.Hour
	}
	if in.Call.MaxAttempts == 0 {
		in.Call.MaxAttempts = 5
	}
	if in.Call.InitialBackoff == 0 {
		in.Call.InitialBackoff = 5 * time.Second
	}
}

var tools = []agent.ToolSpec{
	{Name: "wiki_search", Description: "Search English Wikipedia. Returns up to 5 page titles with snippets.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}`)},
	{Name: "wiki_read", Description: "Read the start of a Wikipedia page (plain text, truncated).",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"title":{"type":"string"}},"required":["title"]}`)},
}

const (
	plannerPrompt = "You are a research planner. Split the user's question into 2 to %d focused sub-questions " +
		"that can each be answered from Wikipedia. Reply with only a JSON array of strings, nothing else."
	investigatorPrompt = "You answer one research sub-question using the tools. Search Wikipedia, read the most relevant " +
		"page, then answer in at most 120 words. Cite the pages you used as [Page title]. Use as few tool calls as you can."
	finalStepPrompt = "No more tool calls are available. Answer now from what you have read, citing [Page title]."
	synthPrompt     = "Write a concise report (at most 350 words) that answers the question using only the findings. " +
		"Cite sources as [Page title]. Say clearly if findings are missing or conflict."
)

// state is shared by the workflow's coroutines (cooperative, so no locks).
type state struct {
	in       Input
	budget   *agent.Budget
	calls    int
	topUps   int
	topping  bool // a top-up approval is in flight
	denied   bool
	topUpSeq int
}

// call runs one LLM call; when the budget refuses, it asks a human for a
// top-up once (concurrent callers wait for the same answer).
func (s *state) call(ctx workflow.Context, req agent.LLMRequest, ref string) (agent.LLMResponse, error) {
	for {
		opts := s.in.Call
		opts.Ref = ref
		resp, err := agent.CallLLM(ctx, s.budget, req, opts)
		var be *agent.BudgetExceededError
		if !errors.As(err, &be) {
			if err == nil {
				s.calls++
			}
			return resp, err
		}
		if s.denied || s.topUps >= s.in.TopUps {
			return resp, err
		}
		if s.topping {
			if err := workflow.Await(ctx, func() bool { return !s.topping }); err != nil {
				return resp, err
			}
			continue
		}
		s.topping = true
		s.topUpSeq++
		workflow.Log(ctx, "budget exhausted, asking for a top-up", "need_tokens", be.Need.Tokens, "spent_tokens", s.budget.Spent().Tokens)
		d, aerr := agent.RequestApproval(ctx, agent.ApprovalRequest{
			ID:      fmt.Sprintf("budget-%d", s.topUpSeq),
			Summary: fmt.Sprintf("Research budget exhausted at %s: raise by %d tokens / %s?", ref, s.in.Limits.Tokens, agent.Amount{MicroUSD: s.in.Limits.MicroUSD}.USD()),
		}, s.in.ApprovalTimeout)
		s.topping = false
		if aerr != nil {
			return resp, aerr
		}
		if !d.Approved {
			s.denied = true
			workflow.Log(ctx, "top-up refused", "by", d.By, "timed_out", d.TimedOut)
			return resp, err
		}
		s.topUps++
		s.budget.Raise(s.in.Limits)
		workflow.Log(ctx, "budget raised", "by", d.By, "tokens", s.budget.Limits().Tokens)
	}
}

// Workflow is the research agent.
func Workflow(ctx workflow.Context, in Input) (Output, error) {
	in.defaults()
	if strings.TrimSpace(in.Question) == "" || in.Model == "" {
		return Output{}, errors.New("research: question and model are required")
	}
	s := &state{in: in, budget: agent.NewBudget(in.Limits, in.Prices)}
	out := Output{}
	finish := func() (Output, error) {
		out.Spent, out.Limits, out.LLMCalls, out.Ledger = s.budget.Spent(), s.budget.Limits(), s.calls, s.budget.Ledger()
		return out, nil
	}

	// 1. Plan.
	subs := []string{in.Question}
	plan, err := s.call(ctx, agent.LLMRequest{Model: in.Model, MaxTokens: 400 + in.ReasoningTokens,
		System:   fmt.Sprintf(plannerPrompt, in.MaxSubQuestions),
		Messages: []agent.Message{{Role: "user", Content: in.Question}}}, "plan")
	if err != nil {
		var be *agent.BudgetExceededError
		if errors.As(err, &be) {
			out.Report, out.Decision = "Budget too small to start: "+err.Error(), "not requested"
			return finish()
		}
		return Output{}, err
	}
	if parsed := parsePlan(plan.Text, in.MaxSubQuestions); len(parsed) > 0 {
		subs = parsed
	}
	workflow.Log(ctx, "planned", "sub_questions", len(subs))

	// 2. Investigate in parallel.
	out.Findings = make([]Finding, len(subs))
	done := 0
	for i, q := range subs {
		workflow.Go(ctx, func(ctx workflow.Context) {
			out.Findings[i] = s.investigate(ctx, i, q)
			done++
		})
	}
	if err := workflow.Await(ctx, func() bool { return done == len(subs) }); err != nil {
		return Output{}, err
	}

	// 3. Synthesize.
	var notes strings.Builder
	for _, f := range out.Findings {
		if f.Answer == "" {
			fmt.Fprintf(&notes, "## %s\n(no finding: %s)\n\n", f.SubQuestion, f.Err)
			continue
		}
		fmt.Fprintf(&notes, "## %s\n%s\n\n", f.SubQuestion, f.Answer)
	}
	rep, err := s.call(ctx, agent.LLMRequest{Model: in.Model, MaxTokens: 900 + in.ReasoningTokens, System: synthPrompt,
		Messages: []agent.Message{{Role: "user", Content: "Question: " + in.Question + "\n\nFindings:\n" + notes.String()}}}, "synthesize")
	if err != nil {
		var be *agent.BudgetExceededError
		if !errors.As(err, &be) {
			return Output{}, err
		}
		out.Report = "(budget exhausted before synthesis; raw findings follow)\n\n" + notes.String()
	} else {
		out.Report = strings.TrimSpace(rep.Text)
		if out.Report == "" {
			workflow.Log(ctx, "synthesis returned no text", "stop", rep.StopReason, "output_tokens", rep.Usage.OutputTokens)
			out.Report = fmt.Sprintf("(synthesis returned no text, stop=%s; raw findings follow)\n\n", rep.StopReason) + notes.String()
		}
	}

	// 4. Human approval, then publish.
	summary := out.Report
	if len(summary) > 300 {
		summary = summary[:300] + "..."
	}
	d, err := agent.RequestApproval(ctx, agent.ApprovalRequest{ID: "publish", Summary: summary}, in.ApprovalTimeout)
	if err != nil {
		return Output{}, err
	}
	switch {
	case d.TimedOut:
		out.Decision = "timed out"
	case !d.Approved:
		out.Decision = "rejected by " + d.By
	default:
		out.Decision = "approved by " + d.By
		pctx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
		if err := workflow.ExecuteActivity(pctx, ActivityPublish, PublishInput{Question: in.Question, Report: out.Report, Findings: out.Findings}).Get(ctx, &out.Published); err != nil {
			return Output{}, err
		}
	}
	workflow.Log(ctx, "finished", "decision", out.Decision)
	return finish()
}

func (s *state) investigate(ctx workflow.Context, i int, q string) Finding {
	f := Finding{SubQuestion: q}
	msgs := []agent.Message{{Role: "user", Content: q}}
	tctx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
	seen := map[string]bool{}
	for step := 0; ; step++ {
		req := agent.LLMRequest{Model: s.in.Model, MaxTokens: 500 + s.in.ReasoningTokens, System: investigatorPrompt, Messages: msgs, Tools: tools}
		last := step >= s.in.MaxToolSteps
		if last {
			req.Tools = nil
			req.Messages = append(append([]agent.Message(nil), msgs...), agent.Message{Role: "user", Content: finalStepPrompt})
		}
		resp, err := s.call(ctx, req, fmt.Sprintf("sub%d.step%d", i+1, step+1))
		if err != nil {
			f.Err = err.Error()
			return f
		}
		if len(resp.ToolCalls) == 0 || last {
			f.Answer = strings.TrimSpace(resp.Text)
			if f.Answer == "" {
				f.Err = "model returned no text (stop=" + resp.StopReason + ")"
			}
			return f
		}
		msgs = append(msgs, agent.Message{Role: "assistant", Content: resp.Text, ToolCalls: resp.ToolCalls})
		results := make([]agent.ToolResult, len(resp.ToolCalls))
		futures := make([]workflow.Future, len(resp.ToolCalls))
		for k, c := range resp.ToolCalls {
			f.ToolCalls++
			var args struct{ Query, Title string }
			if err := json.Unmarshal(c.Input, &args); err != nil {
				results[k] = agent.ToolResult{CallID: c.ID, Content: "invalid arguments: " + err.Error(), IsError: true}
				continue
			}
			switch c.Name {
			case "wiki_search":
				futures[k] = workflow.ExecuteActivity(tctx, ActivitySearch, args.Query)
			case "wiki_read":
				futures[k] = workflow.ExecuteActivity(tctx, ActivityRead, args.Title)
				if !seen[args.Title] {
					seen[args.Title] = true
					f.Sources = append(f.Sources, args.Title)
				}
			default:
				results[k] = agent.ToolResult{CallID: c.ID, Content: "unknown tool " + c.Name, IsError: true}
			}
		}
		for k, fut := range futures {
			if fut == nil {
				continue
			}
			var text string
			if err := fut.Get(ctx, &text); err != nil {
				results[k] = agent.ToolResult{CallID: resp.ToolCalls[k].ID, Content: err.Error(), IsError: true}
				continue
			}
			results[k] = agent.ToolResult{CallID: resp.ToolCalls[k].ID, Content: text}
		}
		msgs = append(msgs, agent.Message{Role: "user", ToolResults: results})
	}
}

// parsePlan extracts a JSON array of strings from model text (models often
// wrap it in prose or code fences).
func parsePlan(text string, max int) []string {
	i, j := strings.Index(text, "["), strings.LastIndex(text, "]")
	if i < 0 || j <= i {
		return nil
	}
	var subs []string
	if json.Unmarshal([]byte(text[i:j+1]), &subs) != nil {
		return nil
	}
	var out []string
	for _, s := range subs {
		if s = strings.TrimSpace(s); s != "" && len(out) < max {
			out = append(out, s)
		}
	}
	return out
}

// PublishInput is what the publish activity writes.
type PublishInput struct {
	Question string    `json:"question"`
	Report   string    `json:"report"`
	Findings []Finding `json:"findings"`
}

// Tools are the side-effecting parts, injectable for tests.
type Tools struct {
	Search func(ctx context.Context, query string) (string, error)
	Read   func(ctx context.Context, title string) (string, error)
	OutDir string // where approved reports are written
	// Publish, if set, replaces writing the report to OutDir (the
	// acceptance gate sends it to an exactly-once effector instead).
	Publish func(ctx context.Context, in PublishInput) (string, error)
}

// Register registers the workflow and its tool activities. The LLM provider
// is registered separately with agent.RegisterLLM.
func Register(w *worker.Worker, t Tools) {
	worker.RegisterWorkflow(w, WorkflowName, Workflow)
	worker.RegisterActivity(w, ActivitySearch, t.Search)
	worker.RegisterActivity(w, ActivityRead, t.Read)
	worker.RegisterActivity(w, ActivityPublish, func(ctx context.Context, in PublishInput) (string, error) {
		if t.Publish != nil {
			return t.Publish(ctx, in)
		}
		// Idempotent: the file name is the workflow ID, so a retried
		// attempt overwrites the same file with the same content.
		info := activity.GetInfo(ctx)
		dir := t.OutDir
		if dir == "" {
			dir = "reports"
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "# %s\n\n%s\n\n## Findings\n", in.Question, in.Report)
		for _, f := range in.Findings {
			fmt.Fprintf(&b, "\n### %s\n%s\n", f.SubQuestion, f.Answer)
			if len(f.Sources) > 0 {
				fmt.Fprintf(&b, "\nSources: %s\n", strings.Join(f.Sources, "; "))
			}
		}
		path := filepath.Join(dir, safeName(info.WorkflowID)+".md")
		return path, os.WriteFile(path, []byte(b.String()), 0o644)
	})
}

func safeName(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		}
		return '_'
	}, s)
}
