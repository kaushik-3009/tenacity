package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

var agentPrices = map[string]agent.Price{"m": {InputPerMTok: 3_000_000, OutputPerMTok: 15_000_000}}

// Each call reserves EstimateInputTokens (64 + 1 + 16 + 1 = 82) + 100 = 182
// tokens and reports 20 + 30 = 50.
var smallReq = agent.LLMRequest{Model: "m", System: "s", Messages: []agent.Message{{Role: "user", Content: "q"}}, MaxTokens: 100}

type providerFunc func(ctx context.Context, req agent.LLMRequest) (agent.LLMResponse, error)

func (f providerFunc) Complete(ctx context.Context, req agent.LLMRequest) (agent.LLMResponse, error) {
	return f(ctx, req)
}

func fixedUsage(calls *atomic.Int64) agent.Provider {
	return providerFunc(func(context.Context, agent.LLMRequest) (agent.LLMResponse, error) {
		calls.Add(1)
		return agent.LLMResponse{Text: "ok", Usage: agent.Usage{InputTokens: 20, OutputTokens: 30}}, nil
	})
}

type spendResult struct {
	Calls  int           `json:"calls"`
	Spent  agent.Amount  `json:"spent"`
	Ledger []agent.Entry `json:"ledger"`
	Err    string        `json:"err"`
}

// spendUntilRefused calls the model until the budget refuses.
func spendUntilRefused(ctx workflow.Context, lim agent.Limits) (spendResult, error) {
	b := agent.NewBudget(lim, agentPrices)
	var res spendResult
	for {
		_, err := agent.CallLLM(ctx, b, smallReq, agent.CallOptions{InitialBackoff: 10 * time.Millisecond})
		var be *agent.BudgetExceededError
		if errors.As(err, &be) {
			res.Err = err.Error()
			break
		}
		if err != nil {
			return res, err
		}
		res.Calls++
	}
	res.Spent, res.Ledger = b.Spent(), b.Ledger()
	return res, nil
}

func decode[T any](t *testing.T, info api.RunInfo) T {
	t.Helper()
	var v T
	if info.Status != api.StatusCompleted {
		t.Fatalf("run %s: status %s failure %+v", info.WorkflowID, info.Status, info.Failure)
	}
	if err := json.Unmarshal(info.Result, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func kinds(l []agent.Entry) string {
	var s []string
	for _, e := range l {
		s = append(s, e.Kind)
	}
	return strings.Join(s, " ")
}

func TestBudgetStopsCallsBeforeTheLimit(t *testing.T) {
	var calls atomic.Int64
	e := setup(t, func(w *worker.Worker) {
		agent.RegisterLLM(w, fixedUsage(&calls))
		worker.RegisterWorkflow(w, "Spend", spendUntilRefused)
	})
	res := decode[spendResult](t, e.run(t, "spend-1", "Spend", agent.Limits{Tokens: 1000, MicroUSD: 1_000_000}))
	// A call is allowed while 1000 - 50k >= 182, i.e. k <= 16: 17 calls.
	if res.Calls != 17 || calls.Load() != 17 || res.Spent != (agent.Amount{Tokens: 850, MicroUSD: 17 * 510}) {
		t.Fatalf("calls=%d provider=%d spent=%+v", res.Calls, calls.Load(), res.Spent)
	}
	if !strings.Contains(res.Err, "need 182 tokens") {
		t.Fatalf("err = %q", res.Err)
	}
	// Dollar limit: a reservation is 82*3 + 100*15 = 1746 micro-USD, a call
	// costs 20*3 + 30*15 = 510. 5000 allows calls while 5000 - 510k >= 1746,
	// i.e. k <= 6: 7 calls.
	calls.Store(0)
	res = decode[spendResult](t, e.run(t, "spend-2", "Spend", agent.Limits{MicroUSD: 5000}))
	if res.Calls != 7 || calls.Load() != 7 || res.Spent.MicroUSD != 7*510 {
		t.Fatalf("calls=%d provider=%d spent=%+v", res.Calls, calls.Load(), res.Spent)
	}
}

func TestLLMRetriesAreReservedPerAttempt(t *testing.T) {
	var calls atomic.Int64
	e := setup(t, func(w *worker.Worker) {
		agent.RegisterLLM(w, providerFunc(func(context.Context, agent.LLMRequest) (agent.LLMResponse, error) {
			switch calls.Add(1) {
			case 1:
				return agent.LLMResponse{}, agent.NotBilled(errors.New("429 rate limited"))
			case 2:
				return agent.LLMResponse{}, errors.New("connection reset after request was sent")
			}
			return agent.LLMResponse{Usage: agent.Usage{InputTokens: 20, OutputTokens: 30}}, nil
		}))
		worker.RegisterWorkflow(w, "One", func(ctx workflow.Context, _ any) (spendResult, error) {
			b := agent.NewBudget(agent.Limits{Tokens: 10_000}, nil)
			_, err := agent.CallLLM(ctx, b, smallReq, agent.CallOptions{InitialBackoff: 10 * time.Millisecond})
			return spendResult{Spent: b.Spent(), Ledger: b.Ledger()}, err
		})
	})
	info := e.run(t, "retry-1", "One", nil)
	res := decode[spendResult](t, info)
	if got := kinds(res.Ledger); got != "reserve release reserve keep reserve settle" {
		t.Fatalf("ledger = %s", got)
	}
	// The unknown attempt is charged at its reservation (182), the good one
	// at its usage (50); the not-billed one costs nothing.
	if calls.Load() != 3 || res.Spent.Tokens != 182+50 {
		t.Fatalf("provider calls=%d spent=%+v", calls.Load(), res.Spent)
	}
	// Each provider call was its own activity with one server-side attempt.
	h, err := e.c.History(e.ctx, "retry-1")
	if err != nil {
		t.Fatal(err)
	}
	var sched int
	for _, ev := range h.Events {
		if ev.Type == api.EventActivityScheduled && ev.ActivityName == agent.ActivityLLM {
			sched++
		}
		if ev.Type == api.EventActivityFailed && ev.Attempt != 1 {
			t.Fatalf("failed after %d server attempts, want 1", ev.Attempt)
		}
	}
	if sched != 3 {
		t.Fatalf("scheduled %d LLM activities, want 3", sched)
	}
}

// A crash while a call is in flight: the provider may have billed, so the
// attempt is charged at its reservation, and the budget rebuilt after the
// restart (from history alone) still holds it.
func TestBudgetSurvivesCrashDuringCall(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	var calls atomic.Int64
	entered := make(chan struct{}, 1)
	register := func(w *worker.Worker) {
		agent.RegisterLLM(w, providerFunc(func(ctx context.Context, _ agent.LLMRequest) (agent.LLMResponse, error) {
			if calls.Add(1) == 1 {
				entered <- struct{}{}
				<-ctx.Done() // hangs until the node is killed
				return agent.LLMResponse{}, ctx.Err()
			}
			return agent.LLMResponse{Usage: agent.Usage{InputTokens: 20, OutputTokens: 30}}, nil
		}))
		worker.RegisterWorkflow(w, "Crashy", func(ctx workflow.Context, _ any) (spendResult, error) {
			b := agent.NewBudget(agent.Limits{Tokens: 10_000}, nil)
			_, err := agent.CallLLM(ctx, b, smallReq, agent.CallOptions{Timeout: time.Second, InitialBackoff: 10 * time.Millisecond})
			if err != nil {
				return spendResult{}, err
			}
			_, err = agent.CallLLM(ctx, b, smallReq, agent.CallOptions{})
			return spendResult{Spent: b.Spent(), Ledger: b.Ledger()}, err
		})
	}
	n := startNode(t, dir, register)
	if _, err := n.c.StartWorkflow(context.Background(), "crash-1", "Crashy", "default", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("provider never called")
	}
	n.stop() // server and worker die mid-call
	n = startNode(t, dir, register)
	defer n.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	info, err := n.c.WaitForClose(ctx, "crash-1", 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	res := decode[spendResult](t, info)
	if got := kinds(res.Ledger); got != "reserve keep reserve settle reserve settle" {
		t.Fatalf("ledger = %s", got)
	}
	if calls.Load() != 3 || res.Spent.Tokens != 182+50+50 {
		t.Fatalf("provider calls=%d spent=%+v", calls.Load(), res.Spent)
	}
}

func TestApprovalHelper(t *testing.T) {
	notified := make(chan agent.ApprovalRequest, 10)
	e := setup(t, func(w *worker.Worker) {
		agent.RegisterApproval(w, agent.NotifierFunc(func(_ context.Context, info activity.Info, req agent.ApprovalRequest) error {
			notified <- req
			return nil
		}))
		worker.RegisterWorkflow(w, "Gate", func(ctx workflow.Context, timeout time.Duration) (agent.Decision, error) {
			return agent.RequestApproval(ctx, agent.ApprovalRequest{ID: "deploy", Summary: "ship it"}, timeout)
		})
	})
	signal := func(id string, d agent.Decision) {
		t.Helper()
		if err := e.c.SignalWorkflow(e.ctx, id, agent.ApprovalSignalPrefix+"deploy", d); err != nil {
			t.Fatal(err)
		}
	}
	waitClose := func(id string) agent.Decision {
		t.Helper()
		ctx, cancel := context.WithTimeout(e.ctx, 10*time.Second)
		defer cancel()
		info, err := e.c.WaitForClose(ctx, id, 20*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		return decode[agent.Decision](t, info)
	}

	// Approved after the notification went out.
	if _, err := e.c.StartWorkflow(e.ctx, "gate-1", "Gate", "default", time.Hour); err != nil {
		t.Fatal(err)
	}
	if req := <-notified; req.ID != "deploy" || req.Timeout != time.Hour {
		t.Fatalf("notified %+v", req)
	}
	signal("gate-1", agent.Decision{Approved: true, By: "ada"})
	if d := waitClose("gate-1"); !d.Approved || d.By != "ada" || d.TimedOut {
		t.Fatalf("decision %+v", d)
	}

	// Rejected, with the decision sent before the workflow even ran: it is
	// buffered, not lost.
	if _, err := e.c.StartWorkflow(e.ctx, "gate-2", "Gate", "default", time.Hour); err != nil {
		t.Fatal(err)
	}
	signal("gate-2", agent.Decision{Approved: false, By: "bob", Note: "not today"})
	if d := waitClose("gate-2"); d.Approved || d.Note != "not today" {
		t.Fatalf("decision %+v", d)
	}

	// Nobody answers.
	if d := decode[agent.Decision](t, e.run(t, "gate-3", "Gate", 300*time.Millisecond)); !d.TimedOut || d.Approved {
		t.Fatalf("decision %+v", d)
	}
}

// The pattern from ADR-0017 decision 7: when the budget refuses, ask a human
// to raise it and continue.
func TestBudgetTopUpThroughApproval(t *testing.T) {
	var calls atomic.Int64
	e := setup(t, func(w *worker.Worker) {
		agent.RegisterLLM(w, fixedUsage(&calls))
		agent.RegisterApproval(w, nil)
		worker.RegisterWorkflow(w, "TopUp", func(ctx workflow.Context, _ any) (spendResult, error) {
			b := agent.NewBudget(agent.Limits{Tokens: 400}, nil)
			var res spendResult
			for res.Calls < 10 {
				_, err := agent.CallLLM(ctx, b, smallReq, agent.CallOptions{})
				var be *agent.BudgetExceededError
				if errors.As(err, &be) {
					d, aerr := agent.RequestApproval(ctx, agent.ApprovalRequest{
						ID: fmt.Sprintf("budget-%d", len(b.Ledger())), Summary: be.Error(),
					}, time.Hour)
					if aerr != nil || !d.Approved {
						break
					}
					b.Raise(agent.Limits{Tokens: 1000})
					continue
				}
				if err != nil {
					return res, err
				}
				res.Calls++
			}
			res.Spent, res.Ledger = b.Spent(), b.Ledger()
			return res, nil
		})
	})
	if _, err := e.c.StartWorkflow(e.ctx, "topup-1", "TopUp", "default", nil); err != nil {
		t.Fatal(err)
	}
	// 400 tokens allow 5 calls (400 - 50k >= 182 for k <= 4); then a raise of
	// 1000 allows the remaining 5. Approve every request that shows up.
	approved := map[string]bool{}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		info, _ := e.c.Describe(e.ctx, "topup-1")
		if info.Status != api.StatusRunning {
			break
		}
		h, _ := e.c.History(e.ctx, "topup-1")
		for _, ev := range h.Events {
			if ev.Type == api.EventActivityScheduled && ev.ActivityName == agent.ActivityApprovalRequested {
				var req agent.ApprovalRequest
				_ = json.Unmarshal(ev.Input, &req)
				if approved[req.ID] {
					continue
				}
				if err := e.c.SignalWorkflow(e.ctx, "topup-1", agent.ApprovalSignalPrefix+req.ID, agent.Decision{Approved: true}); err == nil {
					approved[req.ID] = true
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
	defer cancel()
	info, err := e.c.WaitForClose(ctx, "topup-1", 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	res := decode[spendResult](t, info)
	if res.Calls != 10 || calls.Load() != 10 || res.Spent.Tokens != 500 || len(approved) == 0 {
		t.Fatalf("calls=%d provider=%d spent=%+v approvals=%d", res.Calls, calls.Load(), res.Spent, len(approved))
	}
	if !strings.Contains(kinds(res.Ledger), "raise") {
		t.Fatalf("no raise in ledger: %s", kinds(res.Ledger))
	}
}
