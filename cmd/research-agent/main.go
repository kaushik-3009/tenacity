// Command research-agent is the M5 demo: a durable research agent on
// Tenacity (examples/research). Run a server, a worker, then start runs:
//
//	tenacity server
//	research-agent worker                 # real models: needs $OPENROUTER_API_KEY
//	research-agent worker -fake           # offline: fake model and canned pages
//	research-agent run -q "How do lithium-ion batteries degrade?" -wait
//	tenacity approvals research-...       # see what waits for a human
//	tenacity approve research-... -id publish
//	research-agent replay research-...    # replay debugger with this binary's code
//	tenacity trace research-...           # OpenTelemetry spans from history
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/examples/research"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/agent/openrouter"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/debugger"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

// Free OpenRouter models with tool calling (checked 2026-11-18 against
// https://openrouter.ai/api/v1/models; the free list changes often).
const (
	defaultModel     = "baidu/ernie-5.5-flash-preview:free"
	defaultFallbacks = "nvidia/nemotron-3.5-lightning:free,google/gemma-4-26b-a4b-it:free"
)

const usage = `usage: research-agent <command> [flags]

commands:
  worker   host the research workflow, its tools and the LLM provider
  run      start a research run
  replay   replay debugger (same flags as 'tenacity replay')
  drill    one real-model run with its own server and worker, hard-killed at a phase

Server: -server flag or $TENACITY_SERVER (default http://127.0.0.1:7233).
Real models need $OPENROUTER_API_KEY in the worker's environment.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "worker":
		err = runWorker(os.Args[2:])
	case "run":
		err = runStart(os.Args[2:])
	case "drill":
		err = runDrill(os.Args[2:])
	case "replay":
		// Replay needs only the workflow code; tools and provider are never
		// called, so register them with offline stand-ins.
		err = debugger.Main(os.Args[2:], func(w *worker.Worker) { research.Register(w, research.FakeTools("")) }, agent.Annotate, os.Stdout)
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func defaultServer() string {
	if s := os.Getenv("TENACITY_SERVER"); s != "" {
		return s
	}
	return "http://127.0.0.1:7233"
}

func runWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL (comma-separated for a cluster)")
	queue := fs.String("queue", "default", "task queue")
	fake := fs.Bool("fake", false, "offline: fake model and canned pages (no network, no key)")
	fallbacks := fs.String("fallbacks", defaultFallbacks, "OpenRouter fallback models, comma-separated ('' = none)")
	baseURL := fs.String("base-url", openrouter.DefaultBaseURL, "OpenAI-compatible API base URL")
	out := fs.String("out", "reports", "directory for approved reports")
	stream := fs.Bool("stream", true, "stream model responses, so a stalled call is noticed (ADR-0022)")
	stall := fs.Duration("stall-timeout", openrouter.DefaultStallTimeout, "with -stream: abort a call after this long without data")
	_ = fs.Parse(args)

	var provider agent.Provider
	tools := research.Tools{Search: research.Wikipedia{}.Search, Read: research.Wikipedia{}.Read, OutDir: *out}
	if *fake {
		provider, tools = research.FakeModel{}, research.FakeTools(*out)
	} else {
		key := os.Getenv("OPENROUTER_API_KEY")
		if key == "" {
			return errors.New("OPENROUTER_API_KEY is not set (or use -fake)")
		}
		var fb []string
		for _, m := range strings.Split(*fallbacks, ",") {
			if m = strings.TrimSpace(m); m != "" {
				fb = append(fb, m)
			}
		}
		provider = &openrouter.Provider{BaseURL: *baseURL, APIKey: key, Fallbacks: fb, Title: "Tenacity research agent",
			Stream: *stream, StallTimeout: *stall}
	}
	opts := worker.Options{TaskQueue: *queue}
	// Fault drill (research-agent drill -phase tool): die right after the
	// named activity ran, before its result is reported.
	if name := os.Getenv("TENACITY_CRASH_AFTER"); name != "" {
		opts.Hooks = &worker.Hooks{AfterActivity: func(t *api.ActivityTask) {
			if t.ActivityName == name {
				fmt.Fprintf(os.Stderr, "CRASH after %s seq=%d (drill)\n", t.ActivityName, t.Seq)
				os.Exit(137)
			}
		}}
	}
	g := worker.NewGroup(*srv, opts, func(w *worker.Worker) {
		agent.RegisterLLM(w, provider)
		agent.RegisterApproval(w, nil)
		research.Register(w, tools)
	})
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	slog.Info("research worker started", "id", g[0].ID(), "servers", *srv, "fake", *fake)
	return g.Run(ctx)
}

func runStart(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	q := fs.String("q", "", "research question (required)")
	id := fs.String("id", "", "workflow id (default research-<unix seconds>)")
	model := fs.String("model", defaultModel, "model ID (with -fake workers any value works)")
	tokens := fs.Int64("tokens", 150_000, "token budget (reservations use a loose upper bound, ADR-0017)")
	microUSD := fs.Int64("micro-usd", 500_000, "dollar budget in micro-dollars (0 = none); prices come from OpenRouter's models list")
	subs := fs.Int("subs", 3, "max sub-questions")
	steps := fs.Int("steps", 4, "max tool steps per sub-question")
	reasoning := fs.Int("reasoning-tokens", 3000, "extra max_tokens per call for reasoning models (ERNIE 5.5 cannot turn reasoning off)")
	approvalTimeout := fs.Duration("approval-timeout", 24*time.Hour, "how long to wait for a human")
	wait := fs.Bool("wait", false, "print pending approvals and wait for the result")
	timeout := fs.Duration("timeout", 30*time.Minute, "max wait with -wait")
	llmHeartbeat := fs.Duration("llm-heartbeat", 10*time.Second, "heartbeat timeout of model calls: a killed worker's call is retried after this (0 = only the 2 min call timeout)")
	_ = fs.Parse(args)
	if *q == "" {
		return errors.New("-q is required")
	}
	if *id == "" {
		*id = fmt.Sprintf("research-%d", time.Now().Unix())
	}
	in := research.Input{Question: *q, Model: *model, MaxSubQuestions: *subs, MaxToolSteps: *steps,
		Limits: agent.Limits{Tokens: *tokens, MicroUSD: *microUSD}, ApprovalTimeout: *approvalTimeout, ReasoningTokens: *reasoning,
		Call: agent.CallOptions{HeartbeatTimeout: *llmHeartbeat}}
	ctx := context.Background()
	if *microUSD > 0 {
		prices, err := openrouter.Prices(ctx, "", *model)
		if err != nil {
			return fmt.Errorf("pricing for the dollar budget: %w (use -micro-usd 0 with -fake workers)", err)
		}
		in.Prices = prices
		fmt.Printf("price of %s: $%.4f / $%.4f per million input / output tokens; budget %s\n", *model,
			float64(prices[*model].InputPerMTok)/1e6, float64(prices[*model].OutputPerMTok)/1e6, agent.Amount{MicroUSD: *microUSD}.USD())
	}
	c := client.New(*srv)
	runID, err := c.StartWorkflow(ctx, *id, research.WorkflowName, "default", in)
	if err != nil {
		return err
	}
	fmt.Printf("started %s (run %s)\n", *id, runID)
	if !*wait {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	shown := map[string]bool{}
	for {
		info, err := c.Describe(ctx, *id)
		if err != nil {
			return err
		}
		if info.Status != api.StatusRunning {
			return printResult(info)
		}
		if h, err := c.History(ctx, *id); err == nil {
			for _, p := range agent.PendingApprovals(h.Events, time.Now()) {
				if !shown[p.ID] {
					shown[p.ID] = true
					fmt.Printf("\nwaiting for approval %q:\n  %s\n  approve: tenacity approve %s -id %s\n  reject:  tenacity approve %s -id %s -reject\n",
						p.ID, strings.ReplaceAll(p.Summary, "\n", "\n  "), *id, p.ID, *id, p.ID)
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func printResult(info api.RunInfo) error {
	if info.Status != api.StatusCompleted {
		return fmt.Errorf("run %s: %s %v", info.WorkflowID, info.Status, info.Failure)
	}
	var out research.Output
	if err := json.Unmarshal(info.Result, &out); err != nil {
		return err
	}
	fmt.Printf("\n%s\n\n", out.Report)
	for _, f := range out.Findings {
		fmt.Printf("- %s: %d tool calls, sources %v %s\n", f.SubQuestion, f.ToolCalls, f.Sources, f.Err)
	}
	fmt.Printf("\ndecision: %s  published: %s\nLLM calls: %d  spent: %d tokens / %s of limits %d tokens / %s\n",
		out.Decision, out.Published, out.LLMCalls, out.Spent.Tokens, out.Spent.USD(),
		out.Limits.Tokens, agent.Amount{MicroUSD: out.Limits.MicroUSD}.USD())
	return nil
}
