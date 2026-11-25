// Command toolagent is a model with tools, run durably: every model call and
// every tool call is a recorded step. Kill the worker mid-run and start it
// again; the run resumes without repeating finished calls.
//
//	tenacity dev -no-worker                                  # a local server
//	go run ./examples/toolagent worker                       # Claude (ANTHROPIC_API_KEY)
//	go run ./examples/toolagent -provider openai -model gpt-5 worker          # OPENAI_API_KEY
//	go run ./examples/toolagent -provider openrouter -model <id> worker       # OPENROUTER_API_KEY
//	go run ./examples/toolagent -mcp "npx -y @modelcontextprotocol/server-filesystem ." worker
//	go run ./examples/toolagent ask "What is 17.5% of 2,340, rounded to cents?"
//
// ask takes the same -provider, -model and -mcp flags (it only counts the
// -mcp servers, to offer their tools; the worker runs them).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/agent/anthropic"
	"github.com/kaushik-3009/tenacity/sdk/agent/mcp"
	"github.com/kaushik-3009/tenacity/sdk/agent/openai"
	"github.com/kaushik-3009/tenacity/sdk/agent/openrouter"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

const queue = "toolagent"

// Question is the workflow input.
type Question struct {
	Text  string   `json:"text"`
	Model string   `json:"model"`
	MCP   []string `json:"mcp,omitempty"` // names of MCP servers the worker registered
}

var calculator = agent.Tool{Spec: agent.ToolSpec{
	Name:        "calculate",
	Description: "Apply one arithmetic operation to two numbers. op is one of add, sub, mul, div, pow.",
	InputSchema: []byte(`{"type":"object","properties":{"op":{"type":"string","enum":["add","sub","mul","div","pow"]},` +
		`"a":{"type":"number"},"b":{"type":"number"}},"required":["op","a","b"],"additionalProperties":false}`),
}}

// Answer is the workflow: the tool loop, with a budget, over the calculator
// and the tools of any MCP servers named in the question.
func Answer(ctx workflow.Context, q Question) (agent.LoopResult, error) {
	tools := []agent.Tool{calculator}
	for _, name := range q.MCP {
		more, err := mcp.Tools(ctx, name)
		if err != nil {
			return agent.LoopResult{}, err
		}
		tools = append(tools, more...)
	}
	budget := agent.NewBudget(agent.Limits{Tokens: 200_000}, nil)
	req := agent.LLMRequest{Model: q.Model, MaxTokens: 4000,
		System:   "Use the calculate tool for every arithmetic step; do not compute in your head. Answer in one sentence.",
		Messages: []agent.Message{{Role: "user", Content: q.Text}}}
	res, err := agent.RunTools(ctx, budget, req, tools, agent.LoopOptions{MaxTurns: 8,
		Call: agent.CallOptions{Timeout: 5 * time.Minute, HeartbeatTimeout: 30 * time.Second}})
	workflow.Log(ctx, "done", "turns", res.Turns, "tool_calls", res.ToolCalls, "tokens", res.Usage.InputTokens+res.Usage.OutputTokens)
	return res, err
}

func calculate(_ context.Context, in struct {
	Op string  `json:"op"`
	A  float64 `json:"a"`
	B  float64 `json:"b"`
}) (string, error) {
	var r float64
	switch in.Op {
	case "add":
		r = in.A + in.B
	case "sub":
		r = in.A - in.B
	case "mul":
		r = in.A * in.B
	case "div":
		if in.B == 0 {
			return "error: division by zero", nil
		}
		r = in.A / in.B
	case "pow":
		r = math.Pow(in.A, in.B)
	default:
		return fmt.Sprintf("error: unknown op %q", in.Op), nil
	}
	return fmt.Sprint(r), nil
}

func main() {
	provider := flag.String("provider", "anthropic", "anthropic, openai or openrouter")
	model := flag.String("model", "", "model ID (default "+anthropic.DefaultModel+" for anthropic)")
	stream := flag.Bool("stream", true, "stream model responses (stall detection)")
	var mcps multi
	flag.Var(&mcps, "mcp", "worker: an MCP server command line to offer its tools (repeatable)")
	flag.Parse()
	server := os.Getenv("TENACITY_SERVER")
	if server == "" {
		server = "http://127.0.0.1:7233"
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	var err error
	switch flag.Arg(0) {
	case "worker":
		err = runWorker(ctx, server, *provider, *stream, mcps)
	case "ask":
		err = ask(ctx, server, strings.Join(flag.Args()[1:], " "), *provider, *model, len(mcps))
	default:
		fmt.Fprintln(os.Stderr, "usage: toolagent [flags] worker | toolagent [flags] ask QUESTION")
		os.Exit(2)
	}
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func runWorker(ctx context.Context, server, provider string, stream bool, mcps []string) error {
	var p agent.Provider
	switch provider {
	case "anthropic":
		p = &anthropic.Provider{Stream: stream}
	case "openai":
		o := openai.New("")
		o.Stream = stream
		p = o
	case "openrouter":
		p = &openrouter.Provider{APIKey: os.Getenv("OPENROUTER_API_KEY"), Title: "Tenacity toolagent", Stream: stream}
	default:
		return fmt.Errorf("unknown provider %q", provider)
	}
	var servers []*mcp.Server
	for i, line := range mcps {
		f := strings.Fields(line)
		if len(f) == 0 {
			return errors.New("empty -mcp command")
		}
		servers = append(servers, &mcp.Server{Name: fmt.Sprintf("mcp%d", i), Command: f[0], Args: f[1:], Prefix: fmt.Sprintf("mcp%d_", i)})
	}
	defer func() {
		for _, s := range servers {
			_ = s.Close()
		}
	}()
	log.Printf("worker: provider %s, %d MCP server(s), polling %s queue %s", provider, len(servers), server, queue)
	return worker.NewGroup(server, worker.Options{TaskQueue: queue}, func(w *worker.Worker) {
		agent.RegisterLLM(w, p)
		agent.RegisterApproval(w, nil)
		agent.RegisterTool(w, "calculate", calculate)
		for _, s := range servers {
			mcp.Register(w, s)
		}
		worker.RegisterWorkflow(w, "Answer", Answer)
	}).Run(ctx)
}

func ask(ctx context.Context, server, text, provider, model string, nMCP int) error {
	if text == "" {
		return errors.New("ask needs a question")
	}
	if model == "" {
		if provider != "anthropic" {
			return errors.New("-model is required for " + provider)
		}
		model = anthropic.DefaultModel
	}
	q := Question{Text: text, Model: model}
	for i := 0; i < nMCP; i++ {
		q.MCP = append(q.MCP, fmt.Sprintf("mcp%d", i))
	}
	c := client.New(server)
	id := fmt.Sprintf("answer-%d", time.Now().UnixNano())
	if _, err := c.StartWorkflow(ctx, id, "Answer", queue, q); err != nil {
		return err
	}
	fmt.Println("started", id)
	info, err := c.WaitForClose(ctx, id, 250*time.Millisecond)
	if err != nil {
		return err
	}
	if info.Failure != nil {
		return fmt.Errorf("%s: %s", info.Status, info.Failure.Message)
	}
	var res agent.LoopResult
	if err := json.Unmarshal(info.Result, &res); err != nil {
		return err
	}
	fmt.Printf("%s after %d model calls and %d tool calls (%d+%d tokens):\n%s\n", info.Status, res.Turns, res.ToolCalls,
		res.Usage.InputTokens, res.Usage.OutputTokens, res.Response.Text)
	return nil
}

type multi []string

func (m *multi) String() string     { return strings.Join(*m, "; ") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }
