// Command agentgate is the M6 acceptance gate for the agent layer. It runs N
// research-agent workflows (examples/research) through the real OpenRouter
// provider code against a fake OpenAI-compatible server over HTTP, while
// worker processes are killed at random and crash themselves at the worst
// points (after a model call returned, before it was reported). Then it
// checks the agent-level invariants:
//
//   - no workflow is lost (every run completes);
//   - no LLM call is re-executed: each activity idempotency key is billed
//     by the provider at most once;
//   - every completed LLM activity was billed (results are not invented);
//   - the budget ledger never under-counts: spent >= provider-billed tokens;
//   - publish happens exactly once iff a human approved it;
//   - the engine invariants (internal/verify, incl. replay of every history).
//
// The model is fake, so a run costs 0 model calls.
//
//	agentgate -workflows 1000 -workers 4 -kill-every 1s -out report.json
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/examples/research"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/effector"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/internal/verify"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/agent/openrouter"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

const (
	taskQueue     = "agentgate"
	crashExitCode = 137
)

func main() {
	var err error
	pass := true
	switch {
	case len(os.Args) > 1 && os.Args[1] == "server":
		err = runServer(os.Args[2:])
	case len(os.Args) > 1 && os.Args[1] == "worker":
		err = runWorker(os.Args[2:])
	default:
		pass, err = runGate(os.Args[1:])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "agentgate:", err)
		os.Exit(2)
	}
	if !pass {
		os.Exit(1)
	}
}

// ---- child: server ----

func runServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	dataDir := fs.String("data-dir", "", "data dir")
	addr := fs.String("addr", "", "listen address")
	shards := fs.Int("shards", 0, "shard count")
	syncMode := fs.String("synchronous", "FULL", "SQLite synchronous pragma")
	_ = fs.Parse(args)
	cfg := server.DefaultConfig()
	cfg.PollTimeout = 5 * time.Second
	cfg.WorkflowTaskTimeout = 2 * time.Second
	cfg.ReaperInterval = 100 * time.Millisecond
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	st, _, err := store.OpenCluster(*dataDir, *shards, store.SQLiteOptions{Synchronous: *syncMode})
	if err != nil {
		return err
	}
	defer store.CloseAll(st)
	svc := server.New(store.AsStores(st), clock.Real{}, cfg)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if _, err := svc.ScanTasks(ctx); err != nil {
		return err
	}
	go svc.RunReaper(ctx)
	go svc.RunTaskScanner(ctx)
	go svc.RunTimers(ctx)
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: svc.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() { <-ctx.Done(); _ = srv.Close() }()
	if err := srv.Serve(ln); err != http.ErrServerClosed {
		return err
	}
	return nil
}

// ---- child: worker ----

// register wires the research agent to the fake LLM server (through the real
// OpenRouter provider) and its publish step to the effector.
func register(llmURL, effURL string, stream bool, stall time.Duration) func(*worker.Worker) {
	hc := &http.Client{Timeout: 5 * time.Second}
	return func(w *worker.Worker) {
		agent.RegisterLLM(w, &openrouter.Provider{BaseURL: llmURL, APIKey: "fake", Client: &http.Client{Timeout: 10 * time.Second},
			Stream: stream, StallTimeout: stall})
		agent.RegisterApproval(w, agent.NotifierFunc(func(context.Context, activity.Info, agent.ApprovalRequest) error { return nil }))
		t := research.FakeTools("")
		t.Publish = func(ctx context.Context, in research.PublishInput) (string, error) {
			info := activity.GetInfo(ctx)
			body, _ := json.Marshal(effector.Request{Key: info.IdempotencyKey, LogicalID: info.WorkflowID + "/publish"})
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, effURL+"/apply", bytes.NewReader(body))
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
			return out.Receipt, nil
		}
		research.Register(w, t)
	}
}

func runWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	srv := fs.String("server", "", "server URL")
	llm := fs.String("llm", "", "fake LLM base URL")
	eff := fs.String("effector", "", "effector URL")
	id := fs.String("id", "", "worker id")
	seed := fs.Uint64("seed", 1, "crash RNG seed")
	pBefore := fs.Float64("p-before", 0, "crash probability before running an activity")
	pAfter := fs.Float64("p-after", 0, "crash probability after an activity ran, before reporting it")
	pWF := fs.Float64("p-wf", 0, "crash probability before completing a workflow task")
	stream := fs.Bool("stream", false, "stream model responses")
	stall := fs.Duration("stall-timeout", time.Second, "with -stream: abort a call after this long without data")
	_ = fs.Parse(args)
	var mu sync.Mutex
	rng := rand.New(rand.NewPCG(*seed, 0x6a7e))
	maybe := func(p float64, point, detail string) {
		if p <= 0 {
			return
		}
		mu.Lock()
		hit := rng.Float64() < p
		mu.Unlock()
		if hit {
			fmt.Fprintf(os.Stderr, "CRASH point=%s %s\n", point, detail)
			os.Exit(crashExitCode)
		}
	}
	hooks := &worker.Hooks{
		BeforeActivity: func(t *api.ActivityTask) { maybe(*pBefore, "before_activity", "activity="+t.ActivityName) },
		AfterActivity:  func(t *api.ActivityTask) { maybe(*pAfter, "after_activity", "activity="+t.ActivityName) },
		BeforeWorkflowComplete: func(*api.WorkflowTask) {
			maybe(*pWF, "before_wf_complete", "activity=-")
		},
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	g := worker.NewGroup(*srv, worker.Options{
		TaskQueue: taskQueue, WorkerID: *id, WorkflowPollers: 2, ActivityPollers: 8, Logger: log, Hooks: hooks,
	}, register(*llm, *eff, *stream, *stall))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	return g.Run(ctx)
}

// ---- fake LLM provider ----

// fakeLLM is an OpenAI-compatible chat-completions server backed by
// research.FakeModel. It bills a call when it decides to answer, before the
// (random) latency, so a worker killed mid-call leaves a billed, lost
// response -- the case the budget ledger must still account for.
type fakeLLM struct {
	mu       sync.Mutex
	rng      *rand.Rand
	p429     float64
	latency  time.Duration
	pStall   float64 // streamed responses that hang after the first event
	streamed int
	stalled  int
	billed   map[string]int   // idempotency key -> billed responses
	tokensWF map[string]int64 // workflow ID -> billed tokens
	requests int
	limited  int
	noKey    int
}

func (f *fakeLLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	key := r.Header.Get(openrouter.IdempotencyHeader)
	f.mu.Lock()
	f.requests++
	limited := f.rng.Float64() < f.p429
	lat := time.Duration(f.rng.Int64N(int64(f.latency) + 1))
	if key == "" {
		f.noKey++
	}
	if limited {
		f.limited++
		f.mu.Unlock()
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":429,"message":"rate limited (fake)"}}`))
		return
	}
	f.mu.Unlock()
	req, err := openrouter.DecodeRequest(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp, _ := research.FakeModel{}.Complete(r.Context(), req)
	f.mu.Lock()
	f.billed[key]++
	wf, _, _ := strings.Cut(key, "/")
	f.tokensWF[wf] += resp.Usage.InputTokens + resp.Usage.OutputTokens
	f.mu.Unlock()
	if openrouter.IsStreamRequest(body) {
		events := openrouter.StreamEvents(resp, 4)
		f.mu.Lock()
		f.streamed++
		stall := f.rng.Float64() < f.pStall
		if stall {
			f.stalled++
		}
		f.mu.Unlock()
		if stall {
			// Billed, one event sent, then silence until the client gives up.
			openrouter.WriteStream(w, r, events[:1], 0)
			<-r.Context().Done()
			return
		}
		openrouter.WriteStream(w, r, events, lat/time.Duration(len(events)))
		return
	}
	time.Sleep(lat)
	b, _ := openrouter.EncodeResponse(resp)
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

// ---- the gate ----

type Report struct {
	Config      map[string]any `json:"config"`
	Environment map[string]any `json:"environment"`
	StartedAt   time.Time      `json:"started_at"`
	DurationS   float64        `json:"duration_s"`
	Workflows   struct {
		Started   int `json:"started"`
		Completed int `json:"completed"`
		Lost      int `json:"lost"` // not completed at the end
		Approved  int `json:"approved"`
		Rejected  int `json:"rejected"`
		ToppedUp  int `json:"topped_up"` // budget raised by a human
		WithErrs  int `json:"with_finding_errors"`
	} `json:"workflows"`
	Kills struct {
		External   int            `json:"external"`
		SelfCrash  int            `json:"self_crash"`
		WorkerRuns int            `json:"worker_processes"`
		ByPoint    map[string]int `json:"self_crash_by_point_activity"`
	} `json:"kills"`
	LLM struct {
		Requests          int   `json:"http_requests"`
		RateLimited       int   `json:"rate_limited_429"`
		Streamed          int   `json:"streamed_responses"`
		Stalled           int   `json:"stalled_responses"` // billed, then hung after one event
		Billed            int   `json:"billed_calls"`
		BilledKeys        int   `json:"billed_keys"`
		MaxBilledPerKey   int   `json:"max_billed_per_key"`
		NoKey             int   `json:"requests_without_key"`
		ActivitiesSched   int   `json:"activities_scheduled"`
		ActivitiesDone    int   `json:"activities_completed"`
		ActivitiesFailed  int   `json:"activities_failed"`
		BilledNotRecorded int   `json:"billed_but_not_completed"` // lost responses (kills, timeouts)
		CompletedUnbilled int   `json:"completed_but_not_billed"`
		BilledTokens      int64 `json:"billed_tokens"`
		LedgerTokens      int64 `json:"ledger_spent_tokens"`
		LedgerExact       int   `json:"workflows_ledger_equals_billed"`
		LedgerOver        int   `json:"workflows_ledger_over_billed"`
		LedgerUnder       int   `json:"workflows_ledger_under_billed"`
	} `json:"llm"`
	Publish struct {
		Effects    int `json:"effects"`
		Duplicates int `json:"duplicates"`
		Missing    int `json:"approved_without_effect"`
		Unwanted   int `json:"effect_without_approval"`
	} `json:"publish"`
	Effector   effector.Stats `json:"effector"`
	Verify     verify.Report  `json:"verify"`
	Violations []string       `json:"violations"`
	Pass       bool           `json:"pass"`
}

type proc struct {
	id       string
	cmd      *exec.Cmd
	exited   bool
	external bool
	slot     int
}

func runGate(args []string) (bool, error) {
	fs := flag.NewFlagSet("agentgate", flag.ExitOnError)
	nWF := fs.Int("workflows", 100, "research workflows")
	nWorkers := fs.Int("workers", 4, "worker processes kept alive")
	shards := fs.Int("shards", 4, "shard count")
	killEvery := fs.Duration("kill-every", time.Second, "mean interval between external worker kills (0 = none)")
	seed := fs.Uint64("seed", 1, "seed")
	pBefore := fs.Float64("p-before", 0.002, "per-activity crash probability before running it")
	pAfter := fs.Float64("p-after", 0.004, "per-activity crash probability after it ran, before reporting")
	pWF := fs.Float64("p-wf", 0.002, "per-workflow-task crash probability")
	p429 := fs.Float64("p429", 0.03, "fake provider 429 rate")
	latency := fs.Duration("llm-latency", 50*time.Millisecond, "fake provider max latency (uniform)")
	callTO := fs.Duration("llm-timeout", 3*time.Second, "LLM activity start-to-close timeout")
	stream := fs.Bool("stream", true, "workers stream model responses (ADR-0022)")
	pStall := fs.Float64("p-stall", 0.01, "with -stream: fake provider hangs after the first event of this share of responses")
	stall := fs.Duration("stall-timeout", 500*time.Millisecond, "with -stream: worker aborts a call after this long without data")
	llmHB := fs.Duration("llm-heartbeat", 0, "heartbeat timeout of model calls (0 = none)")
	tightEvery := fs.Int("tight-every", 5, "every Nth workflow gets a tight budget that needs a human top-up")
	rejectEvery := fs.Int("reject-every", 5, "every Nth workflow (offset 3) has publication rejected")
	dir := fs.String("dir", "", "working directory (default: temp)")
	out := fs.String("out", "", "also write the report here")
	timeout := fs.Duration("timeout", 20*time.Minute, "give up after this long")
	syncMode := fs.String("synchronous", "FULL", "SQLite synchronous pragma")
	_ = fs.Parse(args)

	if *dir == "" {
		d, err := os.MkdirTemp("", "tenacity-agentgate-*")
		if err != nil {
			return false, err
		}
		*dir = d
	} else if err := os.MkdirAll(*dir, 0o755); err != nil {
		return false, err
	}
	dataDir := filepath.Join(*dir, "data")
	var rep Report
	rep.Config = map[string]any{
		"workflows": *nWF, "workers": *nWorkers, "shards": *shards, "kill_every": killEvery.String(), "seed": *seed,
		"p_before": *pBefore, "p_after": *pAfter, "p_wf": *pWF, "p429": *p429, "llm_latency_max": latency.String(),
		"llm_timeout": callTO.String(), "tight_every": *tightEvery, "reject_every": *rejectEvery, "synchronous": *syncMode,
		"stream": *stream, "p_stall": *pStall, "stall_timeout": stall.String(), "llm_heartbeat": llmHB.String(),
		"model": "fake (research.FakeModel behind an OpenAI-compatible HTTP server)",
	}
	rep.Environment = environment()
	rep.Kills.ByPoint = map[string]int{}
	fmt.Printf("agentgate: dir=%s workflows=%d workers=%d kill-every=%v seed=%d\n", *dir, *nWF, *nWorkers, *killEvery, *seed)

	ss, _, err := store.OpenCluster(dataDir, *shards, store.SQLiteOptions{Synchronous: *syncMode})
	if err != nil {
		return false, err
	}
	store.CloseAll(ss)

	ledger := effector.New(true)
	effURL, stopEff, err := serve(ledger.Handler())
	if err != nil {
		return false, err
	}
	defer stopEff()
	llm := &fakeLLM{rng: rand.New(rand.NewPCG(*seed, 429)), p429: *p429, pStall: *pStall, latency: *latency, billed: map[string]int{}, tokensWF: map[string]int64{}}
	llmURL, stopLLM, err := serve(llm)
	if err != nil {
		return false, err
	}
	defer stopLLM()

	self, err := os.Executable()
	if err != nil {
		return false, err
	}
	exits := make(chan *proc, 64)
	launch := func(p *proc, args ...string) error {
		lf, err := os.Create(filepath.Join(*dir, p.id+".log"))
		if err != nil {
			return err
		}
		p.cmd = exec.Command(self, args...)
		p.cmd.Stdout, p.cmd.Stderr = lf, lf
		if err := p.cmd.Start(); err != nil {
			lf.Close()
			return err
		}
		go func() { _ = p.cmd.Wait(); lf.Close(); exits <- p }()
		return nil
	}

	// Server (not killed here: server crashes are covered by cmd/chaos).
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return false, err
	}
	addr := ln.Addr().String()
	ln.Close()
	srvURL := "http://" + addr
	c := client.New(srvURL)
	srvProc := &proc{id: "server"}
	if err := launch(srvProc, "server", "-data-dir", dataDir, "-addr", addr, "-shards", fmt.Sprint(*shards), "-synchronous", *syncMode); err != nil {
		return false, err
	}
	if err := retry(30*time.Second, func() error { _, err := c.List(context.Background(), api.StatusRunning, 1); return err }); err != nil {
		return false, fmt.Errorf("server did not start: %w", err)
	}

	gen := 0
	workers := make([]*proc, *nWorkers)
	spawn := func(slot int) error {
		gen++
		p := &proc{id: fmt.Sprintf("worker-%d-g%d", slot, gen), slot: slot}
		if err := launch(p, "worker", "-server", srvURL, "-llm", llmURL, "-effector", effURL, "-id", p.id,
			"-seed", fmt.Sprint(*seed*1_000_003+uint64(gen)), "-p-before", fmt.Sprint(*pBefore),
			"-p-after", fmt.Sprint(*pAfter), "-p-wf", fmt.Sprint(*pWF),
			"-stream="+strconv.FormatBool(*stream), "-stall-timeout", stall.String()); err != nil {
			return err
		}
		workers[slot] = p
		rep.Kills.WorkerRuns++
		return nil
	}
	for i := range workers {
		if err := spawn(i); err != nil {
			return false, err
		}
	}

	// Start the workflows and send their human decisions up front: signals
	// are buffered, so each approval is answered the moment it is asked.
	rng := rand.New(rand.NewPCG(*seed, 7))
	ids := make([]string, *nWF)
	approve := make(map[string]bool, *nWF)
	rep.StartedAt = time.Now()
	for i := range ids {
		ids[i] = fmt.Sprintf("rg-%05d", i)
		in := research.Input{
			Question: fmt.Sprintf("topic %d", i), Model: "fake", ApprovalTimeout: time.Hour,
			Call: agent.CallOptions{InitialBackoff: 100 * time.Millisecond, Timeout: *callTO, HeartbeatTimeout: *llmHB},
		}
		tight := *tightEvery > 0 && i%*tightEvery == 0
		if tight {
			in.Limits = agent.Limits{Tokens: 4000 + rng.Int64N(1000)}
			in.TopUps = 2
		}
		approve[ids[i]] = !(*rejectEvery > 0 && i%*rejectEvery == 3)
		err := retry(time.Minute, func() error {
			_, err := c.StartWorkflow(context.Background(), ids[i], research.WorkflowName, taskQueue, in)
			if api.IsCode(err, api.CodeAlreadyStarted) {
				return nil
			}
			return err
		})
		if err != nil {
			return false, fmt.Errorf("start %s: %w", ids[i], err)
		}
		sig := func(name string, d agent.Decision) error {
			return retry(time.Minute, func() error {
				return c.SignalWorkflow(context.Background(), ids[i], agent.ApprovalSignalPrefix+name, d)
			})
		}
		if tight {
			for _, n := range []string{"budget-1", "budget-2"} {
				if err := sig(n, agent.Decision{Approved: true, By: "gate"}); err != nil {
					return false, err
				}
			}
		}
		if err := sig("publish", agent.Decision{Approved: approve[ids[i]], By: "gate"}); err != nil {
			return false, err
		}
	}
	rep.Workflows.Started = *nWF

	jitter := func(d time.Duration) <-chan time.Time {
		if d <= 0 {
			return nil
		}
		return time.After(time.Duration(float64(d) * (0.5 + rng.Float64())))
	}
	killC := jitter(*killEvery)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(*timeout)
	lastPrint := time.Now()
	timedOut := false
loop:
	for {
		select {
		case p := <-exits:
			if p == srvProc {
				rep.Violations = append(rep.Violations, "server exited unexpectedly (see server.log)")
				break loop
			}
			p.exited = true
			if p.external {
				rep.Kills.External++
			} else if p.cmd.ProcessState != nil && p.cmd.ProcessState.ExitCode() == crashExitCode {
				rep.Kills.SelfCrash++
			} else {
				rep.Violations = append(rep.Violations, fmt.Sprintf("worker %s exited unexpectedly (code %d)", p.id, p.cmd.ProcessState.ExitCode()))
			}
			if err := spawn(p.slot); err != nil {
				return false, err
			}
		case <-killC:
			if p := workers[rng.IntN(len(workers))]; !p.exited {
				p.external = true
				_ = p.cmd.Process.Kill()
			}
			killC = jitter(*killEvery)
		case <-tick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			running, err := c.List(ctx, api.StatusRunning, 1<<20)
			cancel()
			if err != nil {
				continue
			}
			if len(running.Runs) == 0 {
				break loop
			}
			if time.Since(lastPrint) > 10*time.Second {
				lastPrint = time.Now()
				fmt.Printf("  t=%5.1fs running=%d kills=%d self_crashes=%d llm_billed=%d\n", time.Since(rep.StartedAt).Seconds(),
					len(running.Runs), rep.Kills.External, rep.Kills.SelfCrash, len(llm.billed))
			}
		case <-deadline:
			timedOut = true
			break loop
		}
	}
	rep.DurationS = time.Since(rep.StartedAt).Seconds()

	// Stop workers, then analyse through the still-running server.
	for _, p := range workers {
		if !p.exited {
			p.external = false
			_ = p.cmd.Process.Kill()
		}
	}
	for live := len(workers); live > 0; {
		if p := <-exits; p != srvProc {
			live--
		}
	}
	if err := analyse(&rep, c, ids, approve, llm, ledger); err != nil {
		return false, err
	}
	_ = srvProc.cmd.Process.Kill()
	<-exits

	// Engine invariants over the data files, with every history replayed.
	shardStores, _, err := store.OpenCluster(dataDir, 0, store.SQLiteOptions{})
	if err != nil {
		return false, err
	}
	w := worker.New(nil, worker.Options{TaskQueue: "verify", WorkerID: "verify"})
	register("", "", false, 0)(w)
	rep.Verify, err = verify.Check(context.Background(), store.AsStores(shardStores), verify.Options{Workflows: w.WorkflowFuncs(), Quiescent: !timedOut})
	store.CloseAll(shardStores)
	if err != nil {
		return false, err
	}
	for _, v := range rep.Verify.Violations {
		rep.Violations = append(rep.Violations, "verify: "+v.String())
	}
	if timedOut {
		rep.Violations = append(rep.Violations, fmt.Sprintf("timed out after %v", *timeout))
	}
	rep.Kills.ByPoint = crashPoints(*dir)
	rep.Pass = len(rep.Violations) == 0

	b, _ := json.MarshalIndent(rep, "", "  ")
	if err := os.WriteFile(filepath.Join(*dir, "report.json"), b, 0o644); err != nil {
		return false, err
	}
	if *out != "" {
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			return false, err
		}
	}
	printSummary(rep)
	return rep.Pass, nil
}

func analyse(rep *Report, c *client.Client, ids []string, approve map[string]bool, llm *fakeLLM, ledger *effector.Ledger) error {
	ctx := context.Background()
	viol := func(format string, a ...any) {
		if len(rep.Violations) < 200 {
			rep.Violations = append(rep.Violations, fmt.Sprintf(format, a...))
		}
	}
	llm.mu.Lock()
	defer llm.mu.Unlock()
	rep.LLM.Requests, rep.LLM.RateLimited, rep.LLM.NoKey, rep.LLM.BilledKeys = llm.requests, llm.limited, llm.noKey, len(llm.billed)
	rep.LLM.Streamed, rep.LLM.Stalled = llm.streamed, llm.stalled
	for k, n := range llm.billed {
		rep.LLM.Billed += n
		rep.LLM.MaxBilledPerKey = max(rep.LLM.MaxBilledPerKey, n)
		if n > 1 {
			viol("llm key %s billed %d times", k, n)
		}
	}
	if llm.noKey > 0 {
		viol("%d LLM requests carried no idempotency key", llm.noKey)
	}
	completedKeys := map[string]bool{}
	for _, id := range ids {
		var info api.RunInfo
		var h api.HistoryResponse
		if err := retry(time.Minute, func() error {
			var err error
			if info, err = c.Describe(ctx, id); err != nil {
				return err
			}
			h, err = c.History(ctx, id)
			return err
		}); err != nil {
			return err
		}
		if info.Status != api.StatusCompleted {
			rep.Workflows.Lost++
			viol("%s ended %s", id, info.Status)
			continue
		}
		rep.Workflows.Completed++
		var out research.Output
		if err := json.Unmarshal(info.Result, &out); err != nil {
			viol("%s: result: %v", id, err)
			continue
		}
		keyBySeq := map[int64]string{}
		for _, e := range h.Events {
			switch {
			case e.Type == api.EventActivityScheduled && e.ActivityName == agent.ActivityLLM:
				keyBySeq[e.Seq] = e.IdempotencyKey
				rep.LLM.ActivitiesSched++
			case e.Type == api.EventActivityCompleted:
				if k, ok := keyBySeq[e.Seq]; ok {
					rep.LLM.ActivitiesDone++
					completedKeys[k] = true
					if llm.billed[k] == 0 {
						rep.LLM.CompletedUnbilled++
						viol("%s: llm activity %s completed but was never billed", id, k)
					}
				}
			case e.Type == api.EventActivityFailed:
				if _, ok := keyBySeq[e.Seq]; ok {
					rep.LLM.ActivitiesFailed++
				}
			}
		}
		billed, spent := llm.tokensWF[id], out.Spent.Tokens
		rep.LLM.BilledTokens += billed
		rep.LLM.LedgerTokens += spent
		switch {
		case spent == billed:
			rep.LLM.LedgerExact++
		case spent > billed:
			rep.LLM.LedgerOver++
		default:
			rep.LLM.LedgerUnder++
			viol("%s: ledger spent %d tokens < provider billed %d", id, spent, billed)
		}
		if out.Limits.Tokens > 0 && len(out.Ledger) > 0 {
			for _, e := range out.Ledger {
				if e.Kind == agent.EntryRaise {
					rep.Workflows.ToppedUp++
					break
				}
			}
		}
		for _, f := range out.Findings {
			if f.Err != "" {
				rep.Workflows.WithErrs++
				break
			}
		}
		effects := ledger.AppliedFor(id + "/publish")
		rep.Publish.Effects += len(effects)
		approved := strings.HasPrefix(out.Decision, "approved")
		if approved != approve[id] {
			viol("%s: decision %q, harness sent approved=%v", id, out.Decision, approve[id])
		}
		switch {
		case approved:
			rep.Workflows.Approved++
			if len(effects) == 0 {
				rep.Publish.Missing++
				viol("%s: approved but not published", id)
			} else if len(effects) > 1 {
				rep.Publish.Duplicates += len(effects) - 1
				viol("%s: published %d times", id, len(effects))
			} else if out.Published != effects[0] {
				viol("%s: output receipt %q != effector %q", id, out.Published, effects[0])
			}
		default:
			rep.Workflows.Rejected++
			if len(effects) > 0 {
				rep.Publish.Unwanted++
				viol("%s: published without approval", id)
			}
		}
	}
	for k := range llm.billed {
		if !completedKeys[k] {
			rep.LLM.BilledNotRecorded++
		}
	}
	rep.Effector = ledger.Stats()
	return nil
}

// ---- helpers ----

func retry(limit time.Duration, fn func() error) error {
	deadline := time.Now().Add(limit)
	for {
		err := fn()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		var ae *api.Error
		if errors.As(err, &ae) && ae.Code != "" && !api.IsCode(err, api.CodeUnavailable) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func serve(h http.Handler) (string, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	s := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = s.Serve(ln) }()
	return "http://" + ln.Addr().String(), func() { _ = s.Close() }, nil
}

// crashPoints counts "CRASH point=X activity=Y" lines in the worker logs.
func crashPoints(dir string) map[string]int {
	out := map[string]int{}
	files, _ := filepath.Glob(filepath.Join(dir, "worker-*.log"))
	for _, f := range files {
		fh, err := os.Open(f)
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(fh)
		for sc.Scan() {
			if rest, ok := strings.CutPrefix(sc.Text(), "CRASH point="); ok {
				out[strings.Replace(rest, " activity=", " ", 1)]++
			}
		}
		fh.Close()
	}
	return out
}

func environment() map[string]any {
	host, _ := os.Hostname()
	_ = host // not recorded: private
	return map[string]any{"goos": runtime.GOOS, "goarch": runtime.GOARCH, "cpus": runtime.NumCPU(), "go": runtime.Version()}
}

func printSummary(r Report) {
	fmt.Printf("\nagentgate: %d workflows in %.1fs, %d worker processes (%d external kills, %d self crashes)\n",
		r.Workflows.Started, r.DurationS, r.Kills.WorkerRuns, r.Kills.External, r.Kills.SelfCrash)
	pts := make([]string, 0, len(r.Kills.ByPoint))
	for k, v := range r.Kills.ByPoint {
		pts = append(pts, fmt.Sprintf("%s=%d", k, v))
	}
	sort.Strings(pts)
	fmt.Printf("  self crashes by point: %s\n", strings.Join(pts, ", "))
	fmt.Printf("  workflows: completed=%d lost=%d approved=%d rejected=%d topped_up=%d with_finding_errors=%d\n",
		r.Workflows.Completed, r.Workflows.Lost, r.Workflows.Approved, r.Workflows.Rejected, r.Workflows.ToppedUp, r.Workflows.WithErrs)
	l := r.LLM
	fmt.Printf("  stream: responses=%d stalled=%d\n", r.LLM.Streamed, r.LLM.Stalled)
	fmt.Printf("  llm: requests=%d 429s=%d billed=%d (keys=%d, max per key=%d) activities sched=%d done=%d failed=%d billed-but-lost=%d\n",
		l.Requests, l.RateLimited, l.Billed, l.BilledKeys, l.MaxBilledPerKey, l.ActivitiesSched, l.ActivitiesDone, l.ActivitiesFailed, l.BilledNotRecorded)
	fmt.Printf("  ledger: billed=%d tokens, ledger spent=%d; per workflow exact=%d over=%d under=%d\n",
		l.BilledTokens, l.LedgerTokens, l.LedgerExact, l.LedgerOver, l.LedgerUnder)
	fmt.Printf("  publish: effects=%d duplicates=%d missing=%d unwanted=%d; effector dedup_hits=%d duplicate_effects=%d\n",
		r.Publish.Effects, r.Publish.Duplicates, r.Publish.Missing, r.Publish.Unwanted, r.Effector.DedupHits, len(r.Effector.DuplicateEffects))
	fmt.Printf("  verify: runs=%d replayed=%d violations=%d\n", r.Verify.Runs, r.Verify.Replayed, len(r.Verify.Violations))
	for i, v := range r.Violations {
		if i == 20 {
			fmt.Printf("  ... %d more\n", len(r.Violations)-20)
			break
		}
		fmt.Println("  VIOLATION:", v)
	}
	if r.Pass {
		fmt.Println("PASS")
	} else {
		fmt.Println("FAIL")
	}
}
