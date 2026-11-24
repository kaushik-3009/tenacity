package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/examples/research"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/agent/openrouter"
	"github.com/kaushik-3009/tenacity/sdk/client"
)

// runDrill runs one research question on a real model with its own server
// and worker processes, and hard-kills them at a chosen phase of the agent:
//
//	plan      the worker, while the planning LLM call is in flight
//	tool      the worker, while a Wikipedia tool call is in flight
//	synth     the worker, while the synthesis LLM call is in flight
//	approval  the worker and the server, while the run waits for a human
//	none      no kill (baseline)
//
// The killed processes are restarted on the same data dir; every approval
// is then granted by "drill". The OpenRouter key is read from $OPENROUTER_API_KEY
// or the -env file and passed only to the worker's environment.
func runDrill(args []string) error {
	fs := flag.NewFlagSet("drill", flag.ExitOnError)
	phase := fs.String("phase", "none", "plan | tool | synth | approval | none")
	q := fs.String("q", "", "research question (required)")
	id := fs.String("id", "", "workflow id (default drill-<phase>)")
	dir := fs.String("dir", "", "working dir for data and logs (required)")
	model := fs.String("model", defaultModel, "model ID")
	tenacityBin := fs.String("tenacity", filepath.Join("bin", "tenacity.exe"), "tenacity binary (runs the server)")
	envFile := fs.String("env", ".env", "file with OPENROUTER_API_KEY=... (used if the variable is unset)")
	callTimeout := fs.Duration("call-timeout", time.Minute, "LLM activity start-to-close timeout (bounds detection of a killed call)")
	killAfter := fs.Duration("kill-after", 2*time.Second, "delay after the phase's activity is scheduled (plan, synth)")
	down := fs.Duration("down", 3*time.Second, "how long killed processes stay down")
	microUSD := fs.Int64("micro-usd", 500_000, "dollar budget")
	timeout := fs.Duration("timeout", 20*time.Minute, "give up after this long")
	fake := fs.Bool("fake", false, "rehearse offline: fake model and pages, no key, no network")
	llmHeartbeat := fs.Duration("llm-heartbeat", 10*time.Second, "heartbeat timeout of model calls (0 = none: a killed call waits for -call-timeout)")
	stream := fs.Bool("stream", true, "workers stream model responses (ADR-0022)")
	_ = fs.Parse(args)
	if *q == "" || *dir == "" {
		return errors.New("-q and -dir are required")
	}
	if *id == "" {
		*id = "drill-" + *phase
	}
	key := os.Getenv("OPENROUTER_API_KEY")
	if key == "" && !*fake {
		key = readEnvKey(*envFile, "OPENROUTER_API_KEY")
	}
	if key == "" && !*fake {
		return errors.New("OPENROUTER_API_KEY not set and not in " + *envFile)
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	addr := ln.Addr().String()
	ln.Close()
	srvURL := "http://" + addr
	c := client.New(srvURL)
	t0 := time.Now()
	logf := func(format string, a ...any) {
		fmt.Printf("[%6.1fs] %s\n", time.Since(t0).Seconds(), fmt.Sprintf(format, a...))
	}

	gen := 0
	var wkDone chan struct{} // closed when the current worker exits
	start := func(name string, env []string, bin string, args ...string) (*exec.Cmd, error) {
		gen++
		lf, err := os.Create(filepath.Join(*dir, fmt.Sprintf("%s-%d.log", name, gen)))
		if err != nil {
			return nil, err
		}
		cmd := exec.Command(bin, args...)
		cmd.Stdout, cmd.Stderr, cmd.Env = lf, lf, env
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); lf.Close(); close(done) }()
		if name == "worker" {
			wkDone = done
		}
		return cmd, nil
	}
	baseEnv := os.Environ()
	startServer := func() (*exec.Cmd, error) {
		cmd, err := start("server", baseEnv, *tenacityBin, "server", "-data-dir", filepath.Join(*dir, "data"), "-addr", addr, "-poll-timeout", "5s")
		if err != nil {
			return nil, err
		}
		for dl := time.Now().Add(30 * time.Second); time.Now().Before(dl); time.Sleep(50 * time.Millisecond) {
			if _, err := c.List(context.Background(), api.StatusRunning, 1); err == nil {
				return cmd, nil
			}
		}
		return nil, errors.New("server did not come up")
	}
	startWorker := func(crashAfter string) (*exec.Cmd, error) {
		env := baseEnv
		if crashAfter != "" {
			env = append(env, "TENACITY_CRASH_AFTER="+crashAfter)
		}
		wargs := []string{"worker", "-server", srvURL, "-fallbacks", "", "-out", filepath.Join(*dir, "reports"), "-stream=" + strconv.FormatBool(*stream)}
		if *fake {
			return start("worker", env, self, append(wargs, "-fake")...)
		}
		return start("worker", append(env, "OPENROUTER_API_KEY="+key), self, wargs...)
	}
	srv, err := startServer()
	if err != nil {
		return err
	}
	// Tool calls are too fast to hit from outside: the worker kills itself
	// right after the first Wikipedia search ran, before reporting it.
	crashAfter := ""
	if *phase == "tool" {
		crashAfter = research.ActivitySearch
	}
	wk, err := startWorker(crashAfter)
	if err != nil {
		return err
	}
	defer func() { _ = wk.Process.Kill(); _ = srv.Process.Kill() }()

	ctx := context.Background()
	var prices map[string]agent.Price
	if *fake {
		*microUSD = 0
	} else if prices, err = openrouter.Prices(ctx, "", *model); err != nil {
		return err
	}
	in := research.Input{Question: *q, Model: *model, Limits: agent.Limits{Tokens: 150_000, MicroUSD: *microUSD},
		Prices: prices, ReasoningTokens: 3000, Call: agent.CallOptions{Timeout: *callTimeout, HeartbeatTimeout: *llmHeartbeat}}
	if _, err := c.StartWorkflow(ctx, *id, research.WorkflowName, "default", in); err != nil {
		return err
	}
	logf("started %s, phase=%s, model=%s", *id, *phase, *model)

	killed := *phase == "none"
	var killAt time.Time
	var trigger time.Time
	answered := map[string]bool{}
	deadline := time.Now().Add(*timeout)
	var info api.RunInfo
	for {
		if time.Now().After(deadline) {
			return errors.New("timed out")
		}
		info, err = c.Describe(ctx, *id)
		if err == nil && info.Status != api.StatusRunning {
			break
		}
		h, err := c.History(ctx, *id)
		if err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		open := inFlight(h.Events)
		if !killed {
			hit := false
			switch *phase {
			case "plan", "synth":
				marker := map[string]string{"plan": "research planner", "synth": "Write a concise report"}[*phase]
				for _, e := range open {
					if e.ActivityName == agent.ActivityLLM && strings.Contains(string(e.Input), marker) {
						if trigger.IsZero() {
							trigger = time.Now()
						}
						hit = time.Since(trigger) >= *killAfter
					}
				}
			case "tool":
				select {
				case <-wkDone:
					hit = true
				default:
				}
			case "approval":
				for _, p := range agent.PendingApprovals(h.Events, time.Now()) {
					hit = hit || p.ID == "publish"
				}
			}
			if !hit && *phase != "approval" {
				for _, p := range agent.PendingApprovals(h.Events, time.Now()) {
					if p.ID == "publish" {
						return errors.New("the run reached the publish approval without hitting phase " + *phase)
					}
				}
			}
			if hit {
				killAt = time.Now()
				_ = wk.Process.Kill()
				what := "worker"
				if *phase == "tool" {
					what = "worker (self-crash after " + research.ActivitySearch + " ran, before reporting)"
				}
				if *phase == "approval" {
					_ = srv.Process.Kill()
					what = "worker and server"
				}
				var names []string
				for _, e := range open {
					names = append(names, fmt.Sprintf("%s(seq=%d)", e.ActivityName, e.Seq))
				}
				logf("KILL %s (hard); in flight per history: %s", what, strings.Join(names, ", "))
				time.Sleep(*down)
				if *phase == "approval" {
					if srv, err = startServer(); err != nil {
						return err
					}
				}
				if wk, err = startWorker(""); err != nil {
					return err
				}
				logf("restarted %s after %v down", what, *down)
				killed = true
				continue
			}
		}
		if killed {
			for _, p := range agent.PendingApprovals(h.Events, time.Now()) {
				if answered[p.ID] {
					continue
				}
				answered[p.ID] = true
				logf("approving %q", p.ID)
				if err := c.SignalWorkflow(ctx, *id, agent.ApprovalSignalPrefix+p.ID, agent.Decision{Approved: true, By: "drill"}); err != nil {
					return err
				}
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	logf("run closed: %s", info.Status)

	h, err := c.History(ctx, *id)
	if err != nil {
		return err
	}
	raw, _ := json.MarshalIndent(h, "", "  ")
	if err := os.WriteFile(filepath.Join(*dir, "history-"+*id+".json"), raw, 0o644); err != nil {
		return err
	}
	summarise(h.Events, killAt)
	return printResult(info)
}

// inFlight returns the scheduled activities without a final result.
func inFlight(events []api.Event) []api.Event {
	open := map[int64]api.Event{}
	for _, e := range events {
		switch e.Type {
		case api.EventActivityScheduled:
			open[e.Seq] = e
		case api.EventActivityCompleted, api.EventActivityFailed:
			delete(open, e.Seq)
		}
	}
	out := make([]api.Event, 0, len(open))
	for _, e := range open {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

// summarise prints what history says about LLM calls and recovery.
func summarise(events []api.Event, killAt time.Time) {
	name := map[int64]string{}
	var sched, done, failed, attemptFails int
	reasons := map[string]int{}
	var firstAfterKill time.Time
	for _, e := range events {
		switch e.Type {
		case api.EventActivityScheduled:
			name[e.Seq] = e.ActivityName
			if e.ActivityName == agent.ActivityLLM {
				sched++
			}
		case api.EventActivityCompleted:
			if name[e.Seq] == agent.ActivityLLM {
				done++
			}
		case api.EventActivityFailed, api.EventActivityAttemptFailed:
			if e.Type == api.EventActivityFailed && name[e.Seq] == agent.ActivityLLM {
				failed++
			}
			if e.Type == api.EventActivityAttemptFailed {
				attemptFails++
			}
			if e.Failure != nil {
				reasons[fmt.Sprintf("%s %s: %.60s", name[e.Seq], e.Type, e.Failure.Message)]++
			}
		}
		if !killAt.IsZero() && firstAfterKill.IsZero() && e.Time.After(killAt) &&
			(e.Type == api.EventActivityCompleted || e.Type == api.EventActivityFailed || e.Type == api.EventActivityAttemptFailed) {
			firstAfterKill = e.Time
		}
	}
	fmt.Printf("\nhistory: %d events; LLM activities scheduled=%d completed=%d failed=%d; activity attempt failures=%d\n", len(events), sched, done, failed, attemptFails)
	keys := make([]string, 0, len(reasons))
	for k := range reasons {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("  %dx %s\n", reasons[k], k)
	}
	if !firstAfterKill.IsZero() {
		fmt.Printf("first activity result after the kill: +%.1fs\n", firstAfterKill.Sub(killAt).Seconds())
	}
}

// readEnvKey reads one KEY=value line from a dotenv file.
func readEnvKey(path, key string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, ok := strings.Cut(strings.TrimSpace(sc.Text()), "=")
		if ok && strings.TrimSpace(k) == key {
			return strings.Trim(strings.TrimSpace(v), `"'`)
		}
	}
	return ""
}
