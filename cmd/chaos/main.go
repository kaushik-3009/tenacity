// Command chaos is the M2 crash-safety harness.
//
// It runs the Tenacity server and a mock effector in-process, spawns worker
// processes, starts N agent workflows, and keeps killing workers (external
// TerminateProcess/SIGKILL at random times, plus in-process crash hooks at
// chosen points, including after a side effect but before its result is
// recorded). When every workflow has closed it checks:
//
//   - every workflow completed (lost = 0)
//   - every logical side effect applied exactly once (duplicates = 0, missing = 0)
//   - history invariants I1-I4, I7, I9 over the whole store
//   - recovery time for every task a dead worker was holding
//
// and writes a JSON report. Exit status 1 if any check fails.
//
//	go run ./cmd/chaos -workflows 200 -workers 4 -kill-every 1s -seed 1
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	"tenacity/api"
	"tenacity/internal/chaosapp"
	"tenacity/internal/clock"
	"tenacity/internal/effector"
	"tenacity/internal/server"
	"tenacity/internal/store"
	"tenacity/internal/verify"
	"tenacity/sdk/worker"
)

func main() {
	var err error
	if len(os.Args) > 1 && os.Args[1] == "worker" {
		err = runWorker(os.Args[2:])
	} else {
		args := os.Args[1:]
		if len(args) > 0 && args[0] == "run" {
			args = args[1:]
		}
		var pass bool
		pass, err = runChaos(args)
		if err == nil && !pass {
			os.Exit(1)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
}

// Config is recorded verbatim in the report.
type Config struct {
	Workflows           int     `json:"workflows"`
	Workers             int     `json:"workers"`
	KillEveryMs         float64 `json:"kill_every_ms"` // mean; actual interval uniform in [0.5x, 1.5x]
	Seed                uint64  `json:"seed"`
	PBefore             float64 `json:"p_crash_before_activity"`
	PAfter              float64 `json:"p_crash_after_activity"`
	PWF                 float64 `json:"p_crash_before_wf_complete"`
	HeartbeatTimeoutMs  float64 `json:"activity_heartbeat_timeout_ms"`
	StartToCloseMs      float64 `json:"activity_start_to_close_ms"`
	WorkflowTaskTOMs    float64 `json:"workflow_task_timeout_ms"`
	RetryInitialMs      float64 `json:"retry_initial_ms"`
	RetryMaxMs          float64 `json:"retry_max_ms"`
	ReaperIntervalMs    float64 `json:"reaper_interval_ms"`
	Dedup               bool    `json:"effector_dedup"`
	SQLiteSynchronous   string  `json:"sqlite_synchronous"`
	DataDir             string  `json:"data_dir"`
	Shards              int     `json:"shards"`
	TimeoutS            float64 `json:"timeout_s"`
	StartWorkflowsAtT0  bool    `json:"start_all_workflows_at_t0"`
	OrphanSweepDelayMs  float64 `json:"orphan_second_sweep_ms"`
	WorkerWorkflowPoll  int     `json:"worker_workflow_pollers"`
	WorkerActivityPolls int     `json:"worker_activity_pollers"`
}

type proc struct {
	slot, gen int
	id        string
	cmd       *exec.Cmd
	logPath   string
	exited    bool
	external  bool
	killedAt  time.Time
}

type exitEvent struct {
	p  *proc
	at time.Time
}

// Orphan is a task a dead worker was holding.
type Orphan struct {
	WorkerID string         `json:"worker_id"`
	Cause    string         `json:"cause"` // external_kill | self_crash
	KillAt   time.Time      `json:"kill_at"`
	Task     api.LeasedTask `json:"task"`
	// Filled by analysis.
	DetectMs   *float64 `json:"detect_ms,omitempty"`  // activity: lease-expiry event - kill
	RecoverMs  *float64 `json:"recover_ms,omitempty"` // task finished by someone else - kill
	Unresolved bool     `json:"unresolved,omitempty"` // never finished
}

// Dist is a latency distribution in milliseconds.
type Dist struct {
	N    int     `json:"n"`
	Min  float64 `json:"min_ms"`
	P50  float64 `json:"p50_ms"`
	P90  float64 `json:"p90_ms"`
	P99  float64 `json:"p99_ms"`
	Max  float64 `json:"max_ms"`
	Mean float64 `json:"mean_ms"`
}

// CountDist is a distribution of counts (no unit).
type CountDist struct {
	N    int     `json:"samples"`
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	Max  float64 `json:"max"`
	Mean float64 `json:"mean"`
}

func countDist(xs []float64) CountDist {
	d := dist(xs)
	return CountDist{N: d.N, P50: d.P50, P90: d.P90, Max: d.Max, Mean: d.Mean}
}

func dist(xs []float64) Dist {
	if len(xs) == 0 {
		return Dist{}
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	rank := func(p float64) float64 { // nearest-rank percentile
		i := int(math.Ceil(p*float64(len(s)))) - 1
		return s[max(i, 0)]
	}
	sum := 0.0
	for _, x := range s {
		sum += x
	}
	return Dist{N: len(s), Min: s[0], P50: rank(0.50), P90: rank(0.90), P99: rank(0.99), Max: s[len(s)-1], Mean: sum / float64(len(s))}
}

// Report is the harness output.
type Report struct {
	Pass        bool           `json:"pass"`
	Failures    []string       `json:"failures"`
	Config      Config         `json:"config"`
	Environment map[string]any `json:"environment"`
	StartedAt   time.Time      `json:"started_at"`
	DurationS   float64        `json:"duration_s"`
	Workflows   struct {
		Started   int `json:"started"`
		Completed int `json:"completed"`
		Failed    int `json:"failed"`
		Lost      int `json:"lost"` // still RUNNING at the end
	} `json:"workflows"`
	Kills struct {
		External   int            `json:"external"`
		SelfCrash  int            `json:"self_crash"`
		ByPoint    map[string]int `json:"self_crash_by_point"`
		WorkerRuns int            `json:"worker_processes_started"`
	} `json:"kills"`
	Effects struct {
		effector.Stats
		ExpectedLogical int      `json:"expected_logical_effects"`
		Missing         []string `json:"missing_effects"`
		ReceiptMismatch []string `json:"receipt_mismatches"`
	} `json:"effects"`
	Orphans struct {
		Total      int `json:"total"`
		Activity   int `json:"activity"`
		Workflow   int `json:"workflow"`
		Unresolved int `json:"unresolved"`
	} `json:"orphans"`
	RecoveryAll Dist `json:"recovery_all"`
	// Ready (visible, unleased) tasks in the dispatch index, sampled every
	// 200ms; queue wait after detection grows with this backlog.
	BacklogActivity  CountDist     `json:"backlog_activity_ready_tasks"`
	BacklogWorkflow  CountDist     `json:"backlog_workflow_ready_tasks"`
	RecoveryActivity Dist          `json:"recovery_activity_tasks"`
	RecoveryWorkflow Dist          `json:"recovery_workflow_tasks"`
	DetectActivity   Dist          `json:"detection_activity_tasks"`
	Verify           verify.Report `json:"verify"`
	OrphanDetails    []Orphan      `json:"orphan_details"`
}

func runChaos(args []string) (bool, error) {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	nWF := fs.Int("workflows", 200, "number of agent workflows")
	nWorkers := fs.Int("workers", 4, "worker processes kept alive")
	killEvery := fs.Duration("kill-every", time.Second, "mean interval between external kills (0 = none)")
	seed := fs.Uint64("seed", 1, "seed for kill schedule and crash hooks")
	pBefore := fs.Float64("p-before", 0.005, "per-activity crash probability before running it")
	pAfter := fs.Float64("p-after", 0.01, "per-activity crash probability after it ran, before reporting (F3)")
	pWF := fs.Float64("p-wf", 0.005, "per-workflow-task crash probability before completing it")
	hb := fs.Duration("heartbeat", time.Second, "activity heartbeat timeout")
	stc := fs.Duration("start-to-close", 10*time.Second, "activity start-to-close timeout")
	wftTO := fs.Duration("workflow-task-timeout", 2*time.Second, "workflow task lease")
	retryInit := fs.Duration("retry-initial", 200*time.Millisecond, "activity retry initial interval")
	retryMax := fs.Duration("retry-max", 2*time.Second, "activity retry max interval")
	noDedup := fs.Bool("no-dedup", false, "NEGATIVE CONTROL: effector ignores idempotency keys; the run must report duplicates")
	dir := fs.String("dir", "", "working directory for DB, logs, report (default: new temp dir)")
	out := fs.String("out", "", "also write the report JSON here")
	timeout := fs.Duration("timeout", 10*time.Minute, "give up after this long")
	syncMode := fs.String("synchronous", "FULL", "SQLite synchronous pragma")
	nShards := fs.Int("shards", 4, "shard count")
	_ = fs.Parse(args)

	if *dir == "" {
		d, err := os.MkdirTemp("", "tenacity-chaos-*")
		if err != nil {
			return false, err
		}
		*dir = d
	} else if err := os.MkdirAll(*dir, 0o755); err != nil {
		return false, err
	}
	cfg := Config{
		Workflows: *nWF, Workers: *nWorkers, KillEveryMs: ms(*killEvery), Seed: *seed,
		PBefore: *pBefore, PAfter: *pAfter, PWF: *pWF,
		HeartbeatTimeoutMs: ms(*hb), StartToCloseMs: ms(*stc), WorkflowTaskTOMs: ms(*wftTO),
		RetryInitialMs: ms(*retryInit), RetryMaxMs: ms(*retryMax), ReaperIntervalMs: 100,
		Dedup: !*noDedup, SQLiteSynchronous: *syncMode, DataDir: filepath.Join(*dir, "data"), Shards: *nShards,
		TimeoutS: timeout.Seconds(), StartWorkflowsAtT0: true, OrphanSweepDelayMs: 500,
		WorkerWorkflowPoll: 2, WorkerActivityPolls: 8,
	}
	fmt.Printf("chaos: dir=%s workflows=%d workers=%d kill-every=%v seed=%d dedup=%v\n", *dir, *nWF, *nWorkers, *killEvery, *seed, !*noDedup)

	shards, _, err := store.OpenCluster(cfg.DataDir, *nShards, store.SQLiteOptions{Synchronous: *syncMode})
	if err != nil {
		return false, err
	}
	defer store.CloseAll(shards)
	serverLog, err := os.Create(filepath.Join(*dir, "server.log"))
	if err != nil {
		return false, err
	}
	defer serverLog.Close()
	scfg := server.DefaultConfig()
	scfg.PollTimeout = 5 * time.Second
	scfg.WorkflowTaskTimeout = *wftTO
	scfg.ReaperInterval = 100 * time.Millisecond
	scfg.Seed = int64(*seed)
	scfg.Logger = slog.New(slog.NewTextHandler(serverLog, &slog.HandlerOptions{Level: slog.LevelWarn}))
	svc := server.New(store.AsStores(shards), clock.Real{}, scfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go svc.RunReaper(ctx)
	go svc.RunTaskScanner(ctx)
	go svc.RunTimers(ctx)
	srvURL, stopSrv, err := serve(svc.Handler())
	if err != nil {
		return false, err
	}
	defer stopSrv()
	ledger := effector.New(!*noDedup)
	effURL, stopEff, err := serve(ledger.Handler())
	if err != nil {
		return false, err
	}
	defer stopEff()

	self, err := os.Executable()
	if err != nil {
		return false, err
	}
	rng := rand.New(rand.NewPCG(*seed, 1))
	exits := make(chan exitEvent, 256)
	gens := make([]int, *nWorkers)
	procs := make([]*proc, *nWorkers)
	var rep Report
	rep.Kills.ByPoint = map[string]int{}
	spawn := func(slot int) (*proc, error) {
		gens[slot]++
		p := &proc{slot: slot, gen: gens[slot], id: fmt.Sprintf("w%d-g%d", slot, gens[slot])}
		p.logPath = filepath.Join(*dir, "worker-"+p.id+".log")
		lf, err := os.Create(p.logPath)
		if err != nil {
			return nil, err
		}
		p.cmd = exec.Command(self, "worker",
			"-server", srvURL, "-effector", effURL, "-id", p.id,
			"-seed", fmt.Sprint(*seed*1_000_003+uint64(slot)*1_009+uint64(p.gen)),
			"-p-before", fmt.Sprint(*pBefore), "-p-after", fmt.Sprint(*pAfter), "-p-wf", fmt.Sprint(*pWF))
		p.cmd.Stdout, p.cmd.Stderr = lf, lf
		if err := p.cmd.Start(); err != nil {
			lf.Close()
			return nil, err
		}
		rep.Kills.WorkerRuns++
		go func() {
			_ = p.cmd.Wait()
			lf.Close()
			exits <- exitEvent{p: p, at: time.Now()}
		}()
		return p, nil
	}
	for i := range procs {
		if procs[i], err = spawn(i); err != nil {
			return false, err
		}
	}

	input, _ := json.Marshal(chaosapp.Input{HeartbeatTimeout: *hb, StartToCloseTimeout: *stc, RetryInitial: *retryInit, RetryMax: *retryMax})
	rep.StartedAt = time.Now()
	for i := 0; i < *nWF; i++ {
		if _, err := svc.StartWorkflow(ctx, api.StartWorkflowRequest{
			WorkflowID: fmt.Sprintf("agent-%05d", i), WorkflowType: chaosapp.WorkflowType,
			TaskQueue: chaosapp.TaskQueue, Input: input,
		}); err != nil {
			return false, err
		}
	}
	rep.Workflows.Started = *nWF

	var (
		orphanMu sync.Mutex
		orphans  []Orphan
		seen     = map[[2]int64]bool{}
		sweeps   sync.WaitGroup
	)
	collect := func(workerID, cause string, killAt time.Time) {
		lts, err := svc.LeasedTasks(context.Background(), workerID)
		if err != nil {
			fmt.Fprintln(os.Stderr, "leased tasks:", err)
			return
		}
		orphanMu.Lock()
		defer orphanMu.Unlock()
		for _, t := range lts {
			k := [2]int64{t.TaskID, int64(t.Attempt)}
			if !seen[k] {
				seen[k] = true
				orphans = append(orphans, Orphan{WorkerID: workerID, Cause: cause, KillAt: killAt, Task: t})
			}
		}
	}

	nextKill := func() <-chan time.Time {
		if *killEvery <= 0 {
			return nil
		}
		return time.After(time.Duration(float64(*killEvery) * (0.5 + rng.Float64())))
	}
	killC := nextKill()
	statusT := time.NewTicker(200 * time.Millisecond)
	defer statusT.Stop()
	var backlogAct, backlogWF []float64
	deadline := time.After(*timeout)
	lastProgress := time.Now()
	timedOut := false

loop:
	for {
		select {
		case ev := <-exits:
			p := ev.p
			p.exited = true
			cause, killAt := "self_crash", ev.at
			if p.external {
				cause, killAt = "external_kill", p.killedAt
				rep.Kills.External++
			} else {
				rep.Kills.SelfCrash++
			}
			collect(p.id, cause, killAt)
			sweeps.Add(1)
			go func(id string) { // catch leases granted to the dead worker in flight
				defer sweeps.Done()
				time.Sleep(500 * time.Millisecond)
				collect(id, cause, killAt)
			}(p.id)
			np, err := spawn(p.slot)
			if err != nil {
				return false, err
			}
			procs[p.slot] = np
		case <-killC:
			p := procs[rng.IntN(len(procs))]
			if !p.exited {
				p.killedAt = time.Now()
				if err := p.cmd.Process.Kill(); err == nil {
					p.external = true
				}
			}
			killC = nextKill()
		case <-statusT.C:
			backlogAct = append(backlogAct, float64(svc.MatcherStats(store.KindActivity, chaosapp.TaskQueue).Ready))
			backlogWF = append(backlogWF, float64(svc.MatcherStats(store.KindWorkflow, chaosapp.TaskQueue).Ready))
			running, err := svc.List(ctx, api.StatusRunning, 1)
			if err != nil {
				return false, err
			}
			if len(running.Runs) == 0 {
				break loop
			}
			if time.Since(lastProgress) > 10*time.Second {
				lastProgress = time.Now()
				all, _ := svc.List(ctx, api.StatusRunning, 1<<20)
				fmt.Printf("  t=%5.1fs running=%d external_kills=%d self_crashes=%d\n", time.Since(rep.StartedAt).Seconds(), len(all.Runs), rep.Kills.External, rep.Kills.SelfCrash)
			}
		case <-deadline:
			timedOut = true
			break loop
		}
	}
	rep.DurationS = time.Since(rep.StartedAt).Seconds()

	// Shut down workers (not counted as kills).
	live := 0
	for _, p := range procs {
		if !p.exited {
			live++
			_ = p.cmd.Process.Kill()
		}
	}
	for live > 0 {
		ev := <-exits
		for _, p := range procs {
			if p == ev.p {
				live--
			}
		}
	}
	sweeps.Wait()

	// ---- analysis ----
	rep.Config = cfg
	rep.Environment = environment()
	rep.Failures = []string{}
	fail := func(format string, a ...any) { rep.Failures = append(rep.Failures, fmt.Sprintf(format, a...)) }
	if timedOut {
		fail("timed out after %v", *timeout)
	}

	listed, err := svc.List(ctx, "", 1<<30)
	if err != nil {
		return false, err
	}
	hist := map[string][]api.Event{}
	runs := listed.Runs
	for _, r := range runs {
		switch r.Status {
		case api.StatusCompleted:
			rep.Workflows.Completed++
		case api.StatusFailed:
			rep.Workflows.Failed++
			fail("workflow %s FAILED: %v", r.WorkflowID, r.Failure)
		default:
			rep.Workflows.Lost++
		}
		h, err := shards[store.ShardOf(r.WorkflowID, len(shards))].ReadHistory(ctx, r.RunID)
		if err != nil {
			return false, err
		}
		hist[r.RunID] = h
		// Every logical effect of a completed workflow applied exactly once,
		// and the receipt the workflow recorded is the one the effector issued.
		if r.Status == api.StatusCompleted {
			var res chaosapp.Result
			_ = json.Unmarshal(r.Result, &res)
			for i, lid := range chaosapp.LogicalEffects(r.WorkflowID) {
				rep.Effects.ExpectedLogical++
				got := ledger.AppliedFor(lid)
				if len(got) == 0 {
					rep.Effects.Missing = append(rep.Effects.Missing, lid)
					continue
				}
				recorded := []string{res.EmailReceipt, res.ChargeReceipt}[i]
				if len(got) == 1 && got[0] != recorded {
					rep.Effects.ReceiptMismatch = append(rep.Effects.ReceiptMismatch, fmt.Sprintf("%s: recorded %s, applied %s", lid, recorded, got[0]))
				}
			}
		}
	}
	if rep.Workflows.Lost > 0 {
		fail("%d workflows still RUNNING (lost)", rep.Workflows.Lost)
	}
	rep.Effects.Stats = ledger.Stats()
	if n := len(rep.Effects.DuplicateEffects); n > 0 {
		fail("%d logical side effects applied more than once", n)
	}
	if n := len(rep.Effects.Missing); n > 0 {
		fail("%d logical side effects of completed workflows never applied", n)
	}
	if n := len(rep.Effects.ReceiptMismatch); n > 0 {
		fail("%d recorded receipts differ from the applied effect", n)
	}

	// Recovery: when did someone else finish each orphaned task?
	var all, act, wft, det []float64
	for i := range orphans {
		o := &orphans[i]
		h := hist[o.Task.RunID]
		if o.Task.Kind == "ACTIVITY" {
			rep.Orphans.Activity++
			for _, ev := range h {
				if ev.Seq != o.Task.Seq || ev.Time.Before(o.KillAt) {
					continue
				}
				if o.DetectMs == nil && ev.Type == api.EventActivityAttemptFailed && ev.Attempt == o.Task.Attempt {
					o.DetectMs = ptr(ms(ev.Time.Sub(o.KillAt)))
				}
				if ev.Type == api.EventActivityCompleted || ev.Type == api.EventActivityFailed {
					o.RecoverMs = ptr(ms(ev.Time.Sub(o.KillAt)))
					break
				}
			}
		} else {
			rep.Orphans.Workflow++
			for _, ev := range h {
				if ev.Type == api.EventWorkflowTaskCompleted && ev.Time.After(o.KillAt) {
					o.RecoverMs = ptr(ms(ev.Time.Sub(o.KillAt)))
					break
				}
			}
		}
		if o.RecoverMs == nil {
			o.Unresolved = true
			rep.Orphans.Unresolved++
			continue
		}
		all = append(all, *o.RecoverMs)
		if o.Task.Kind == "ACTIVITY" {
			act = append(act, *o.RecoverMs)
			if o.DetectMs != nil {
				det = append(det, *o.DetectMs)
			}
		} else {
			wft = append(wft, *o.RecoverMs)
		}
	}
	rep.Orphans.Total = len(orphans)
	if rep.Orphans.Unresolved > 0 {
		fail("%d orphaned tasks never finished", rep.Orphans.Unresolved)
	}
	rep.RecoveryAll, rep.RecoveryActivity, rep.RecoveryWorkflow, rep.DetectActivity = dist(all), dist(act), dist(wft), dist(det)
	rep.OrphanDetails = orphans
	rep.BacklogActivity, rep.BacklogWorkflow = countDist(backlogAct), countDist(backlogWF)

	// Invariants over the whole store, with replay of every history.
	w := worker.New(nil, worker.Options{TaskQueue: "verify", WorkerID: "verify"})
	chaosapp.Register(w, "")
	rep.Verify, err = verify.Check(ctx, store.AsStores(shards), verify.Options{Workflows: w.WorkflowFuncs(), Quiescent: !timedOut})
	if err != nil {
		return false, err
	}
	if !rep.Verify.OK() {
		fail("%d history invariant violations", len(rep.Verify.Violations))
	}

	rep.Kills.ByPoint = crashPoints(*dir)
	rep.Pass = len(rep.Failures) == 0

	b, _ := json.MarshalIndent(rep, "", "  ")
	reportPath := filepath.Join(*dir, "report.json")
	if err := os.WriteFile(reportPath, b, 0o644); err != nil {
		return false, err
	}
	if *out != "" {
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			return false, err
		}
	}
	printSummary(rep, reportPath)
	return rep.Pass, nil
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
func ptr[T any](v T) *T          { return &v }

func serve(h http.Handler) (string, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	return "http://" + ln.Addr().String(), func() { _ = srv.Close() }, nil
}

// crashPoints counts "CRASH point=..." lines in worker logs.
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
			line := sc.Text()
			if rest, ok := strings.CutPrefix(line, "CRASH point="); ok {
				out[strings.Fields(rest)[0]]++
			}
		}
		fh.Close()
	}
	return out
}

func environment() map[string]any {
	env := map[string]any{
		"goos": runtime.GOOS, "goarch": runtime.GOARCH, "go": runtime.Version(),
		"num_cpu": runtime.NumCPU(), "gomaxprocs": runtime.GOMAXPROCS(0),
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" || s.Key == "vcs.modified" {
				env[s.Key] = s.Value
			}
		}
	}
	if _, ok := env["vcs.revision"]; !ok {
		if out, err := exec.Command("git", "rev-parse", "HEAD").Output(); err == nil {
			env["git_head"] = strings.TrimSpace(string(out))
		}
		if out, err := exec.Command("git", "status", "--porcelain").Output(); err == nil {
			env["git_dirty"] = len(strings.TrimSpace(string(out))) > 0
		}
	}
	if h, err := os.Hostname(); err == nil {
		env["hostname"] = h
	}
	return env
}

func printSummary(r Report, path string) {
	pf := func(format string, a ...any) { fmt.Printf(format+"\n", a...) }
	pf("")
	pf("==== chaos report ====")
	pf("duration            %.1fs", r.DurationS)
	pf("workflows           started=%d completed=%d failed=%d lost=%d", r.Workflows.Started, r.Workflows.Completed, r.Workflows.Failed, r.Workflows.Lost)
	pf("worker deaths       external_kills=%d self_crashes=%d %v (worker processes started=%d)", r.Kills.External, r.Kills.SelfCrash, r.Kills.ByPoint, r.Kills.WorkerRuns)
	pf("side effects        dedup=%v requests=%d applied=%d dedup_hits=%d expected=%d duplicates=%d missing=%d receipt_mismatch=%d",
		r.Effects.Dedup, r.Effects.Requests, r.Effects.Applied, r.Effects.DedupHits, r.Effects.ExpectedLogical,
		len(r.Effects.DuplicateEffects), len(r.Effects.Missing), len(r.Effects.ReceiptMismatch))
	pf("orphaned tasks      total=%d activity=%d workflow=%d unresolved=%d", r.Orphans.Total, r.Orphans.Activity, r.Orphans.Workflow, r.Orphans.Unresolved)
	pd := func(name string, d Dist) {
		pf("%-19s n=%d p50=%.0fms p90=%.0fms p99=%.0fms max=%.0fms mean=%.0fms", name, d.N, d.P50, d.P90, d.P99, d.Max, d.Mean)
	}
	pd("recovery (all)", r.RecoveryAll)
	pd("recovery (activity)", r.RecoveryActivity)
	pd("recovery (wf task)", r.RecoveryWorkflow)
	pd("detect (activity)", r.DetectActivity)
	pf("%-19s activity p50=%.0f p90=%.0f max=%.0f | workflow p50=%.0f p90=%.0f max=%.0f  (ready tasks, sampled every 200ms)", "backlog", r.BacklogActivity.P50, r.BacklogActivity.P90, r.BacklogActivity.Max, r.BacklogWorkflow.P50, r.BacklogWorkflow.P90, r.BacklogWorkflow.Max)
	pf("invariants          runs=%d events=%d replayed=%d violations=%d", r.Verify.Runs, r.Verify.Events, r.Verify.Replayed, len(r.Verify.Violations))
	for i, v := range r.Verify.Violations {
		if i == 10 {
			pf("  ... %d more", len(r.Verify.Violations)-10)
			break
		}
		pf("  %s", v)
	}
	if r.Pass {
		pf("RESULT              PASS")
	} else {
		pf("RESULT              FAIL")
		for _, f := range r.Failures {
			pf("  - %s", f)
		}
	}
	pf("report              %s", path)
}
