// Command chaos is the crash-safety harness (M2, extended in M3).
//
// It runs a mock effector in-process, the Tenacity server as a child
// process, and N worker child processes. It starts agent workflows, sends
// them approval signals, and keeps killing things: random workers (external
// TerminateProcess/SIGKILL plus in-process crash hooks, including after a
// side effect but before its result is recorded) and, optionally, the
// server itself, which is restarted on the same data dir. When every
// workflow has closed it checks:
//
//   - every workflow completed (lost = 0)
//   - every logical side effect applied exactly once (or not at all for a
//     charge that was never approved): duplicates = 0, missing = 0
//   - history invariants over all shards (I1–I4, I7, I9, I10, timers)
//   - recovery time for every task a dead worker held; server downtime and
//     time to first commit after each restart; timer lag
//
// and writes a JSON report. Exit status 1 if any check fails.
//
//	go run ./cmd/chaos -workflows 500 -workers 4 -kill-every 1s -server-kill-every 5s -seed 1
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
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

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/chaosapp"
	"github.com/kaushik-3009/tenacity/internal/effector"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/internal/verify"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

func main() {
	var err error
	switch {
	case len(os.Args) > 1 && os.Args[1] == "worker":
		err = runWorker(os.Args[2:])
	case len(os.Args) > 1 && os.Args[1] == "server":
		err = runServer(os.Args[2:])
	default:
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
	Shards              int     `json:"shards"`
	KillEveryMs         float64 `json:"worker_kill_every_ms"` // mean; actual interval uniform in [0.5x, 1.5x]
	ServerKillEveryMs   float64 `json:"server_kill_every_ms"` // 0 = never; same jitter
	ServerDownMs        float64 `json:"server_down_ms"`       // pause before restarting a killed server
	Seed                uint64  `json:"seed"`
	PBefore             float64 `json:"p_crash_before_activity"`
	PAfter              float64 `json:"p_crash_after_activity"`
	PWF                 float64 `json:"p_crash_before_wf_complete"`
	HeartbeatTimeoutMs  float64 `json:"activity_heartbeat_timeout_ms"`
	StartToCloseMs      float64 `json:"activity_start_to_close_ms"`
	WorkflowTaskTOMs    float64 `json:"workflow_task_timeout_ms"`
	RetryInitialMs      float64 `json:"retry_initial_ms"`
	RetryMaxMs          float64 `json:"retry_max_ms"`
	SleepMaxMs          float64 `json:"workflow_sleep_max_ms"`
	ApprovalTimeoutMs   float64 `json:"approval_timeout_ms"`
	SignalDelayMaxMs    float64 `json:"approval_signal_delay_max_ms"`
	Dedup               bool    `json:"effector_dedup"`
	SQLiteSynchronous   string  `json:"sqlite_synchronous"`
	DataDir             string  `json:"data_dir"`
	Backend             string  `json:"backend"`                // sqlite | postgres (ADR-0024)
	PGNamespace         string  `json:"pg_namespace,omitempty"` // never the connection string
	TimeoutS            float64 `json:"timeout_s"`
	OrphanSweepDelayMs  float64 `json:"orphan_second_sweep_ms"`
	WorkerWorkflowPoll  int     `json:"worker_workflow_pollers"`
	WorkerActivityPolls int     `json:"worker_activity_pollers"`
	ClusterNodes        int     `json:"cluster_nodes,omitempty"` // 0 = one single-node server
	DeadAfterMs         float64 `json:"cluster_dead_after_ms,omitempty"`
}

type proc struct {
	kind      string // worker | server
	slot, gen int
	id        string
	cmd       *exec.Cmd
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
	WorkerID   string         `json:"worker_id"`
	Cause      string         `json:"cause"` // external_kill | self_crash
	KillAt     time.Time      `json:"kill_at"`
	Task       api.LeasedTask `json:"task"`
	DetectMs   *float64       `json:"detect_ms,omitempty"`
	RecoverMs  *float64       `json:"recover_ms,omitempty"`
	Unresolved bool           `json:"unresolved,omitempty"`
	// FinishedByHolder: the dead worker's own result for this attempt was
	// committed (event stamped before the death was observed) even though
	// the lease sweep still saw the lease. Not an orphan; no recovery time.
	FinishedByHolder bool `json:"finished_by_holder,omitempty"`
}

// ServerKill records one server outage.
type ServerKill struct {
	KillAt          time.Time `json:"kill_at"`
	ReadyAt         time.Time `json:"ready_at"`
	DowntimeMs      float64   `json:"downtime_ms"`                 // kill -> serving again
	FirstCommitMs   *float64  `json:"first_commit_after_ready_ms"` // ready -> first event committed
	RestartFailures int       `json:"restart_attempts_failed"`
	Unexpected      bool      `json:"unexpected,omitempty"`
	// Cluster mode: the killed node, how many shards it served, and kill ->
	// every shard served again by a live node (failover, or the restarted
	// node re-acquiring its own shards if it came back first).
	Node           int      `json:"node,omitempty"`
	ShardsHeld     int      `json:"shards_held_by_victim"`
	ShardsServedMs *float64 `json:"all_shards_served_after_ms,omitempty"`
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
		Approved  int `json:"approved"`
		TimedOut  int `json:"approval_timed_out"`
	} `json:"workflows"`
	Kills struct {
		External   int            `json:"external"`
		SelfCrash  int            `json:"self_crash"`
		ByPoint    map[string]int `json:"self_crash_by_point"`
		WorkerRuns int            `json:"worker_processes_started"`
		Server     int            `json:"server_kills"`
	} `json:"kills"`
	Signals struct {
		Sent       int      `json:"sent"`
		NotRunning int      `json:"rejected_not_running"`
		Failed     int      `json:"failed"`
		Errors     []string `json:"failed_errors,omitempty"`
	} `json:"signals"`
	Effects struct {
		effector.Stats
		ExpectedLogical int      `json:"expected_logical_effects"`
		Missing         []string `json:"missing_effects"`
		Unexpected      []string `json:"unexpected_effects"` // e.g. a charge without approval
		ReceiptMismatch []string `json:"receipt_mismatches"`
	} `json:"effects"`
	Orphans struct {
		Total            int `json:"total"`
		Activity         int `json:"activity"`
		Workflow         int `json:"workflow"`
		Unresolved       int `json:"unresolved"`
		FinishedByHolder int `json:"finished_by_holder"`
	} `json:"orphans"`
	RecoveryAll      Dist          `json:"recovery_all"`
	RecoveryActivity Dist          `json:"recovery_activity_tasks"`
	RecoveryWorkflow Dist          `json:"recovery_workflow_tasks"`
	DetectActivity   Dist          `json:"detection_activity_tasks"`
	ServerDowntime   Dist          `json:"server_downtime"`
	ServerResume     Dist          `json:"server_first_commit_after_ready"`
	ShardsServed     Dist          `json:"cluster_all_shards_served_after_kill"` // kills of nodes that held shards
	TimerLag         Dist          `json:"timer_lag"`
	TimerLagOutage   Dist          `json:"timer_lag_fire_at_during_outage"`
	BacklogActivity  CountDist     `json:"backlog_activity_ready_tasks"`
	BacklogWorkflow  CountDist     `json:"backlog_workflow_ready_tasks"`
	Verify           verify.Report `json:"verify"`
	// Sticky sums the servers' sticky-cache counters (ADR-0023), sampled
	// with the backlog. Counters restart with each server process, so counts
	// after a node's last sample before a kill are missed: a lower bound.
	Sticky        api.StickyStats `json:"sticky_lower_bound"`
	ServerKills   []ServerKill    `json:"server_kill_details"`
	OrphanDetails []Orphan        `json:"orphan_details"`
}

// retry calls fn until it succeeds, returns an API-level error (which is
// not transient), or max elapses. Transport errors (server down) and
// "unavailable" (cluster shard between owners) retry.
func retry(max time.Duration, fn func() error) error {
	deadline := time.Now().Add(max)
	for {
		err := fn()
		var ae *api.Error
		if err == nil || (errors.As(err, &ae) && ae.Code != api.CodeUnavailable) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func runChaos(args []string) (bool, error) {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	nWF := fs.Int("workflows", 200, "number of agent workflows")
	nWorkers := fs.Int("workers", 4, "worker processes kept alive")
	nShards := fs.Int("shards", 4, "shard count")
	killEvery := fs.Duration("kill-every", time.Second, "mean interval between external worker kills (0 = none)")
	serverKillEvery := fs.Duration("server-kill-every", 0, "mean interval between server kills (0 = never)")
	serverDown := fs.Duration("server-down", 300*time.Millisecond, "how long a killed server stays down")
	seed := fs.Uint64("seed", 1, "seed for kill schedule, crash hooks and signal timing")
	pBefore := fs.Float64("p-before", 0.005, "per-activity crash probability before running it")
	pAfter := fs.Float64("p-after", 0.01, "per-activity crash probability after it ran, before reporting (F3)")
	pWF := fs.Float64("p-wf", 0.005, "per-workflow-task crash probability before completing it")
	hb := fs.Duration("heartbeat", time.Second, "activity heartbeat timeout")
	stc := fs.Duration("start-to-close", 10*time.Second, "activity start-to-close timeout")
	wftTO := fs.Duration("workflow-task-timeout", 2*time.Second, "workflow task lease")
	retryInit := fs.Duration("retry-initial", 200*time.Millisecond, "activity retry initial interval")
	retryMax := fs.Duration("retry-max", 2*time.Second, "activity retry max interval")
	sleepMax := fs.Duration("sleep-max", 0, "workflows sleep up to this long on a durable timer (0 = no sleep)")
	approvalTO := fs.Duration("approval-timeout", 0, "workflows wait this long for an approval signal before charging (0 = no approval step)")
	signalDelayMax := fs.Duration("signal-delay-max", 3*time.Second, "approval signals are sent uniformly within this delay after start")
	noDedup := fs.Bool("no-dedup", false, "NEGATIVE CONTROL: effector ignores idempotency keys; the run must report duplicates")
	clusterNodes := fs.Int("cluster-nodes", 0, "run N server nodes in cluster mode (ADR-0014); -server-kill-every then kills one random node at a time")
	deadAfter := fs.Duration("dead-after", time.Second, "cluster mode: node failure detection timeout")
	dir := fs.String("dir", "", "working directory for data, logs, report (default: new temp dir)")
	out := fs.String("out", "", "also write the report JSON here")
	timeout := fs.Duration("timeout", 10*time.Minute, "give up after this long")
	syncMode := fs.String("synchronous", "FULL", "SQLite synchronous pragma")
	pgDSN := fs.String("postgres", "", "run the servers on Postgres (connection string; default $TENACITY_POSTGRES; passed to them in the environment)")
	_ = fs.Parse(args)
	if *pgDSN == "" {
		*pgDSN = os.Getenv("TENACITY_POSTGRES")
	}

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
		Workflows: *nWF, Workers: *nWorkers, Shards: *nShards, KillEveryMs: ms(*killEvery),
		ServerKillEveryMs: ms(*serverKillEvery), ServerDownMs: ms(*serverDown), Seed: *seed,
		PBefore: *pBefore, PAfter: *pAfter, PWF: *pWF,
		HeartbeatTimeoutMs: ms(*hb), StartToCloseMs: ms(*stc), WorkflowTaskTOMs: ms(*wftTO),
		RetryInitialMs: ms(*retryInit), RetryMaxMs: ms(*retryMax),
		SleepMaxMs: ms(*sleepMax), ApprovalTimeoutMs: ms(*approvalTO), SignalDelayMaxMs: ms(*signalDelayMax),
		Dedup: !*noDedup, SQLiteSynchronous: *syncMode, DataDir: filepath.Join(*dir, "data"),
		TimeoutS: timeout.Seconds(), OrphanSweepDelayMs: 500, WorkerWorkflowPoll: 2, WorkerActivityPolls: 8,
	}
	clustered := *clusterNodes > 0
	if *pgDSN != "" {
		if clustered {
			return false, errors.New("-cluster-nodes with -postgres is not supported yet (ADR-0024)")
		}
		cfg.Backend, cfg.PGNamespace = "postgres", fmt.Sprintf("chaos_%d_%d", *seed, time.Now().UnixNano()%1e9)
		os.Setenv("TENACITY_POSTGRES", *pgDSN) // inherited by the server children
	} else {
		cfg.Backend = "sqlite"
		os.Setenv("TENACITY_POSTGRES", "")
	}
	openOpts := store.OpenOptions{Postgres: *pgDSN, PGNamespace: cfg.PGNamespace, DataDir: cfg.DataDir}
	if clustered {
		cfg.ClusterNodes, cfg.DeadAfterMs = *clusterNodes, ms(*deadAfter)
	}
	fmt.Printf("chaos: dir=%s workflows=%d workers=%d shards=%d kill-every=%v server-kill-every=%v cluster-nodes=%d seed=%d dedup=%v backend=%s\n",
		*dir, *nWF, *nWorkers, *nShards, *killEvery, *serverKillEvery, *clusterNodes, *seed, !*noDedup, cfg.Backend)

	// Create the data dir with the right shard count up front.
	create := openOpts
	create.NumShards, create.Synchronous = *nShards, *syncMode
	_, _, closeNew, err := store.Open(context.Background(), create)
	if err != nil {
		return false, err
	}
	closeNew()

	ledger := effector.New(!*noDedup)
	effURL, stopEff, err := serve(ledger.Handler())
	if err != nil {
		return false, err
	}
	defer stopEff()
	// Reserve one port per server node; a node reuses its port across restarts.
	nNodes := max(*clusterNodes, 1)
	addrs, urls, peerSpec := make([]string, nNodes), make([]string, nNodes), make([]string, nNodes)
	nodeClients := make([]*client.Client, nNodes)
	for i := range addrs {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return false, err
		}
		addrs[i] = ln.Addr().String()
		ln.Close()
		urls[i] = "http://" + addrs[i]
		peerSpec[i] = fmt.Sprintf("%d=%s", i+1, addrs[i])
		nodeClients[i] = client.New(urls[i])
	}
	srvURL := strings.Join(urls, ",") // workers poll every node; the client fails over
	c := client.New(srvURL)

	self, err := os.Executable()
	if err != nil {
		return false, err
	}
	rng := rand.New(rand.NewPCG(*seed, 1))
	exits := make(chan exitEvent, 256)
	var rep Report
	rep.Kills.ByPoint = map[string]int{}
	launch := func(p *proc, args ...string) error {
		lf, err := os.Create(filepath.Join(*dir, p.kind+"-"+p.id+".log"))
		if err != nil {
			return err
		}
		p.cmd = exec.Command(self, args...)
		p.cmd.Stdout, p.cmd.Stderr = lf, lf
		if err := p.cmd.Start(); err != nil {
			lf.Close()
			return err
		}
		go func() {
			_ = p.cmd.Wait()
			lf.Close()
			exits <- exitEvent{p: p, at: time.Now()}
		}()
		return nil
	}

	// ---- server nodes ----
	serverGen := 0
	servers := make([]*proc, nNodes)
	startServer := func(slot int) (time.Time, int, error) {
		failed := 0
		for {
			serverGen++
			p := &proc{kind: "server", slot: slot, gen: serverGen, id: fmt.Sprintf("g%d", serverGen)}
			args := []string{"server", "-data-dir", cfg.DataDir, "-addr", addrs[slot], "-shards", fmt.Sprint(*nShards),
				"-workflow-task-timeout", wftTO.String(), "-synchronous", *syncMode, "-seed", fmt.Sprint(*seed + uint64(serverGen))}
			if cfg.PGNamespace != "" {
				args = append(args, "-pg-namespace", cfg.PGNamespace)
			}
			if clustered {
				p.id = fmt.Sprintf("n%d-g%d", slot+1, serverGen)
				args = append(args, "-node-id", fmt.Sprint(slot+1), "-peers", strings.Join(peerSpec, ","), "-dead-after", deadAfter.String())
			}
			if err := launch(p, args...); err != nil {
				return time.Time{}, failed, err
			}
			servers[slot] = p
			deadline := time.Now().Add(30 * time.Second)
			for time.Now().Before(deadline) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				_, err := nodeClients[slot].List(ctx, api.StatusRunning, 1)
				cancel()
				if err == nil {
					return time.Now(), failed, nil
				}
				time.Sleep(20 * time.Millisecond)
			}
			// Did not come up (e.g. port still held): kill and try again.
			failed++
			_ = p.cmd.Process.Kill()
			if failed > 5 {
				return time.Time{}, failed, fmt.Errorf("server failed to start %d times", failed)
			}
		}
	}
	for slot := range servers {
		if _, _, err := startServer(slot); err != nil {
			return false, err
		}
	}
	// allServed reports whether every shard is served by exactly one
	// reachable node, and which shards each node serves.
	allServed := func() (bool, map[int][]int) {
		by := map[int][]int{}
		seen := map[int]bool{}
		ok := true
		for slot, nc := range nodeClients {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, err := nc.Ownership(ctx)
			cancel()
			if err != nil {
				continue // down
			}
			for sh := range st.Held {
				if seen[sh] {
					ok = false
				}
				seen[sh] = true
				by[slot] = append(by[slot], sh)
			}
		}
		return ok && len(seen) == *nShards, by
	}
	if clustered {
		deadline := time.Now().Add(60 * time.Second)
		for ok, _ := allServed(); !ok; ok, _ = allServed() {
			if time.Now().After(deadline) {
				return false, fmt.Errorf("cluster: shards not all served within 60s")
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// ---- workers ----
	gens := make([]int, *nWorkers)
	workers := make([]*proc, *nWorkers)
	spawn := func(slot int) (*proc, error) {
		gens[slot]++
		p := &proc{kind: "worker", slot: slot, gen: gens[slot], id: fmt.Sprintf("w%d-g%d", slot, gens[slot])}
		err := launch(p, "worker",
			"-server", srvURL, "-effector", effURL, "-id", p.id,
			"-seed", fmt.Sprint(*seed*1_000_003+uint64(slot)*1_009+uint64(p.gen)),
			"-p-before", fmt.Sprint(*pBefore), "-p-after", fmt.Sprint(*pAfter), "-p-wf", fmt.Sprint(*pWF))
		if err == nil {
			rep.Kills.WorkerRuns++
		}
		return p, err
	}
	for i := range workers {
		if workers[i], err = spawn(i); err != nil {
			return false, err
		}
	}

	// ---- workflows and signals ----
	input, _ := json.Marshal(chaosapp.Input{
		HeartbeatTimeout: *hb, StartToCloseTimeout: *stc, RetryInitial: *retryInit, RetryMax: *retryMax,
		SleepMax: *sleepMax, ApprovalTimeout: *approvalTO,
	})
	rep.StartedAt = time.Now()
	ids := make([]string, *nWF)
	for i := range ids {
		ids[i] = fmt.Sprintf("agent-%05d", i)
		err := retry(time.Minute, func() error {
			_, err := c.StartWorkflow(context.Background(), ids[i], chaosapp.WorkflowType, chaosapp.TaskQueue, json.RawMessage(input))
			if api.IsCode(err, api.CodeAlreadyStarted) {
				return nil // an earlier attempt committed before the server died
			}
			return err
		})
		if err != nil {
			return false, fmt.Errorf("start %s: %w", ids[i], err)
		}
	}
	rep.Workflows.Started = *nWF
	var sigMu sync.Mutex
	var sigWG sync.WaitGroup
	if *approvalTO > 0 {
		type sched struct {
			id string
			at time.Time
		}
		plan := make([]sched, len(ids))
		for i, id := range ids {
			plan[i] = sched{id, rep.StartedAt.Add(time.Duration(rng.Int64N(int64(*signalDelayMax) + 1)))}
		}
		sort.Slice(plan, func(i, j int) bool { return plan[i].at.Before(plan[j].at) })
		sigWG.Add(1)
		go func() {
			defer sigWG.Done()
			for _, s := range plan {
				time.Sleep(time.Until(s.at))
				err := retry(time.Minute, func() error {
					return c.SignalWorkflow(context.Background(), s.id, chaosapp.ApprovalSignal, "harness")
				})
				sigMu.Lock()
				switch {
				case err == nil:
					rep.Signals.Sent++
				case api.IsCode(err, api.CodeNotRunning):
					rep.Signals.NotRunning++
				default:
					rep.Signals.Failed++
					rep.Signals.Errors = append(rep.Signals.Errors, s.id+": "+err.Error())
				}
				sigMu.Unlock()
			}
		}()
	}

	// ---- orphan collection ----
	var (
		orphanMu sync.Mutex
		orphans  []Orphan
		seen     = map[[2]int64]bool{}
		sweeps   sync.WaitGroup
	)
	collect := func(workerID, cause string, killAt time.Time) {
		var lts []api.LeasedTask
		if err := retry(time.Minute, func() error {
			var err error
			lts, err = c.LeasedTasks(context.Background(), workerID)
			return err
		}); err != nil {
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

	jitter := func(d time.Duration) <-chan time.Time {
		if d <= 0 {
			return nil
		}
		return time.After(time.Duration(float64(d) * (0.5 + rng.Float64())))
	}
	killC := jitter(*killEvery)
	serverKillC := jitter(*serverKillEvery)
	var restartC <-chan time.Time
	var pendingKill *ServerKill
	pendingSlot := 0
	nodeNum := func(slot int) int { // cluster node ID; 0 (omitted) for the single server
		if clustered {
			return slot + 1
		}
		return 0
	}
	var killed []*ServerKill // planned kills, completed after the loop (watchers may still write)
	var watchWG sync.WaitGroup
	statusT := time.NewTicker(200 * time.Millisecond)
	defer statusT.Stop()
	deadline := time.After(*timeout)
	lastProgress := time.Now()
	timedOut := false
	var backlogAct, backlogWF []float64
	stickyLast := make([]api.StickyStats, len(nodeClients))
	var stickySum api.StickyStats

loop:
	for {
		select {
		case ev := <-exits:
			p := ev.p
			p.exited = true
			if p.kind == "server" {
				if p != servers[p.slot] || (pendingKill != nil && pendingSlot == p.slot) {
					continue // an old generation, or the one we killed
				}
				// Unexpected server death: record (fails the run) and restart.
				rep.Failures = append(rep.Failures, fmt.Sprintf("server %s exited unexpectedly (see server-%s.log)", p.id, p.id))
				ready, failed, err := startServer(p.slot)
				if err != nil {
					return false, err
				}
				rep.ServerKills = append(rep.ServerKills, ServerKill{KillAt: ev.at, ReadyAt: ready, DowntimeMs: ms(ready.Sub(ev.at)), RestartFailures: failed, Unexpected: true, Node: nodeNum(p.slot)})
				continue
			}
			cause, killAt := "self_crash", ev.at
			if p.external {
				cause, killAt = "external_kill", p.killedAt
				rep.Kills.External++
			} else {
				rep.Kills.SelfCrash++
			}
			sweeps.Add(1)
			go func(id string) {
				defer sweeps.Done()
				collect(id, cause, killAt)
				time.Sleep(500 * time.Millisecond) // catch leases granted to it in flight
				collect(id, cause, killAt)
			}(p.id)
			np, err := spawn(p.slot)
			if err != nil {
				return false, err
			}
			workers[p.slot] = np
		case <-killC:
			p := workers[rng.IntN(len(workers))]
			if !p.exited {
				p.killedAt = time.Now()
				if err := p.cmd.Process.Kill(); err == nil {
					p.external = true
				}
			}
			killC = jitter(*killEvery)
		case <-serverKillC:
			// One node down at a time (a 3-node metadata group keeps quorum).
			slot := rng.IntN(nNodes)
			if p := servers[slot]; pendingKill == nil && !p.exited {
				held := 0
				if clustered {
					_, by := allServed()
					held = len(by[slot])
				}
				pendingKill, pendingSlot = &ServerKill{KillAt: time.Now(), Node: nodeNum(slot), ShardsHeld: held}, slot
				_ = p.cmd.Process.Kill()
				rep.Kills.Server++
				restartC = time.After(*serverDown)
				if clustered {
					// Measure kill -> every shard served by a live node again.
					k := pendingKill
					watchWG.Add(1)
					go func() {
						defer watchWG.Done()
						for limit := k.KillAt.Add(2 * time.Minute); time.Now().Before(limit); time.Sleep(20 * time.Millisecond) {
							if ok, _ := allServed(); ok {
								k.ShardsServedMs = ptr(ms(time.Since(k.KillAt)))
								return
							}
						}
					}()
				}
			}
			serverKillC = jitter(*serverKillEvery)
		case <-restartC:
			restartC = nil
			ready, failed, err := startServer(pendingSlot)
			if err != nil {
				return false, err
			}
			pendingKill.ReadyAt, pendingKill.RestartFailures = ready, failed
			pendingKill.DowntimeMs = ms(ready.Sub(pendingKill.KillAt))
			killed = append(killed, pendingKill)
			pendingKill = nil
		case <-statusT.C:
			if pendingKill != nil && !clustered {
				continue // server is down
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			running, err := c.List(ctx, api.StatusRunning, 1)
			var ra, rw float64
			var okA, okW bool
			for _, nc := range nodeClients { // each node indexes the shards it serves
				if qa, err := nc.QueueStats(ctx, string(store.KindActivity), chaosapp.TaskQueue); err == nil {
					ra, okA = ra+float64(qa.Ready), true
				}
				if qw, err := nc.QueueStats(ctx, string(store.KindWorkflow), chaosapp.TaskQueue); err == nil {
					rw, okW = rw+float64(qw.Ready), true
				}
			}
			for i, nc := range nodeClients {
				if st, err := nc.StoreStats(ctx); err == nil {
					addSticky(&stickySum, &stickyLast[i], st.Sticky)
				}
			}
			if okA {
				backlogAct = append(backlogAct, ra)
			}
			if okW {
				backlogWF = append(backlogWF, rw)
			}
			cancel()
			if err != nil {
				continue
			}
			if len(running.Runs) == 0 {
				fmt.Printf("  t=%5.1fs all workflows closed\n", time.Since(rep.StartedAt).Seconds())
				break loop
			}
			if time.Since(lastProgress) > 10*time.Second {
				lastProgress = time.Now()
				all, _ := c.List(context.Background(), api.StatusRunning, 1<<20)
				fmt.Printf("  t=%5.1fs running=%d worker_kills=%d self_crashes=%d server_kills=%d\n",
					time.Since(rep.StartedAt).Seconds(), len(all.Runs), rep.Kills.External, rep.Kills.SelfCrash, rep.Kills.Server)
			}
		case <-deadline:
			timedOut = true
			break loop
		}
	}
	rep.DurationS = time.Since(rep.StartedAt).Seconds()

	// Shut everything down (not counted as kills), then analyse the files.
	sweeps.Wait()
	sigWG.Wait()
	watchWG.Wait()
	for _, k := range killed {
		rep.ServerKills = append(rep.ServerKills, *k)
	}
	sort.Slice(rep.ServerKills, func(i, j int) bool { return rep.ServerKills[i].KillAt.Before(rep.ServerKills[j].KillAt) })
	procs := append(append([]*proc(nil), workers...), servers...)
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

	rep.Sticky = stickySum
	pass, err := analyse(&rep, cfg, ledger, orphans, timedOut, *timeout, backlogAct, backlogWF, *dir, openOpts)
	if err != nil {
		return false, err
	}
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
	return pass, nil
}

// addSticky adds what a node's counters gained since its last sample; a
// counter below its last value means the node restarted and counts from 0.
func addSticky(sum, last *api.StickyStats, cur api.StickyStats) {
	d := func(c, l int64) int64 {
		if c < l {
			return c
		}
		return c - l
	}
	sum.TailTasks += d(cur.TailTasks, last.TailTasks)
	sum.FullTasks += d(cur.FullTasks, last.FullTasks)
	sum.TailEvents += d(cur.TailEvents, last.TailEvents)
	sum.FullEvents += d(cur.FullEvents, last.FullEvents)
	sum.Fetches += d(cur.Fetches, last.Fetches)
	*last = cur
}

func analyse(rep *Report, cfg Config, ledger *effector.Ledger, orphans []Orphan, timedOut bool, timeout time.Duration, backlogAct, backlogWF []float64, dir string, openOpts store.OpenOptions) (bool, error) {
	ctx := context.Background()
	rep.Config = cfg
	rep.Environment = environment()
	if rep.Failures == nil {
		rep.Failures = []string{}
	}
	fail := func(format string, a ...any) { rep.Failures = append(rep.Failures, fmt.Sprintf(format, a...)) }
	if timedOut {
		fail("timed out after %v", timeout)
	}
	shards, _, closeShards, err := store.Open(context.Background(), openOpts)
	if err != nil {
		return false, err
	}
	defer closeShards()

	type runHist struct {
		run  store.Run
		hist []api.Event
	}
	var runs []runHist
	for _, st := range shards {
		rs, err := st.ListRuns(ctx, store.ListFilter{Limit: 1 << 30})
		if err != nil {
			return false, err
		}
		for _, r := range rs {
			h, err := st.ReadHistory(ctx, r.RunID)
			if err != nil {
				return false, err
			}
			runs = append(runs, runHist{r, h})
		}
	}
	histByRun := map[string][]api.Event{}
	var timerLag, timerLagOutage []float64
	for _, rh := range runs {
		r, h := rh.run, rh.hist
		histByRun[r.RunID] = h
		switch r.Status {
		case api.StatusCompleted:
			rep.Workflows.Completed++
		case api.StatusFailed:
			rep.Workflows.Failed++
			fail("workflow %s FAILED: %v", r.WorkflowID, r.Failure)
		default:
			rep.Workflows.Lost++
		}
		// Timer lag, split by whether fire_at fell inside a server outage.
		fireAt := map[int64]time.Time{}
		for _, ev := range h {
			if ev.Type == api.EventTimerStarted && ev.FireAt != nil {
				fireAt[ev.Seq] = *ev.FireAt
			}
			if ev.Type == api.EventTimerFired {
				if at, ok := fireAt[ev.Seq]; ok {
					lag := ms(ev.Time.Sub(at))
					timerLag = append(timerLag, lag)
					for _, k := range rep.ServerKills {
						if !at.Before(k.KillAt) && at.Before(k.ReadyAt) {
							timerLagOutage = append(timerLagOutage, lag)
							break
						}
					}
				}
			}
		}
		if r.Status != api.StatusCompleted {
			continue
		}
		var res chaosapp.Result
		_ = json.Unmarshal(r.Result, &res)
		if res.Approved {
			rep.Workflows.Approved++
		} else {
			rep.Workflows.TimedOut++
		}
		check := func(lid, recorded string, expected bool) {
			got := ledger.AppliedFor(lid)
			if !expected {
				if len(got) > 0 {
					rep.Effects.Unexpected = append(rep.Effects.Unexpected, lid)
				}
				return
			}
			rep.Effects.ExpectedLogical++
			if len(got) == 0 {
				rep.Effects.Missing = append(rep.Effects.Missing, lid)
			} else if len(got) == 1 && got[0] != recorded {
				rep.Effects.ReceiptMismatch = append(rep.Effects.ReceiptMismatch, fmt.Sprintf("%s: recorded %s, applied %s", lid, recorded, got[0]))
			}
		}
		check(chaosapp.EmailEffect(r.WorkflowID), res.EmailReceipt, true)
		check(chaosapp.ChargeEffect(r.WorkflowID), res.ChargeReceipt, res.Approved)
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
	if n := len(rep.Effects.Unexpected); n > 0 {
		fail("%d side effects applied that the workflow outcome did not authorise", n)
	}
	if n := len(rep.Effects.ReceiptMismatch); n > 0 {
		fail("%d recorded receipts differ from the applied effect", n)
	}
	if rep.Signals.Failed > 0 {
		fail("%d approval signals could not be delivered", rep.Signals.Failed)
		for _, e := range rep.Signals.Errors {
			fail("  signal %s", e)
		}
	}
	rep.TimerLag, rep.TimerLagOutage = dist(timerLag), dist(timerLagOutage)

	// Server outages: time from ready to the first event committed anywhere.
	var down, resume []float64
	for i := range rep.ServerKills {
		k := &rep.ServerKills[i]
		down = append(down, k.DowntimeMs)
		var first time.Time
		for _, rh := range runs {
			for _, ev := range rh.hist {
				if ev.Time.After(k.ReadyAt) && (first.IsZero() || ev.Time.Before(first)) {
					first = ev.Time
				}
			}
		}
		if !first.IsZero() {
			k.FirstCommitMs = ptr(ms(first.Sub(k.ReadyAt)))
			resume = append(resume, *k.FirstCommitMs)
		}
	}
	rep.ServerDowntime, rep.ServerResume = dist(down), dist(resume)

	// Cluster: every kill of a node that served shards must end with all
	// shards served again.
	var served []float64
	for _, k := range rep.ServerKills {
		if cfg.ClusterNodes == 0 || k.ShardsHeld == 0 || k.Unexpected {
			continue
		}
		if k.ShardsServedMs == nil {
			fail("node %d killed at %s: its %d shards were not all served again within 2m", k.Node, k.KillAt.Format(time.RFC3339Nano), k.ShardsHeld)
			continue
		}
		served = append(served, *k.ShardsServedMs)
	}
	rep.ShardsServed = dist(served)

	// Worker orphans: when did someone else finish each task?
	var all, act, wft, det []float64
	for i := range orphans {
		o := &orphans[i]
		h := histByRun[o.Task.RunID]
		if o.Task.Kind == "ACTIVITY" {
			rep.Orphans.Activity++
			for _, ev := range h {
				if ev.Seq == o.Task.Seq && ev.Attempt == o.Task.Attempt && ev.Time.Before(o.KillAt) &&
					(ev.Type == api.EventActivityCompleted || ev.Type == api.EventActivityFailed || ev.Type == api.EventActivityAttemptFailed) {
					o.FinishedByHolder = true
				}
			}
			if o.FinishedByHolder {
				rep.Orphans.FinishedByHolder++
				continue
			}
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
			// The holder's own completion closed the run just before it died:
			// its WorkflowTaskCompleted is the last one, stamped before the
			// death was observed, and no further workflow task was needed.
			var last *api.Event
			closed := false
			for j := range h {
				switch h[j].Type {
				case api.EventWorkflowTaskCompleted:
					last = &h[j]
				case api.EventWorkflowCompleted, api.EventWorkflowFailed:
					closed = true
				}
			}
			if closed && last != nil && last.WorkerID == o.WorkerID && last.Time.Before(o.KillAt) {
				o.FinishedByHolder = true
				rep.Orphans.FinishedByHolder++
				continue
			}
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

	w := worker.New(nil, worker.Options{TaskQueue: "verify", WorkerID: "verify"})
	chaosapp.Register(w, "")
	rep.Verify, err = verify.Check(ctx, shards, verify.Options{Workflows: w.WorkflowFuncs(), Quiescent: !timedOut})
	if err != nil {
		return false, err
	}
	if !rep.Verify.OK() {
		fail("%d history invariant violations", len(rep.Verify.Violations))
	}
	rep.Kills.ByPoint = crashPoints(dir)
	rep.Pass = len(rep.Failures) == 0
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
			if rest, ok := strings.CutPrefix(sc.Text(), "CRASH point="); ok {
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
	pf("workflows           started=%d completed=%d failed=%d lost=%d approved=%d approval_timed_out=%d", r.Workflows.Started, r.Workflows.Completed, r.Workflows.Failed, r.Workflows.Lost, r.Workflows.Approved, r.Workflows.TimedOut)
	pf("worker deaths       external_kills=%d self_crashes=%d %v (worker processes started=%d)", r.Kills.External, r.Kills.SelfCrash, r.Kills.ByPoint, r.Kills.WorkerRuns)
	pf("server kills        %d", r.Kills.Server)
	pf("signals             sent=%d not_running=%d failed=%d", r.Signals.Sent, r.Signals.NotRunning, r.Signals.Failed)
	pf("side effects        dedup=%v requests=%d applied=%d dedup_hits=%d expected=%d duplicates=%d missing=%d unexpected=%d receipt_mismatch=%d",
		r.Effects.Dedup, r.Effects.Requests, r.Effects.Applied, r.Effects.DedupHits, r.Effects.ExpectedLogical,
		len(r.Effects.DuplicateEffects), len(r.Effects.Missing), len(r.Effects.Unexpected), len(r.Effects.ReceiptMismatch))
	pf("orphaned tasks      total=%d activity=%d workflow=%d unresolved=%d finished_by_holder=%d", r.Orphans.Total, r.Orphans.Activity, r.Orphans.Workflow, r.Orphans.Unresolved, r.Orphans.FinishedByHolder)
	pd := func(name string, d Dist) {
		pf("%-19s n=%d p50=%.0fms p90=%.0fms p99=%.0fms max=%.0fms mean=%.0fms", name, d.N, d.P50, d.P90, d.P99, d.Max, d.Mean)
	}
	pd("recovery (all)", r.RecoveryAll)
	pd("recovery (activity)", r.RecoveryActivity)
	pd("recovery (wf task)", r.RecoveryWorkflow)
	pd("detect (activity)", r.DetectActivity)
	pd("server downtime", r.ServerDowntime)
	pd("server resume", r.ServerResume)
	if r.Config.ClusterNodes > 0 {
		pd("shards re-served", r.ShardsServed)
	}
	pd("timer lag", r.TimerLag)
	pd("timer lag (outage)", r.TimerLagOutage)
	pf("%-19s tail tasks=%d full tasks=%d (events %d / %d) full-history fetches=%d  (lower bound, ADR-0023)", "sticky", r.Sticky.TailTasks, r.Sticky.FullTasks, r.Sticky.TailEvents, r.Sticky.FullEvents, r.Sticky.Fetches)
	pf("%-19s activity p50=%.0f p90=%.0f max=%.0f | workflow p50=%.0f p90=%.0f max=%.0f  (ready tasks, sampled every 200ms)", "backlog", r.BacklogActivity.P50, r.BacklogActivity.P90, r.BacklogActivity.Max, r.BacklogWorkflow.P50, r.BacklogWorkflow.P90, r.BacklogWorkflow.Max)
	pf("invariants          shards=%d runs=%d events=%d replayed=%d violations=%d", r.Verify.Shards, r.Verify.Runs, r.Verify.Events, r.Verify.Replayed, len(r.Verify.Violations))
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
		for i, f := range r.Failures {
			if i == 10 {
				pf("  ... %d more", len(r.Failures)-10)
				break
			}
			pf("  - %s", f)
		}
	}
	pf("report              %s", path)
}
