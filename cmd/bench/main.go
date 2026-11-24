// Command bench measures the DESIGN §8 engine metrics over real HTTP against
// a server child process (SQLite, synchronous=FULL by default):
//
//   - starts: workflow starts/sec with C concurrent closed-loop clients (no
//     workers, so only the start path is measured), plus start latency;
//   - chain:  throughput and latency of a fixed workflow shape (N sequential
//     no-op activities) with K workflows kept in flight; reports completed
//     workflows/sec, end-to-end latency and activity dispatch latency
//     (server lease time - task visible time, first attempts only);
//   - shards: the chain scenario for each shard count, workers fixed.
//
// Clients and workers run in this process; the server is a separate process
// so its CPU and fsyncs are not shared with the Go runtime of the load.
//
//	go run ./cmd/bench -scenario all -out bench.json
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

func main() {
	var err error
	if len(os.Args) > 1 && os.Args[1] == "server" {
		err = runServer(os.Args[2:])
	} else {
		err = runBench(os.Args[1:])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// groupCommit is passed to every server child.
var groupCommit = true

// relaxedLeases is passed to every server child.
var relaxedLeases = true

// stickyCache is the bench worker's StickyCacheSize (ADR-0023).
var stickyCache = 0

// numWorkers is how many bench workers poll the task queue (chain).
var numWorkers = 1

// pgDSN: run the server children on Postgres (ADR-0024). Passed to them in
// the environment, never on the command line.
var pgDSN = ""

// ---- server child ----

func runServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	dataDir := fs.String("data-dir", "", "data dir")
	addr := fs.String("addr", "", "listen address")
	shards := fs.Int("shards", 4, "shard count")
	syncMode := fs.String("synchronous", "FULL", "SQLite synchronous pragma")
	group := fs.Bool("group-commit", true, "group commit (ADR-0020)")
	relaxed := fs.Bool("relaxed-leases", true, "leases commit without fsync (ADR-0021)")
	pgNS := fs.String("pg-namespace", "", "Postgres namespace (with )")
	_ = fs.Parse(args)
	cfg := server.DefaultConfig()
	cfg.PollTimeout = 5 * time.Second
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	st, _, closeSt, err := store.Open(context.Background(), store.OpenOptions{Postgres: os.Getenv("TENACITY_POSTGRES"), PGNamespace: *pgNS,
		DataDir: *dataDir, NumShards: *shards, Synchronous: *syncMode, NoGroupCommit: !*group, NoRelaxedTx: !*relaxed})
	if err != nil {
		return err
	}
	defer closeSt()
	svc := server.New(st, clock.Real{}, cfg)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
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

type child struct {
	cmd *exec.Cmd
	url string
	ns  string // Postgres namespace, dropped by stop
}

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

func startServer(dir string, shards int, syncMode string) (*child, error) {
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	logf, err := os.Create(filepath.Join(dir, "server.log"))
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(self, "server", "-data-dir", filepath.Join(dir, "data"), "-addr", addr,
		"-shards", strconv.Itoa(shards), "-synchronous", syncMode, "-group-commit="+strconv.FormatBool(groupCommit), "-relaxed-leases="+strconv.FormatBool(relaxedLeases))
	cmd.Stdout, cmd.Stderr = logf, logf
	var ns string
	if pgDSN != "" {
		ns = fmt.Sprintf("bench_%d_%d", os.Getpid(), port)
		cmd.Args = append(cmd.Args, "-pg-namespace", ns)
		cmd.Env = append(os.Environ(), "TENACITY_POSTGRES="+pgDSN)
	} else {
		cmd.Env = append(os.Environ(), "TENACITY_POSTGRES=")
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	c := &child{cmd: cmd, url: "http://" + addr, ns: ns}
	cl := client.New(c.url)
	for i := 0; i < 200; i++ {
		if _, err := cl.List(context.Background(), "", 1); err == nil {
			return c, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.stop()
	return nil, errors.New("server did not come up (see server.log)")
}

func (c *child) stop() {
	defer func() {
		if c.ns != "" {
			_ = store.DropPostgresNamespace(context.Background(), pgDSN, c.ns)
		}
	}()
	_ = c.cmd.Process.Kill()
	_, _ = c.cmd.Process.Wait()
}

// ---- stats ----

// Dist summarises a latency distribution in milliseconds.
type Dist struct {
	N   int     `json:"n"`
	P50 float64 `json:"p50_ms"`
	P90 float64 `json:"p90_ms"`
	P99 float64 `json:"p99_ms"`
	Max float64 `json:"max_ms"`
}

func dist(ds []time.Duration) Dist {
	if len(ds) == 0 {
		return Dist{}
	}
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	q := func(p float64) float64 {
		i := int(math.Ceil(p*float64(len(s)))) - 1
		return float64(s[max(i, 0)].Microseconds()) / 1000
	}
	return Dist{N: len(s), P50: q(0.50), P90: q(0.90), P99: q(0.99), Max: float64(s[len(s)-1].Microseconds()) / 1000}
}

// ---- scenarios ----

// StartsResult is one starts/sec measurement.
type StartsResult struct {
	Clients    int         `json:"clients"`
	Shards     int         `json:"shards"`
	Seconds    float64     `json:"seconds"`
	Started    int64       `json:"started"`
	Errors     int64       `json:"errors"`
	PerSecond  float64     `json:"starts_per_sec"`
	StartLatMs Dist        `json:"start_latency"`
	Commits    CommitDelta `json:"commits"`
}

func benchStarts(dir string, shards, clients int, d time.Duration, syncMode string) (StartsResult, error) {
	srv, err := startServer(dir, shards, syncMode)
	if err != nil {
		return StartsResult{}, err
	}
	defer srv.stop()
	cl := client.New(srv.url)
	s0 := commitSnap(cl)
	var started, errs atomic.Int64
	lats := make([][]time.Duration, clients)
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	t0 := time.Now()
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				s := time.Now()
				// No worker polls this queue: only the start path is measured.
				_, err := cl.StartWorkflow(ctx, fmt.Sprintf("s-%d-%d", c, i), "Nop", "bench-nobody", nil)
				if ctx.Err() != nil {
					return
				}
				if err != nil {
					errs.Add(1)
					continue
				}
				started.Add(1)
				lats[c] = append(lats[c], time.Since(s))
			}
		}(c)
	}
	wg.Wait()
	el := time.Since(t0).Seconds()
	s1 := commitSnap(cl)
	var all []time.Duration
	for _, l := range lats {
		all = append(all, l...)
	}
	return StartsResult{Clients: clients, Shards: shards, Seconds: el, Started: started.Load(), Errors: errs.Load(),
		PerSecond: float64(started.Load()) / el, StartLatMs: dist(all), Commits: commitDelta(s0, s1, el, started.Load())}, nil
}

// ChainResult is one fixed-shape throughput measurement.
type ChainResult struct {
	Shards        int         `json:"shards"`
	Activities    int         `json:"activities_per_workflow"`
	InFlight      int         `json:"workflows_in_flight"`
	Pollers       int         `json:"pollers_per_kind"`
	Workers       int         `json:"workers"`
	Seconds       float64     `json:"seconds"`
	Completed     int64       `json:"completed"`
	Failed        int64       `json:"failed"`
	ClientErrors  int64       `json:"client_errors"` // start or wait calls that failed (counted, not fatal)
	PerSecond     float64     `json:"completed_workflows_per_sec"`
	ActivitiesSec float64     `json:"activities_per_sec"`
	EndToEnd      Dist        `json:"end_to_end_latency"`
	Dispatch      Dist        `json:"activity_dispatch_latency"`
	Warmup        float64     `json:"warmup_seconds"`
	Commits       CommitDelta `json:"commits"`
	Sticky        StickyDelta `json:"sticky"`
}

// StickyDelta is how workflow tasks were served and executed in the
// measurement window (ADR-0023).
type StickyDelta struct {
	WorkflowTasks int64   `json:"workflow_tasks"` // leased by the server
	TailTasks     int64   `json:"tail_tasks"`
	EventsPerTask float64 `json:"history_events_per_task"`
	Fetches       int64   `json:"full_history_fetches"`
	Hits          int64   `json:"worker_hits"`
	Replays       int64   `json:"worker_replays"`
	Stale         int64   `json:"worker_stale"`
	ExecMsPerTask float64 `json:"worker_exec_ms_per_task"`
	ExecMsPerWf   float64 `json:"worker_exec_ms_per_workflow"`
	CachedAtEnd   int     `json:"cached_at_end"`
}

func stickyDelta(s0, s1 api.StoreStats, w0, w1 worker.StickyStats, wfs int64) StickyDelta {
	var d StickyDelta
	a, b := s0.Sticky, s1.Sticky
	d.TailTasks = b.TailTasks - a.TailTasks
	d.WorkflowTasks = d.TailTasks + b.FullTasks - a.FullTasks
	if d.WorkflowTasks > 0 {
		d.EventsPerTask = float64(b.TailEvents-a.TailEvents+b.FullEvents-a.FullEvents) / float64(d.WorkflowTasks)
	}
	d.Fetches = b.Fetches - a.Fetches
	d.Hits, d.Replays, d.Stale = w1.Hits-w0.Hits, w1.Replays-w0.Replays, w1.Stale-w0.Stale
	exec := float64(w1.Exec-w0.Exec) / float64(time.Millisecond)
	if n := d.Hits + d.Replays; n > 0 {
		d.ExecMsPerTask = exec / float64(n)
	}
	if wfs > 0 {
		d.ExecMsPerWf = exec / float64(wfs)
	}
	d.CachedAtEnd = w1.Cached
	return d
}

func chainWF(ctx workflow.Context, n int) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
	for i := 0; i < n; i++ {
		if err := workflow.ExecuteActivity(ctx, "Noop", i).Get(ctx, nil); err != nil {
			return i, err
		}
	}
	return n, nil
}

func benchChain(dir string, shards, n, inFlight, pollers int, warm, d time.Duration, syncMode string) (ChainResult, error) {
	srv, err := startServer(dir, shards, syncMode)
	if err != nil {
		return ChainResult{}, err
	}
	defer srv.stop()
	cl := client.New(srv.url)
	var (
		mu       sync.Mutex
		dispatch []time.Duration
		measure  atomic.Bool
	)
	var ws []*worker.Worker
	wctx, wcancel := context.WithCancel(context.Background())
	var wwg sync.WaitGroup
	defer func() { wcancel(); wwg.Wait() }()
	for i := 0; i < numWorkers; i++ {
		w := worker.New(cl, worker.Options{TaskQueue: "bench", WorkerID: fmt.Sprintf("bench-worker-%d", i),
			WorkflowPollers: pollers, ActivityPollers: pollers, StickyCacheSize: stickyCache,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Hooks: &worker.Hooks{BeforeActivity: func(t *api.ActivityTask) {
				if measure.Load() && t.Attempt == 1 && !t.VisibleAt.IsZero() {
					mu.Lock()
					dispatch = append(dispatch, t.DispatchedAt.Sub(t.VisibleAt))
					mu.Unlock()
				}
			}}})
		worker.RegisterWorkflow(w, "Chain", chainWF)
		worker.RegisterActivity(w, "Noop", func(context.Context, int) (int, error) { return 0, nil })
		ws = append(ws, w)
		wwg.Add(1)
		go func() { defer wwg.Done(); _ = w.Run(wctx) }()
	}
	wstats := func() worker.StickyStats {
		var t worker.StickyStats
		for _, w := range ws {
			st := w.StickyStats()
			t.Hits += st.Hits
			t.Replays += st.Replays
			t.Stale += st.Stale
			t.Fetches += st.Fetches
			t.Cached += st.Cached
			t.Exec += st.Exec
		}
		return t
	}

	var completed, failed, clientErrs atomic.Int64
	var e2e []time.Duration
	ctx, cancel := context.WithTimeout(context.Background(), warm+d)
	defer cancel()
	tMeasure := time.Now().Add(warm)
	var wg sync.WaitGroup
	for k := 0; k < inFlight; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				id := fmt.Sprintf("c-%d-%d", k, i)
				if _, err := cl.StartWorkflow(ctx, id, "Chain", "bench", n); err != nil {
					if ctx.Err() == nil {
						clientErrs.Add(1)
						time.Sleep(10 * time.Millisecond)
					}
					continue
				}
				info, err := cl.WaitForClose(ctx, id, 2*time.Millisecond)
				if ctx.Err() != nil {
					return
				}
				if err != nil {
					clientErrs.Add(1)
					continue
				}
				if !time.Now().After(tMeasure) || info.CreatedAt.Before(tMeasure) {
					continue // started during warm-up
				}
				if info.Status != api.StatusCompleted || info.ClosedAt == nil {
					failed.Add(1)
					continue
				}
				completed.Add(1)
				mu.Lock()
				e2e = append(e2e, info.ClosedAt.Sub(info.CreatedAt))
				mu.Unlock()
			}
		}(k)
	}
	time.Sleep(warm)
	measure.Store(true)
	s0, w0 := commitSnap(cl), wstats()
	wg.Wait()
	el := d.Seconds()
	s1, w1 := commitSnap(cl), wstats()
	mu.Lock()
	defer mu.Unlock()
	return ChainResult{Shards: shards, Activities: n, InFlight: inFlight, Pollers: pollers, Workers: numWorkers, Seconds: el,
		Completed: completed.Load(), Failed: failed.Load(), ClientErrors: clientErrs.Load(), PerSecond: float64(completed.Load()) / el,
		ActivitiesSec: float64(completed.Load()*int64(n)) / el, EndToEnd: dist(e2e), Dispatch: dist(dispatch),
		Warmup: warm.Seconds(), Commits: commitDelta(s0, s1, el, completed.Load()),
		Sticky: stickyDelta(s0, s1, w0, w1, completed.Load())}, nil
}

// CommitDelta is what the server's group committer did during a
// measurement window (zero with -group-commit=false: not counted).
type CommitDelta struct {
	Commits   int64   `json:"commits"`
	Writes    int64   `json:"writes"` // commits that changed rows
	Synced    int64   `json:"synced"` // writing commits that paid an fsync (not relaxed, ADR-0021)
	Txs       int64   `json:"txs"`
	PerSec    float64 `json:"commits_per_sec"`
	MeanBatch float64 `json:"mean_batch"`
	// Per unit of work in the window (a start, or a completed workflow).
	// Approximate: the window also sees commits of work that started or
	// finished outside it.
	WritesPerUnit float64            `json:"writes_per_unit"`
	SyncedPerUnit float64            `json:"synced_per_unit"`
	TxsPerUnit    float64            `json:"txs_per_unit"`
	Ops           map[string]int64   `json:"txs_by_op"`
	OpsPerUnit    map[string]float64 `json:"txs_by_op_per_unit"`
}

func commitSnap(cl *client.Client) api.StoreStats {
	st, err := cl.StoreStats(context.Background())
	if err != nil {
		return api.StoreStats{}
	}
	return st
}

func commitDelta(s0, s1 api.StoreStats, secs float64, units int64) CommitDelta {
	var d CommitDelta
	sum := func(st api.StoreStats, sign int64) {
		for _, sh := range st.Shards {
			d.Commits += sign * sh.Batches
			d.Writes += sign * (sh.Batches - sh.Empty)
			d.Synced += sign * (sh.Batches - sh.Empty - sh.Relaxed)
			d.Txs += sign * sh.Txs
		}
	}
	sum(s1, 1)
	sum(s0, -1)
	if secs > 0 {
		d.PerSec = float64(d.Commits) / secs
	}
	if d.Commits > 0 {
		d.MeanBatch = float64(d.Txs) / float64(d.Commits)
	}
	d.Ops, d.OpsPerUnit = map[string]int64{}, map[string]float64{}
	var opTxs int64
	for k, v := range s1.Ops {
		if n := v - s0.Ops[k]; n != 0 {
			d.Ops[k] = n
			opTxs += n
			if units > 0 {
				d.OpsPerUnit[k] = float64(n) / float64(units)
			}
		}
	}
	if units > 0 {
		d.WritesPerUnit = float64(d.Writes) / float64(units)
		d.SyncedPerUnit = float64(d.Synced) / float64(units)
		d.TxsPerUnit = float64(opTxs) / float64(units)
	}
	return d
}

// ---- driver ----

// Report is the JSON output.
type Report struct {
	Date          string         `json:"date"`
	Commit        string         `json:"commit"`
	Modified      string         `json:"vcs_modified"`
	GoVer         string         `json:"go"`
	OS            string         `json:"os"`
	CPUs          int            `json:"cpus"`
	Sync          string         `json:"synchronous"`
	GroupCommit   bool           `json:"group_commit"`
	RelaxedLeases bool           `json:"relaxed_leases"`
	Backend       string         `json:"backend"`
	StickyCache   int            `json:"sticky_cache_size"`
	Starts        []StartsResult `json:"starts,omitempty"`
	Chain         []ChainResult  `json:"chain,omitempty"`
	Shards        []ChainResult  `json:"shards,omitempty"`
}

func ints(s string) ([]int, error) {
	var out []int
	for _, f := range strings.Split(s, ",") {
		v, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	scenario := fs.String("scenario", "all", "starts | chain | shards | all")
	clients := fs.String("clients", "1,4,16,64", "starts: concurrent clients")
	inflight := fs.String("inflight", "1,8,32", "chain: workflows kept in flight")
	shardList := fs.String("shard-counts", "1,2,4,8", "shards scenario: shard counts")
	shards := fs.Int("shards", 4, "starts/chain: shard count")
	n := fs.Int("activities", 5, "chain/shards: sequential no-op activities per workflow")
	shardInflight := fs.Int("shards-inflight", 32, "shards scenario: workflows in flight")
	pollers := fs.Int("pollers", 16, "worker pollers per kind (workflow, activity)")
	d := fs.Duration("duration", 10*time.Second, "measurement window per point")
	warm := fs.Duration("warmup", 2*time.Second, "chain: warm-up before measuring")
	syncMode := fs.String("synchronous", "FULL", "SQLite synchronous pragma")
	fs.BoolVar(&groupCommit, "group-commit", true, "server uses group commit (ADR-0020)")
	fs.StringVar(&pgDSN, "postgres", "", "run the server on Postgres (connection string; default $TENACITY_POSTGRES)")
	fs.IntVar(&numWorkers, "workers", 1, "chain/shards: bench workers polling the queue (each with -pollers pollers per kind)")
	fs.IntVar(&stickyCache, "sticky-cache", 0, "bench worker's sticky cache size: 0 = default, -1 = off (ADR-0023)")
	fs.BoolVar(&relaxedLeases, "relaxed-leases", true, "server commits leases and heartbeats without fsync (ADR-0021)")
	dir := fs.String("dir", "", "working dir (default: temp)")
	out := fs.String("out", "", "write the JSON report here")
	_ = fs.Parse(args)
	if pgDSN == "" {
		pgDSN = os.Getenv("TENACITY_POSTGRES")
	}

	if *dir == "" {
		var err error
		if *dir, err = os.MkdirTemp("", "tenacity-bench-"); err != nil {
			return err
		}
	}
	rep := Report{Date: time.Now().UTC().Format(time.RFC3339), GoVer: runtime.Version(),
		OS: runtime.GOOS + "/" + runtime.GOARCH, CPUs: runtime.NumCPU(), Sync: *syncMode, GroupCommit: groupCommit, RelaxedLeases: relaxedLeases, StickyCache: stickyCache, Backend: store.OpenOptions{Postgres: pgDSN}.Backend()}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				rep.Commit = s.Value
			case "vcs.modified":
				rep.Modified = s.Value
			}
		}
	}
	point := 0
	sub := func() string {
		point++
		p := filepath.Join(*dir, fmt.Sprintf("p%02d", point))
		_ = os.MkdirAll(p, 0o755)
		return p
	}
	want := func(s string) bool { return *scenario == "all" || *scenario == s }

	if want("starts") {
		cs, err := ints(*clients)
		if err != nil {
			return err
		}
		for _, c := range cs {
			r, err := benchStarts(sub(), *shards, c, *d, *syncMode)
			if err != nil {
				return err
			}
			fmt.Printf("starts   shards=%d clients=%-3d  %7.1f starts/s  latency p50 %.2f ms  p99 %.2f ms  (n=%d, errors=%d)  commits/s %.0f  batch %.1f\n",
				r.Shards, r.Clients, r.PerSecond, r.StartLatMs.P50, r.StartLatMs.P99, r.Started, r.Errors, r.Commits.PerSec, r.Commits.MeanBatch)
			rep.Starts = append(rep.Starts, r)
		}
	}
	printChain := func(tag string, r ChainResult) {
		fmt.Printf("%-8s shards=%d inflight=%-3d  %6.1f wf/s (%6.1f act/s)  e2e p50 %.1f ms p99 %.1f ms  dispatch p50 %.2f ms p99 %.2f ms  (n=%d, failed=%d, client_errors=%d)  commits/s %.0f  batch %.1f  txs/wf %.1f  writes/wf %.1f  fsyncs/wf %.1f\n",
			tag, r.Shards, r.InFlight, r.PerSecond, r.ActivitiesSec, r.EndToEnd.P50, r.EndToEnd.P99, r.Dispatch.P50, r.Dispatch.P99, r.Completed, r.Failed, r.ClientErrors, r.Commits.PerSec, r.Commits.MeanBatch, r.Commits.TxsPerUnit, r.Commits.WritesPerUnit, r.Commits.SyncedPerUnit)
		sd := r.Sticky
		fmt.Printf("         sticky: tasks %d (tail %d)  events/task %.1f  hits %d replays %d stale %d fetches %d  worker exec %.3f ms/task %.2f ms/wf\n",
			sd.WorkflowTasks, sd.TailTasks, sd.EventsPerTask, sd.Hits, sd.Replays, sd.Stale, sd.Fetches, sd.ExecMsPerTask, sd.ExecMsPerWf)
	}
	if want("chain") {
		ks, err := ints(*inflight)
		if err != nil {
			return err
		}
		for _, k := range ks {
			r, err := benchChain(sub(), *shards, *n, k, *pollers, *warm, *d, *syncMode)
			if err != nil {
				return err
			}
			printChain("chain", r)
			rep.Chain = append(rep.Chain, r)
		}
	}
	if want("shards") {
		ss, err := ints(*shardList)
		if err != nil {
			return err
		}
		for _, s := range ss {
			r, err := benchChain(sub(), s, *n, *shardInflight, *pollers, *warm, *d, *syncMode)
			if err != nil {
				return err
			}
			printChain("shards", r)
			rep.Shards = append(rep.Shards, r)
		}
	}
	if *out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			return err
		}
	}
	return nil
}
