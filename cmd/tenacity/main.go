// Command tenacity runs the server, a worker, or client operations.
//
//	tenacity server   [-data-dir tenacity-data] [-shards 4] [-addr 127.0.0.1:7233]
//	tenacity server   -node-id 1 -peers 1=127.0.0.1:7201,2=127.0.0.1:7202,3=127.0.0.1:7203 [-data-dir D]
//	tenacity worker   [-server URL[,URL...]] [-queue default]
//	tenacity start    -type T [-id ID] [-input JSON] [-queue default] [-wait]
//	tenacity describe ID
//	tenacity history  ID [-json]
//	tenacity list     [-status RUNNING] [-limit 20]
//	tenacity signal   ID -name approve [-input JSON]
//	tenacity replay   ID | -file F | -check   (replay debugger, ADR-0017)
//	tenacity trace    ID [-otlp URL] [-json]   (OpenTelemetry spans from history, ADR-0018)
//	tenacity approvals ID
//	tenacity approve  ID -id REQUEST [-reject] [-by NAME] [-note TEXT]
//	tenacity dev      [-data-dir .tenacity-dev]   (server + example worker, one process)
//	tenacity keygen   -name NAME [-role client|worker|admin]
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/examples"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/cluster"
	"github.com/kaushik-3009/tenacity/internal/raft"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/internal/verify"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/debugger"
	"github.com/kaushik-3009/tenacity/sdk/worker"
)

const usage = `usage: tenacity <command> [flags]

commands:
  dev        run a local server and an example worker in one process
  server     run the server (SQLite or Postgres; -auth-keys, -tls-cert)
  keygen     create an API key for -auth-keys
  health     check that a server answers (exit status 0 or 1)
  version    print the version
  worker     run a worker hosting the example workflows
  start      start a workflow
  describe   show a workflow's latest run
  history    print a workflow's event history
  list       list runs
  verify     check history invariants offline (reads the SQLite file)
  signal     send a signal to a running workflow
  cancel     ask a running workflow to stop (it decides how)
  terminate  close a running workflow at once, without running its code
  schedule   create, list, pause, trigger or delete schedules (cron or interval)
  replay     replay a run against this binary's workflow code, task by task
  trace      OpenTelemetry trace of a run, from its history (tree, OTLP JSON or export)
  approvals  list a workflow's pending approval requests
  approve    approve or reject an approval request

Server address for client commands: -server flag or $TENACITY_SERVER
(default http://127.0.0.1:7233). API key: $TENACITY_API_KEY. Extra CA
certificate for https: $TENACITY_CA_FILE.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "server":
		err = runServer(args)
	case "worker":
		err = runWorker(args)
	case "start":
		err = runStart(args)
	case "describe":
		err = runDescribe(args)
	case "history":
		err = runHistory(args)
	case "list":
		err = runList(args)
	case "verify":
		err = runVerify(args)
	case "signal":
		err = runSignal(args)
	case "cancel":
		err = runCancel(args, false)
	case "terminate":
		err = runCancel(args, true)
	case "schedule":
		err = runSchedule(args)
	case "replay":
		err = debugger.Main(args, examples.Register, agent.Annotate, os.Stdout)
	case "trace":
		err = runTrace(args)
	case "approvals":
		err = runApprovals(args)
	case "dev":
		err = runDev(args)
	case "health":
		err = runHealth(args)
	case "version", "-version", "--version":
		fmt.Println("tenacity", version)
		return
	case "keygen":
		err = runKeygen(args)
	case "approve":
		err = runApprove(args)
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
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

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt)
}

func runServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	dataDir := fs.String("data-dir", "tenacity-data", "data directory (one SQLite file per shard)")
	numShards := fs.Int("shards", 0, "shard count when creating a new data dir (default 4); fixed at creation, must match if given for an existing dir")
	addr := fs.String("addr", "127.0.0.1:7233", "listen address")
	pollTimeout := fs.Duration("poll-timeout", 20*time.Second, "long-poll timeout")
	wfTimeout := fs.Duration("workflow-task-timeout", 10*time.Second, "workflow task lease")
	sync := fs.String("synchronous", "FULL", "SQLite synchronous pragma (FULL for durability)")
	groupCommit := fs.Bool("group-commit", true, "commit concurrent transactions together, one fsync per batch (ADR-0020)")
	relaxedLeases := fs.Bool("relaxed-leases", true, "commit leases and heartbeats without fsync; they survive process crashes, not power loss (ADR-0021)")
	pg := fs.String("postgres", "", "Postgres connection string; store shards in Postgres instead of -data-dir (ADR-0024). Default: $TENACITY_POSTGRES")
	pgNS := fs.String("pg-namespace", "tenacity", "Postgres: schema prefix (<ns>_meta, <ns>_s0000, ...)")
	verbose := fs.Bool("v", false, "debug logging")
	nf := netFlags(fs, addr)
	nodeID := fs.Uint64("node-id", 0, "cluster mode: this node's ID in -peers (0 = single-node mode)")
	peers := fs.String("peers", "", "cluster mode: all nodes as id=host:port,... (this node listens on its own entry; -addr is ignored)")
	deadAfter := fs.Duration("dead-after", 3*time.Second, "cluster mode: a node whose heartbeat has not changed for this long is dead")
	retention := fs.Duration("retention", 0, "delete closed runs and their history this long after they close (0 = keep forever, ADR-0029)")
	otlpEndpoint := fs.String("otlp-endpoint", "", "send each closed run's trace to this OTLP/HTTP traces URL, e.g. http://localhost:4318/v1/traces (default: $OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, or $OTEL_EXPORTER_OTLP_ENDPOINT + /v1/traces; headers from $OTEL_EXPORTER_OTLP_HEADERS)")
	otlpService := fs.String("otlp-service", "tenacity", "service.name of exported traces")
	_ = fs.Parse(args)
	if *pg == "" {
		*pg = os.Getenv("TENACITY_POSTGRES")
	}
	if *otlpEndpoint == "" {
		*otlpEndpoint = otlpFromEnv()
	}

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	if *nodeID != 0 {
		if *pg != "" {
			return errors.New("cluster mode with -postgres is not supported yet (ADR-0024)")
		}
		if nf.keysFile() != "" || *nf.tlsCert != "" {
			return errors.New("cluster mode with API keys or TLS is not supported yet: run nodes on a private network (ADR-0025)")
		}
		if *otlpEndpoint != "" {
			return errors.New("cluster mode with -otlp-endpoint is not supported yet")
		}
		if _, statErr := os.Stat(filepath.Join(*dataDir, "cluster.json")); *numShards == 0 && os.IsNotExist(statErr) {
			*numShards = 4
		}
		cfg := server.DefaultConfig()
		cfg.PollTimeout = *pollTimeout
		cfg.WorkflowTaskTimeout = *wfTimeout
		cfg.Retention = *retention
		return runClusterServer(log, raft.NodeID(*nodeID), *peers, *dataDir, *numShards, *sync, *deadAfter, cfg)
	}

	open := store.OpenOptions{Postgres: *pg, PGNamespace: *pgNS, DataDir: *dataDir, NumShards: *numShards,
		Synchronous: *sync, NoGroupCommit: !*groupCommit, NoRelaxedTx: !*relaxedLeases}
	shards, meta, closeShards, err := store.Open(context.Background(), open)
	if err != nil {
		return err
	}
	defer closeShards()

	cfg := server.DefaultConfig()
	cfg.PollTimeout = *pollTimeout
	cfg.WorkflowTaskTimeout = *wfTimeout
	cfg.Retention = *retention
	cfg.Logger = log
	svc := server.New(shards, clock.Real{}, cfg)
	if *otlpEndpoint != "" {
		svc.EnableTraceExport(server.TraceExport{Endpoint: *otlpEndpoint, Service: *otlpService, Headers: otlpHeaders()})
	}

	ctx, cancel := signalContext()
	defer cancel()
	go svc.RunReaper(ctx)
	go svc.RunTaskScanner(ctx)
	go svc.RunTimers(ctx)
	go svc.RunRetention(ctx)
	go svc.RunTransfers(ctx)
	go svc.RunSchedules(ctx)
	go svc.RunTraceExport(ctx)

	where := []any{"backend", open.Backend(), "shards", meta.NumShards}
	if *retention > 0 {
		where = append(where, "retention", *retention)
	}
	if *otlpEndpoint != "" {
		where = append(where, "otlp_endpoint", *otlpEndpoint) // headers are never logged
	}
	if *pg == "" {
		where = append(where, "data_dir", *dataDir, "synchronous", *sync)
	} else {
		where = append(where, "pg_namespace", *pgNS) // never the connection string: it may hold a password
	}
	return serve(ctx, log, nf, svc.Handler(), where)
}

func runWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL, or a comma-separated list of every cluster node (one poller set per node)")
	queue := fs.String("queue", "default", "task queue")
	id := fs.String("id", "", "worker id (default host:pid)")
	_ = fs.Parse(args)

	g := worker.NewGroup(*srv, worker.Options{TaskQueue: *queue, WorkerID: *id}, examples.Register)
	ctx, cancel := signalContext()
	defer cancel()
	slog.Info("worker started", "id", g[0].ID(), "queue", *queue, "servers", *srv)
	return g.Run(ctx)
}

func runStart(args []string) error {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL, or a comma-separated list of every cluster node (one poller set per node)")
	typ := fs.String("type", "", "workflow type (required)")
	id := fs.String("id", "", "workflow id (default: <type>-<unix nanos>)")
	input := fs.String("input", "null", "workflow input as JSON")
	queue := fs.String("queue", "default", "task queue")
	wait := fs.Bool("wait", false, "wait for the run to close and print the result")
	timeout := fs.Duration("timeout", time.Minute, "max time to wait with -wait")
	_ = fs.Parse(args)
	if *typ == "" {
		return errors.New("-type is required")
	}
	if !json.Valid([]byte(*input)) {
		return fmt.Errorf("-input is not valid JSON: %s", *input)
	}
	if *id == "" {
		*id = fmt.Sprintf("%s-%d", strings.ToLower(*typ), time.Now().UnixNano())
	}
	c := client.New(*srv)
	ctx := context.Background()
	runID, err := c.StartWorkflow(ctx, *id, *typ, *queue, json.RawMessage(*input))
	if err != nil {
		return err
	}
	fmt.Printf("started workflow_id=%s run_id=%s\n", *id, runID)
	if !*wait {
		return nil
	}
	wctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	info, err := c.WaitForClose(wctx, *id, 50*time.Millisecond)
	if err != nil {
		return err
	}
	return printJSON(info)
}

func oneArg(fs *flag.FlagSet, args []string) (string, error) {
	// Accept "ID -flag" as well as "-flag ID".
	var pos []string
	for len(args) > 0 {
		if err := fs.Parse(args); err != nil {
			return "", err
		}
		args = fs.Args()
		if len(args) > 0 {
			pos = append(pos, args[0])
			args = args[1:]
		}
	}
	if len(pos) != 1 {
		return "", fmt.Errorf("%s: expected exactly one workflow id", fs.Name())
	}
	return pos[0], nil
}

func runDescribe(args []string) error {
	fs := flag.NewFlagSet("describe", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL, or a comma-separated list of every cluster node (one poller set per node)")
	id, err := oneArg(fs, args)
	if err != nil {
		return err
	}
	info, err := client.New(*srv).Describe(context.Background(), id)
	if err != nil {
		return err
	}
	return printJSON(info)
}

func runHistory(args []string) error {
	fs := flag.NewFlagSet("history", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL, or a comma-separated list of every cluster node (one poller set per node)")
	asJSON := fs.Bool("json", false, "print raw JSON events")
	id, err := oneArg(fs, args)
	if err != nil {
		return err
	}
	h, err := client.New(*srv).History(context.Background(), id)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(h)
	}
	fmt.Printf("run_id=%s  events=%d\n", h.RunID, len(h.Events))
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTIME\tTYPE\tDETAILS")
	for _, ev := range h.Events {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\n", ev.ID, ev.Time.Format("15:04:05.000"), ev.Type, details(ev))
	}
	return tw.Flush()
}

func details(ev api.Event) string {
	var parts []string
	add := func(k string, v any) { parts = append(parts, fmt.Sprintf("%s=%v", k, v)) }
	switch ev.Type {
	case api.EventWorkflowStarted:
		add("type", ev.WorkflowType)
		add("input", string(ev.Input))
		if ev.Parent != nil {
			add("parent", fmt.Sprintf("%s#%d", ev.Parent.WorkflowID, ev.Parent.Seq))
		}
		if ev.ContinuedFromRunID != "" {
			add("continued_from", ev.ContinuedFromRunID)
		}
		if ev.ScheduleID != "" {
			add("schedule", ev.ScheduleID)
		}
	case api.EventWorkflowContinuedAsNew:
		add("new_run", ev.NewRunID)
		add("input", string(ev.Input))
	case api.EventChildWorkflowScheduled:
		add("seq", ev.Seq)
		add("child", ev.ChildWorkflowID)
		add("type", ev.WorkflowType)
		add("input", string(ev.Input))
	case api.EventChildWorkflowStarted:
		add("seq", ev.Seq)
		add("child", ev.ChildWorkflowID)
		add("run", ev.ChildRunID)
	case api.EventChildWorkflowCompleted:
		add("seq", ev.Seq)
		add("child", ev.ChildWorkflowID)
		add("result", string(ev.Result))
	case api.EventChildWorkflowFailed:
		add("seq", ev.Seq)
		add("child", ev.ChildWorkflowID)
		if ev.ChildStatus != "" {
			add("status", ev.ChildStatus)
		}
		add("error", fmt.Sprintf("%q", ev.Failure.Error()))
	case api.EventWorkflowTaskCompleted:
		add("seen", ev.SeenEventID)
		add("worker", ev.WorkerID)
	case api.EventActivityScheduled:
		add("seq", ev.Seq)
		add("name", ev.ActivityName)
		add("input", string(ev.Input))
		add("key", ev.IdempotencyKey)
	case api.EventActivityCompleted:
		add("seq", ev.Seq)
		add("attempt", ev.Attempt)
		add("result", string(ev.Result))
	case api.EventActivityAttemptFailed, api.EventActivityFailed:
		add("seq", ev.Seq)
		add("attempt", ev.Attempt)
		add("error", fmt.Sprintf("%q", ev.Failure.Error()))
	case api.EventWorkflowCompleted:
		add("result", string(ev.Result))
	case api.EventWorkflowFailed:
		add("error", fmt.Sprintf("%q", ev.Failure.Error()))
	case api.EventTimerStarted:
		add("seq", ev.Seq)
		add("duration", ev.TimerDuration)
	case api.EventTimerFired:
		add("seq", ev.Seq)
	case api.EventSignalReceived:
		add("name", ev.SignalName)
		add("payload", string(ev.Input))
	case api.EventMarkerRecorded:
		add("name", ev.MarkerName)
		add("value", string(ev.Input))
	case api.EventWorkflowCancelRequested, api.EventWorkflowTerminated:
		if ev.Failure != nil {
			add("reason", fmt.Sprintf("%q", ev.Failure.Message))
		}
	}
	return strings.Join(parts, " ")
}

func runList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL, or a comma-separated list of every cluster node (one poller set per node)")
	status := fs.String("status", "", "filter by status (RUNNING, COMPLETED, FAILED, CANCELED, TERMINATED, CONTINUED_AS_NEW)")
	limit := fs.Int("limit", 20, "max runs")
	_ = fs.Parse(args)
	resp, err := client.New(*srv).List(context.Background(), api.Status(strings.ToUpper(*status)), *limit)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "WORKFLOW_ID\tTYPE\tSTATUS\tEVENTS\tCREATED")
	for _, r := range resp.Runs {
		status := string(r.Status)
		if r.LastTaskFailure != nil {
			status += " (task failing: " + r.LastTaskFailure.Type + ")"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\n", r.WorkflowID, r.WorkflowType, status, r.NextEventID-1, r.CreatedAt.Format(time.RFC3339))
	}
	return tw.Flush()
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func runVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	dataDir := fs.String("data-dir", "tenacity-data", "data directory")
	replay := fs.Bool("replay", true, "replay histories of the example workflow types (I4)")
	quiescent := fs.Bool("quiescent", false, "treat RUNNING runs without pending tasks as violations (I7)")
	pg := fs.String("postgres", "", "Postgres connection string (instead of -data-dir). Default: $TENACITY_POSTGRES")
	pgNS := fs.String("pg-namespace", "tenacity", "Postgres: schema prefix")
	asJSON := fs.Bool("json", false, "print the full report as JSON")
	_ = fs.Parse(args)
	if *pg == "" {
		*pg = os.Getenv("TENACITY_POSTGRES")
	}

	if *pg == "" {
		if _, err := os.Stat(filepath.Join(*dataDir, "cluster.json")); err != nil {
			return fmt.Errorf("no data dir at %s: %w", *dataDir, err)
		}
	}
	shards, _, closeShards, err := store.Open(context.Background(), store.OpenOptions{Postgres: *pg, PGNamespace: *pgNS, DataDir: *dataDir})
	if err != nil {
		return err
	}
	defer closeShards()
	opts := verify.Options{Quiescent: *quiescent}
	if *replay {
		w := worker.New(nil, worker.Options{TaskQueue: "verify", WorkerID: "verify"})
		examples.Register(w)
		opts.Workflows = w.WorkflowFuncs()
	}
	rep, err := verify.Check(context.Background(), shards, opts)
	if err != nil {
		return err
	}
	if *asJSON {
		if err := printJSON(rep); err != nil {
			return err
		}
	} else {
		fmt.Printf("shards=%d runs=%d events=%d replayed=%d status=%v idle_running=%d violations=%d\n",
			rep.Shards, rep.Runs, rep.Events, rep.Replayed, rep.ByStatus, len(rep.Idle), len(rep.Violations))
		for _, v := range rep.Violations {
			fmt.Println("  " + v.String())
		}
	}
	if !rep.OK() {
		return fmt.Errorf("%d invariant violation(s)", len(rep.Violations))
	}
	return nil
}

func runSignal(args []string) error {
	fs := flag.NewFlagSet("signal", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL, or a comma-separated list of every cluster node (one poller set per node)")
	name := fs.String("name", "", "signal name (required)")
	input := fs.String("input", "null", "signal payload as JSON")
	id, err := oneArg(fs, args)
	if err != nil {
		return err
	}
	if *name == "" {
		return errors.New("-name is required")
	}
	if !json.Valid([]byte(*input)) {
		return fmt.Errorf("-input is not valid JSON: %s", *input)
	}
	if err := client.New(*srv).SignalWorkflow(context.Background(), id, *name, json.RawMessage(*input)); err != nil {
		return err
	}
	fmt.Printf("signalled %s: %s\n", id, *name)
	return nil
}

// runCancel sends a cancel request, or terminates the run (ADR-0029).
func runCancel(args []string, terminate bool) error {
	name := "cancel"
	if terminate {
		name = "terminate"
	}
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	reason := fs.String("reason", "", "why (recorded in history)")
	id, err := oneArg(fs, args)
	if err != nil {
		return err
	}
	c := client.New(*srv)
	if terminate {
		if err := c.TerminateWorkflow(context.Background(), id, *reason); err != nil {
			return err
		}
		fmt.Printf("terminated %s\n", id)
		return nil
	}
	if err := c.CancelWorkflow(context.Background(), id, *reason); err != nil {
		return err
	}
	fmt.Printf("cancel requested for %s\n", id)
	return nil
}

// otlpFromEnv returns the traces endpoint from the standard OTel variables.
func otlpFromEnv() string {
	if v := os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"); v != "" {
		return v
	}
	if v := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"); v != "" {
		return strings.TrimSuffix(v, "/") + "/v1/traces"
	}
	return ""
}

// otlpHeaders parses $OTEL_EXPORTER_OTLP_HEADERS (k1=v1,k2=v2).
func otlpHeaders() map[string]string {
	h := map[string]string{}
	for _, kv := range strings.Split(os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"), ",") {
		if k, v, ok := strings.Cut(kv, "="); ok && strings.TrimSpace(k) != "" {
			h[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return h
}

// runClusterServer runs one node of a cluster (ADR-0014): every node shares
// dataDir; shard ownership is decided through the metadata Raft group.
func runClusterServer(log *slog.Logger, id raft.NodeID, peerList, dataDir string, shards int, sync string, deadAfter time.Duration, cfg server.Config) error {
	peers, err := cluster.ParsePeers(peerList)
	if err != nil {
		return err
	}
	self, ok := peers[id]
	if !ok {
		return fmt.Errorf("-node-id %d is not in -peers", id)
	}
	n, err := cluster.Start(cluster.Config{ID: id, Peers: peers, DataDir: dataDir, Shards: shards, Synchronous: sync,
		Server: cfg, DeadAfter: deadAfter, Logger: log})
	if err != nil {
		return err
	}
	defer n.Close()
	ln, err := net.Listen("tcp", strings.TrimPrefix(self, "http://"))
	if err != nil {
		return err
	}
	ctx, cancel := signalContext()
	defer cancel()
	srv := &http.Server{Handler: n.Handler, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = srv.Shutdown(shCtx)
	}()
	log.Info("tenacity cluster node listening", "node", id, "addr", ln.Addr().String(), "data_dir", dataDir)
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
