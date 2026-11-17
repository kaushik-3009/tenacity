// Command tenacity runs the server, a worker, or client operations.
//
//	tenacity server   [-data-dir tenacity-data] [-shards 4] [-addr 127.0.0.1:7233]
//	tenacity worker   [-server URL] [-queue default]
//	tenacity start    -type T [-id ID] [-input JSON] [-queue default] [-wait]
//	tenacity describe ID
//	tenacity history  ID [-json]
//	tenacity list     [-status RUNNING] [-limit 20]
//	tenacity signal   ID -name approve [-input JSON]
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

	"tenacity/api"
	"tenacity/examples"
	"tenacity/internal/clock"
	"tenacity/internal/server"
	"tenacity/internal/store"
	"tenacity/internal/verify"
	"tenacity/sdk/client"
	"tenacity/sdk/worker"
)

const usage = `usage: tenacity <command> [flags]

commands:
  server     run the server (history + matching + reaper) on a SQLite file
  worker     run a worker hosting the example workflows
  start      start a workflow
  describe   show a workflow's latest run
  history    print a workflow's event history
  list       list runs
  verify     check history invariants offline (reads the SQLite file)
  signal     send a signal to a running workflow

Server address for client commands: -server flag or $TENACITY_SERVER
(default http://127.0.0.1:7233).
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
	verbose := fs.Bool("v", false, "debug logging")
	_ = fs.Parse(args)

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	if _, statErr := os.Stat(filepath.Join(*dataDir, "cluster.json")); *numShards == 0 && os.IsNotExist(statErr) {
		*numShards = 4
	}
	shards, meta, err := store.OpenCluster(*dataDir, *numShards, store.SQLiteOptions{Synchronous: *sync})
	if err != nil {
		return err
	}
	defer store.CloseAll(shards)

	cfg := server.DefaultConfig()
	cfg.PollTimeout = *pollTimeout
	cfg.WorkflowTaskTimeout = *wfTimeout
	cfg.Logger = log
	svc := server.New(store.AsStores(shards), clock.Real{}, cfg)

	ctx, cancel := signalContext()
	defer cancel()
	go svc.RunReaper(ctx)
	go svc.RunTaskScanner(ctx)
	go svc.RunTimers(ctx)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: svc.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = srv.Shutdown(shCtx)
	}()
	log.Info("tenacity server listening", "addr", ln.Addr().String(), "data_dir", *dataDir, "shards", meta.NumShards, "synchronous", *sync)
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func runWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	queue := fs.String("queue", "default", "task queue")
	id := fs.String("id", "", "worker id (default host:pid)")
	_ = fs.Parse(args)

	w := worker.New(client.New(*srv), worker.Options{TaskQueue: *queue, WorkerID: *id})
	examples.Register(w)
	ctx, cancel := signalContext()
	defer cancel()
	slog.Info("worker started", "id", w.ID(), "queue", *queue, "server", *srv)
	return w.Run(ctx)
}

func runStart(args []string) error {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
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
	srv := fs.String("server", defaultServer(), "server URL")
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
	srv := fs.String("server", defaultServer(), "server URL")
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
	}
	return strings.Join(parts, " ")
}

func runList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	srv := fs.String("server", defaultServer(), "server URL")
	status := fs.String("status", "", "filter by status (RUNNING, COMPLETED, FAILED)")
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
	asJSON := fs.Bool("json", false, "print the full report as JSON")
	_ = fs.Parse(args)

	shards, _, err := store.OpenCluster(*dataDir, 0, store.SQLiteOptions{})
	if err != nil {
		return err
	}
	defer store.CloseAll(shards)
	opts := verify.Options{Quiescent: *quiescent}
	if *replay {
		w := worker.New(nil, worker.Options{TaskQueue: "verify", WorkerID: "verify"})
		examples.Register(w)
		opts.Workflows = w.WorkflowFuncs()
	}
	rep, err := verify.Check(context.Background(), store.AsStores(shards), opts)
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
	srv := fs.String("server", defaultServer(), "server URL")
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
