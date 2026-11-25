// Package debugger is the replay debugger: it re-executes the workflow code
// a binary has registered against a run's recorded history and shows, task
// by task, what the code received, logged and issued, and whether that still
// matches what history recorded (ADR-0004). Nothing is sent to the server;
// activities are not run (their recorded results are replayed).
//
// Embed it in any binary that registers workflows:
//
//	err := debugger.Main(os.Args[2:], myapp.Register)
package debugger

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/client"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// Options control the timeline output.
type Options struct {
	// Full prints payloads in full instead of truncating them.
	Full bool
	// Annotate may add a note to an event line (e.g. LLM token usage).
	Annotate func(api.Event) string
}

// Outcome summarises a replay.
type Outcome struct {
	Tasks       int  // recorded workflow tasks replayed
	Matches     bool // code agrees with every recorded task
	Closed      bool // history already has a terminal event
	NextCommand int  // commands the code would issue next (open runs)
	Err         error
}

// Timeline replays history with fn and writes a task-by-task account to w.
func Timeline(w io.Writer, fn workflow.Func, info workflow.Info, history []api.Event, opts Options) Outcome {
	p := printer{w: w, opts: opts}
	var out Outcome
	res, err := workflow.ReplayWith(fn, info, history, workflow.ReplayOptions{OnTask: func(tt workflow.TaskTrace) {
		if !tt.New {
			out.Tasks = tt.Task
		}
		p.task(tt)
	}})
	out.Err = err
	switch {
	case err != nil:
		var nd *workflow.NonDeterminismError
		if errors.As(err, &nd) {
			fmt.Fprintf(w, "\noutcome: DIVERGES at workflow task %d: %s\n", nd.WorkflowTask, nd.Reason)
			fmt.Fprintf(w, "  history: %s\n  code:    %s\n", nd.HistoryDesc, nd.ReplayedDesc)
		} else {
			fmt.Fprintf(w, "\noutcome: replay failed: %v\n", err)
		}
	case res.Closed:
		out.Matches, out.Closed = true, true
		fmt.Fprintf(w, "\noutcome: code matches history (%d workflow tasks, run closed)\n", out.Tasks)
	default:
		out.Matches, out.NextCommand = true, len(res.Commands)
		fmt.Fprintf(w, "\noutcome: code matches history (%d workflow tasks); run is open, next task issues %d command(s)\n", out.Tasks, len(res.Commands))
	}
	return out
}

type printer struct {
	w    io.Writer
	opts Options
}

func (p printer) payload(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return "-"
	}
	if !p.opts.Full && len(s) > 100 {
		return s[:97] + "..."
	}
	return s
}

func (p printer) note(ev api.Event) string {
	if p.opts.Annotate == nil {
		return ""
	}
	if n := p.opts.Annotate(ev); n != "" {
		return "  [" + n + "]"
	}
	return ""
}

func (p printer) task(tt workflow.TaskTrace) {
	head := fmt.Sprintf("task %d  @ %s", tt.Task, tt.Now.UTC().Format("2006-01-02 15:04:05.000"))
	if tt.New {
		head += "  (new: past the end of history, not recorded yet)"
	}
	fmt.Fprintf(p.w, "\n%s\n", head)
	for _, ev := range tt.Delivered {
		fmt.Fprintf(p.w, "  <- #%-4d %s%s\n", ev.ID, p.event(ev), p.note(ev))
	}
	for _, l := range tt.Logs {
		fmt.Fprintf(p.w, "  log      %s%s\n", l.Msg, attrs(l.Attrs))
	}
	for i, c := range tt.Issued {
		mark := ""
		switch {
		case tt.New:
		case i < len(tt.Recorded):
			mark = fmt.Sprintf("  = #%d", tt.Recorded[i].ID)
		}
		fmt.Fprintf(p.w, "  ->       %s%s\n", p.command(c), mark)
	}
	if !tt.New {
		for i := len(tt.Issued); i < len(tt.Recorded); i++ {
			fmt.Fprintf(p.w, "  missing  #%d %s (recorded, not issued by the code)\n", tt.Recorded[i].ID, tt.Recorded[i].Type)
		}
	}
	if tt.Err != nil {
		fmt.Fprintf(p.w, "  !! %v\n", firstLine(tt.Err.Error()))
	}
}

func (p printer) event(ev api.Event) string {
	switch ev.Type {
	case api.EventActivityCompleted:
		return fmt.Sprintf("%s seq=%d %s -> %s", ev.Type, ev.Seq, ev.ActivityName, p.payload(ev.Result))
	case api.EventActivityFailed:
		f := api.Failure{}
		if ev.Failure != nil {
			f = *ev.Failure
		}
		return fmt.Sprintf("%s seq=%d %s attempt=%d type=%s: %s", ev.Type, ev.Seq, ev.ActivityName, ev.Attempt, f.Type, f.Message)
	case api.EventTimerFired:
		return fmt.Sprintf("%s seq=%d", ev.Type, ev.Seq)
	case api.EventSignalReceived:
		return fmt.Sprintf("%s %s %s", ev.Type, ev.SignalName, p.payload(ev.Input))
	case api.EventMarkerRecorded:
		return fmt.Sprintf("%s %s %s", ev.Type, ev.MarkerName, p.payload(ev.Input))
	case api.EventWorkflowCancelRequested, api.EventWorkflowTerminated:
		if ev.Failure != nil {
			return fmt.Sprintf("%s reason=%q", ev.Type, ev.Failure.Message)
		}
	case api.EventChildWorkflowCompleted:
		return fmt.Sprintf("%s seq=%d %s -> %s", ev.Type, ev.Seq, ev.ChildWorkflowID, p.payload(ev.Result))
	case api.EventChildWorkflowFailed:
		f := api.Failure{}
		if ev.Failure != nil {
			f = *ev.Failure
		}
		return fmt.Sprintf("%s seq=%d %s status=%s type=%s: %s", ev.Type, ev.Seq, ev.ChildWorkflowID, ev.ChildStatus, f.Type, f.Message)
	}
	return string(ev.Type)
}

func (p printer) command(c api.Command) string {
	switch c.Type {
	case api.CommandScheduleActivity:
		return fmt.Sprintf("schedule activity seq=%d %s %s", c.Seq, c.ActivityName, p.payload(c.Input))
	case api.CommandStartTimer:
		return fmt.Sprintf("start timer seq=%d %v", c.Seq, c.TimerDuration)
	case api.CommandCompleteWorkflow:
		return "complete workflow " + p.payload(c.Result)
	case api.CommandFailWorkflow:
		return "fail workflow: " + c.Failure.Error()
	case api.CommandRecordMarker:
		return fmt.Sprintf("record marker %s %s", c.MarkerName, p.payload(c.Input))
	case api.CommandStartChildWorkflow:
		return fmt.Sprintf("start child workflow seq=%d %s id=%s %s", c.Seq, c.WorkflowType, c.ChildWorkflowID, p.payload(c.Input))
	case api.CommandContinueAsNew:
		return "continue as new " + p.payload(c.Input)
	}
	return string(c.Type)
}

func attrs(kv []any) string {
	var b strings.Builder
	for i := 0; i < len(kv); i += 2 {
		if i+1 < len(kv) {
			fmt.Fprintf(&b, " %v=%v", kv[i], kv[i+1])
		} else {
			fmt.Fprintf(&b, " %v", kv[i])
		}
	}
	return b.String()
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// CheckResult is the outcome of replaying one run in Check.
type CheckResult struct {
	WorkflowID, RunID, WorkflowType string
	Status                          string // OK, DIVERGES, UNSUPPORTED_VERSION, UNKNOWN_TYPE, ERROR
	Detail                          string
	// Versions are the versions GetVersion returned for this run, by change
	// ID. A change the run has not reached yet is absent.
	Versions map[string]int
}

// Check replays one history against the registered code without printing a
// timeline. Use it as a deploy gate: run it over recent histories before
// shipping new workflow code.
func Check(fns map[string]workflow.Func, workflowID string, h api.HistoryResponse) CheckResult {
	r := CheckResult{WorkflowID: workflowID, RunID: h.RunID}
	if len(h.Events) == 0 {
		r.Status, r.Detail = "ERROR", "empty history"
		return r
	}
	r.WorkflowType = h.Events[0].WorkflowType
	fn, ok := fns[r.WorkflowType]
	if !ok {
		r.Status = "UNKNOWN_TYPE"
		return r
	}
	res, err := workflow.Replay(fn, workflow.Info{WorkflowID: workflowID, RunID: h.RunID, WorkflowType: r.WorkflowType, TaskQueue: h.Events[0].TaskQueue}, h.Events)
	var nd *workflow.NonDeterminismError
	var ve *workflow.VersionError
	switch {
	case err == nil:
		r.Status, r.Versions = "OK", res.Versions
	case errors.As(err, &ve):
		r.Status, r.Detail = "UNSUPPORTED_VERSION", fmt.Sprintf("change %q at version %d, code supports %d..%d", ve.ChangeID, ve.Version, ve.Min, ve.Max)
	case errors.As(err, &nd):
		r.Status, r.Detail = "DIVERGES", fmt.Sprintf("task %d: %s", nd.WorkflowTask, nd.Reason)
	default:
		r.Status, r.Detail = "ERROR", firstLine(err.Error())
	}
	return r
}

// ErrDiverged is returned by Main when some run no longer replays.
var ErrDiverged = errors.New("debugger: workflow code diverges from recorded history")

const usage = `usage:
  replay ID [-server URL] [-full]       timeline of the run's latest history against this binary's code
  replay [ID] -file history.json [-full] same, from 'tenacity history ID -json' output
  replay -check [-status S] [-limit N]  replay many runs; exits non-zero if any diverge,
                                        and counts the runs on each GetVersion version`

// Main implements the replay command for a binary whose workflows are
// registered by register. annotate may be nil.
func Main(args []string, register func(*worker.Worker), annotate func(api.Event) string, stdout io.Writer) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fs.SetOutput(stdout)
	fs.Usage = func() { fmt.Fprintln(stdout, usage) }
	srv := fs.String("server", defaultServer(), "server URL")
	file := fs.String("file", "", "read history JSON from this file instead of the server")
	full := fs.Bool("full", false, "print payloads in full")
	check := fs.Bool("check", false, "replay many runs and report divergences")
	status := fs.String("status", "", "with -check: only runs with this status (RUNNING, COMPLETED, ...)")
	limit := fs.Int("limit", 100, "with -check: how many runs")
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil
			}
			return err
		}
		args = fs.Args()
		if len(args) == 0 {
			break
		}
		pos, args = append(pos, args[0]), args[1:]
	}

	w := worker.New(nil, worker.Options{WorkerID: "replay-debugger"})
	register(w)
	fns := w.WorkflowFuncs()
	ctx := context.Background()
	c := client.New(*srv)

	if *check {
		list, err := c.List(ctx, api.Status(*status), *limit)
		if err != nil {
			return err
		}
		bad := 0
		vc := versionCounts{}
		for _, run := range list.Runs {
			// Each listed run's own history: the latest run's would replay
			// the end of a continue-as-new chain once per run in it.
			h, err := c.RunHistory(ctx, run.WorkflowID, run.RunID)
			var r CheckResult
			if err != nil {
				r = CheckResult{WorkflowID: run.WorkflowID, RunID: run.RunID, WorkflowType: run.WorkflowType, Status: "ERROR", Detail: err.Error()}
			} else {
				r = Check(fns, run.WorkflowID, h)
			}
			vc.add(r.Versions)
			if r.Status == "DIVERGES" || r.Status == "UNSUPPORTED_VERSION" || r.Status == "ERROR" {
				bad++
			}
			fmt.Fprintf(stdout, "%-19s %-24s %-16s %s\n", r.Status, r.WorkflowID, r.WorkflowType, r.Detail)
		}
		vc.print(stdout)
		fmt.Fprintf(stdout, "%d runs replayed, %d diverged or failed\n", len(list.Runs), bad)
		if bad > 0 {
			return ErrDiverged
		}
		return nil
	}

	var h api.HistoryResponse
	id := ""
	switch {
	case *file != "":
		raw, err := os.ReadFile(*file)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &h); err != nil {
			return fmt.Errorf("%s: %w", *file, err)
		}
		// History does not carry the workflow ID; pass it if the code reads
		// GetInfo(ctx).WorkflowID.
		if len(pos) == 1 {
			id = pos[0]
		}
	case len(pos) == 1:
		id = pos[0]
		var err error
		if h, err = c.History(ctx, id); err != nil {
			return err
		}
	default:
		fs.Usage()
		return errors.New("need a workflow ID, -file or -check")
	}
	if len(h.Events) == 0 {
		return errors.New("empty history")
	}
	typ := h.Events[0].WorkflowType
	fn, ok := fns[typ]
	if !ok {
		return fmt.Errorf("workflow type %q is not registered in this binary", typ)
	}
	fmt.Fprintf(stdout, "replaying %s run %s (type %s, %d events) against this binary's code\n", id, h.RunID, typ, len(h.Events))
	out := Timeline(stdout, fn, workflow.Info{WorkflowID: id, RunID: h.RunID, WorkflowType: typ, TaskQueue: h.Events[0].TaskQueue}, h.Events,
		Options{Full: *full, Annotate: annotate})
	if !out.Matches {
		return ErrDiverged
	}
	return nil
}

func defaultServer() string {
	if s := os.Getenv("TENACITY_SERVER"); s != "" {
		return s
	}
	return "http://127.0.0.1:7233"
}

// versionCounts counts runs per GetVersion change and version, so a deploy
// gate shows when an old branch is no longer needed (ADR-0027).
type versionCounts map[string]map[int]int

func (vc versionCounts) add(vs map[string]int) {
	for id, v := range vs {
		if vc[id] == nil {
			vc[id] = map[int]int{}
		}
		vc[id][v]++
	}
}

func (vc versionCounts) print(w io.Writer) {
	if len(vc) == 0 {
		return
	}
	ids := make([]string, 0, len(vc))
	for id := range vc {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	fmt.Fprintln(w, "versions in use (runs that reached each change):")
	for _, id := range ids {
		vs := make([]int, 0, len(vc[id]))
		for v := range vc[id] {
			vs = append(vs, v)
		}
		sort.Ints(vs)
		parts := make([]string, 0, len(vs))
		for _, v := range vs {
			label := strconv.Itoa(v)
			if v == workflow.DefaultVersion {
				label = "default"
			}
			parts = append(parts, fmt.Sprintf("%s: %d", label, vc[id][v]))
		}
		fmt.Fprintf(w, "  %-28s %s\n", id, strings.Join(parts, ", "))
	}
}
