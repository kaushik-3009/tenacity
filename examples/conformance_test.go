package examples

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// fixture is one recorded run (sdk-ts/test/conformance/record.ts).
type fixture struct {
	Origin       string      `json:"origin"`
	WorkflowID   string      `json:"workflow_id"`
	RunID        string      `json:"run_id"`
	WorkflowType string      `json:"workflow_type"`
	TaskQueue    string      `json:"task_queue"`
	Status       api.Status  `json:"status"`
	Events       []api.Event `json:"events"`
}

// compactJSON is the compact text of raw ("" when empty), as both SDKs hash it.
func compactJSON(raw json.RawMessage) string {
	var b bytes.Buffer
	if len(raw) > 0 && json.Compact(&b, raw) == nil {
		return b.String()
	}
	return string(raw)
}

// projection holds the fields both SDKs must agree on for a command event
// (the same projection as sdk-ts/test/conformance.test.ts).
type projection struct {
	Type, Name, Input, WorkflowType, ID, Result, FailureType, FailureMessage string
	Seq, Duration                                                            int64
}

func projectEvent(ev api.Event) projection {
	p := projection{Type: string(ev.Type)}
	switch ev.Type {
	case api.EventActivityScheduled:
		p.Seq, p.Name, p.Input = ev.Seq, ev.ActivityName, compactJSON(ev.Input)
	case api.EventTimerStarted:
		p.Seq, p.Duration = ev.Seq, int64(ev.TimerDuration)
	case api.EventChildWorkflowScheduled:
		p.Seq, p.WorkflowType, p.ID, p.Input = ev.Seq, ev.WorkflowType, ev.ChildWorkflowID, compactJSON(ev.Input)
	case api.EventMarkerRecorded:
		p.Name, p.Input = ev.MarkerName, compactJSON(ev.Input)
	case api.EventWorkflowCompleted:
		p.Result = compactJSON(ev.Result)
	case api.EventWorkflowFailed:
		if ev.Failure != nil {
			p.FailureType, p.FailureMessage = ev.Failure.Type, ev.Failure.Message
		}
	case api.EventWorkflowContinuedAsNew:
		p.Input = compactJSON(ev.Input)
	}
	return p
}

func projectCommand(c api.Command) projection {
	return projectEvent(api.Event{Type: c.Type.EventTypeFor(), Seq: c.Seq, ActivityName: c.ActivityName, Input: c.Input,
		TimerDuration: c.TimerDuration, WorkflowType: c.WorkflowType, ChildWorkflowID: c.ChildWorkflowID,
		MarkerName: c.MarkerName, Result: c.Result, Failure: c.Failure})
}

// TestConformanceFixtures replays histories recorded from live runs of the
// Go worker and of the TypeScript worker with this package's Go code
// (ADR-0031). The whole history must replay, and every recorded workflow
// task, replayed from exactly the events it saw, must issue exactly the
// commands recorded for it. sdk-ts/test/conformance.test.ts checks the same
// files with the TypeScript twins of these workflows.
func TestConformanceFixtures(t *testing.T) {
	w := worker.New(nil, worker.Options{WorkerID: "conformance"})
	Register(w)
	fns := w.WorkflowFuncs()
	for _, origin := range []string{"go", "ts"} {
		t.Run(origin, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "sdk-ts", "test", "fixtures", origin+".json"))
			if err != nil {
				t.Fatal(err)
			}
			var fixtures []fixture
			if err := json.Unmarshal(raw, &fixtures); err != nil {
				t.Fatal(err)
			}
			if len(fixtures) == 0 {
				t.Fatal("no fixtures")
			}
			tasks := 0
			for _, f := range fixtures {
				fn, ok := fns[f.WorkflowType]
				if !ok {
					t.Fatalf("no Go workflow %s", f.WorkflowType)
				}
				where := fmt.Sprintf("%s run %.8s (%s)", f.WorkflowID, f.RunID, f.Status)
				info := workflow.Info{WorkflowID: f.WorkflowID, RunID: f.RunID, WorkflowType: f.WorkflowType, TaskQueue: f.TaskQueue}
				res, err := workflow.Replay(fn, info, f.Events)
				if err != nil {
					t.Fatalf("%s: %v", where, err)
				}
				if !res.Closed {
					t.Fatalf("%s: not closed", where)
				}
				for i, ev := range f.Events {
					if ev.Type != api.EventWorkflowTaskCompleted {
						continue
					}
					var want []projection
					for _, next := range f.Events[i+1:] {
						if next.Type == api.EventWorkflowTaskCompleted {
							break
						}
						if api.IsCommandEvent(next.Type) {
							want = append(want, projectEvent(next))
						}
					}
					tasks++
					res, err := workflow.Replay(fn, info, f.Events[:ev.SeenEventID])
					if err != nil {
						t.Fatalf("%s: task ending at event %d: %v", where, ev.ID, err)
					}
					var got []projection
					for _, c := range res.Commands {
						got = append(got, projectCommand(c))
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("%s: task ending at event %d:\n got  %+v\n want %+v", where, ev.ID, got, want)
					}
				}
			}
			t.Logf("%s: %d runs, %d recorded workflow tasks re-issued identically", origin, len(fixtures), tasks)

			// Negative control: the check is not vacuous. A Greeting that
			// passes a different input to its second step must be caught.
			changed := func(ctx workflow.Context, raw json.RawMessage) (any, error) {
				var name, g, s string
				_ = json.Unmarshal(raw, &name)
				if err := workflow.ExecuteActivity(ctx, "Greet", name).Get(ctx, &g); err != nil {
					return nil, err
				}
				err := workflow.ExecuteActivity(ctx, "Shout", g+"?").Get(ctx, &s)
				return s, err
			}
			caught := 0
			for _, f := range fixtures {
				if f.WorkflowType != "Greeting" {
					continue
				}
				_, err := workflow.Replay(changed, workflow.Info{WorkflowID: f.WorkflowID, RunID: f.RunID}, f.Events)
				var nd *workflow.NonDeterminismError
				if !errors.As(err, &nd) || nd.Reason != "activity input differs" {
					t.Fatalf("changed Greeting on %s: err = %v", f.WorkflowID, err)
				}
				caught++
			}
			if caught == 0 {
				t.Fatal("no Greeting runs to check the negative control on")
			}
		})
	}
}
