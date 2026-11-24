package tracing

import (
	"encoding/json"
	"regexp"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

func TestFromHistoryAndOTLP(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0).UTC()
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	h := []api.Event{
		{ID: 1, Type: api.EventWorkflowStarted, Time: at(0), WorkflowType: "W", TaskQueue: "q"},
		{ID: 2, Type: api.EventWorkflowTaskCompleted, Time: at(5), SeenEventID: 1},
		{ID: 3, Type: api.EventActivityScheduled, Time: at(5), Seq: 1, ActivityName: "A"},
		{ID: 4, Type: api.EventActivityScheduled, Time: at(5), Seq: 2, ActivityName: "B"},
		{ID: 5, Type: api.EventTimerStarted, Time: at(5), Seq: 3, TimerDuration: time.Hour},
		{ID: 6, Type: api.EventActivityCompleted, Time: at(50), Seq: 1, ActivityName: "A", Attempt: 2},
		{ID: 7, Type: api.EventActivityFailed, Time: at(70), Seq: 2, ActivityName: "B", Attempt: 3, Failure: &api.Failure{Type: "Application", Message: "boom"}},
		{ID: 8, Type: api.EventSignalReceived, Time: at(80), SignalName: "go", Input: json.RawMessage(`1`)},
	}
	now := at(100)
	tr, err := FromHistory(Info{WorkflowID: "wf", RunID: "run-1"}, h, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(tr.Spans) != 4 {
		t.Fatalf("%d spans", len(tr.Spans))
	}
	root, a, b, timer := tr.Spans[0], tr.Find("activity/1"), tr.Find("activity/2"), tr.Find("timer/3")
	if root.End != now || root.get("tenacity.open") != true || len(root.Events) != 1 {
		t.Fatalf("root %+v", root)
	}
	if a.End != at(50) || a.get("tenacity.activity.attempts") != int64(2) || a.ParentID != root.SpanID || a.Error != "" {
		t.Fatalf("a %+v", a)
	}
	if b.Error != "boom" || b.get("error.type") != "Application" {
		t.Fatalf("b %+v", b)
	}
	if timer.End != now || timer.get("tenacity.open") != true {
		t.Fatalf("timer %+v", timer)
	}

	// Closing the run ends the pending timer with it.
	h = append(h, api.Event{ID: 9, Type: api.EventWorkflowTaskCompleted, Time: at(90), SeenEventID: 8},
		api.Event{ID: 10, Type: api.EventWorkflowCompleted, Time: at(90)})
	tr2, _ := FromHistory(Info{WorkflowID: "wf", RunID: "run-1"}, h, at(5000))
	root2, timer2 := tr2.Spans[0], tr2.Find("timer/3")
	if root2.End != at(90) || root2.get("tenacity.workflow.status") != "completed" || timer2.End != at(90) || timer2.get("tenacity.unfinished_at_close") != true {
		t.Fatalf("closed: root %+v timer %+v", root2, timer2)
	}
	// IDs are deterministic across exports.
	if tr2.Spans[0].SpanID != root.SpanID || tr2.Find("activity/1").SpanID != a.SpanID || root.TraceID != TraceID("run-1") {
		t.Fatal("IDs not deterministic")
	}

	raw, err := OTLP("svc", tr2)
	if err != nil {
		t.Fatal(err)
	}
	var req struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []struct {
					Key   string
					Value map[string]any
				}
			}
			ScopeSpans []struct {
				Spans []struct {
					TraceID           string `json:"traceId"`
					SpanID            string `json:"spanId"`
					ParentSpanID      string `json:"parentSpanId"`
					Name              string
					StartTimeUnixNano string
					EndTimeUnixNano   string
					Status            *struct {
						Code    int
						Message string
					}
				}
			}
		}
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		t.Fatal(err)
	}
	spans := req.ResourceSpans[0].ScopeSpans[0].Spans
	if len(spans) != 4 || req.ResourceSpans[0].Resource.Attributes[0].Value["stringValue"] != "svc" {
		t.Fatalf("payload %s", raw)
	}
	hex32, hex16, digits := regexp.MustCompile(`^[0-9a-f]{32}$`), regexp.MustCompile(`^[0-9a-f]{16}$`), regexp.MustCompile(`^[0-9]+$`)
	for i, s := range spans {
		if !hex32.MatchString(s.TraceID) || !hex16.MatchString(s.SpanID) || !digits.MatchString(s.StartTimeUnixNano) || !digits.MatchString(s.EndTimeUnixNano) {
			t.Fatalf("span %d malformed: %+v", i, s)
		}
		if (i == 0) != (s.ParentSpanID == "") {
			t.Fatalf("span %d parent %q", i, s.ParentSpanID)
		}
	}
	if spans[2].Status == nil || spans[2].Status.Code != 2 || spans[2].Status.Message != "boom" {
		t.Fatalf("failed span status %+v", spans[2].Status)
	}
}
