// Package tracing turns a workflow run's history into OpenTelemetry spans
// and exports them as OTLP/HTTP JSON (ADR-0018).
//
// Spans are derived from history after the fact instead of being recorded
// live. That way one trace covers the whole run (across worker and server
// crashes, retries and days-long waits), and nothing is lost when a process
// dies. IDs are deterministic (hashes of run ID and step), so exporting a
// run twice produces the same trace.
package tracing

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// Attr is a span attribute. Value is a string, bool, int64 or float64.
type Attr struct {
	Key   string
	Value any
}

// Event is a timestamped span event.
type Event struct {
	Name  string
	Time  time.Time
	Attrs []Attr
}

// Span is one operation of a run.
type Span struct {
	TraceID, SpanID, ParentID string // hex
	Name                      string
	Kind                      int // 1 internal, 3 client
	Start, End                time.Time
	Attrs                     []Attr
	Events                    []Event
	Error                     string // non-empty = error status
	Key                       string // stable identity within the run ("root", "activity/3", ...)
}

func (s *Span) get(key string) any {
	for _, a := range s.Attrs {
		if a.Key == key {
			return a.Value
		}
	}
	return nil
}

// Set adds or replaces an attribute.
func (s *Span) Set(key string, v any) {
	for i := range s.Attrs {
		if s.Attrs[i].Key == key {
			s.Attrs[i].Value = v
			return
		}
	}
	s.Attrs = append(s.Attrs, Attr{key, v})
}

// Trace is the spans of one run. Spans[0] is the root.
type Trace struct {
	RunID string
	Spans []*Span
	byKey map[string]*Span
}

// Find returns the span with key, or nil.
func (t *Trace) Find(key string) *Span { return t.byKey[key] }

// Add appends a child of the root with a deterministic ID.
func (t *Trace) Add(key, name string, start, end time.Time) *Span {
	s := &Span{TraceID: TraceID(t.RunID), SpanID: SpanID(t.RunID, key), ParentID: t.Spans[0].SpanID,
		Name: name, Kind: 1, Start: start, End: end, Key: key}
	t.Spans = append(t.Spans, s)
	t.byKey[key] = s
	return s
}

// TraceID is the deterministic trace ID of a run (W3C: 16 bytes hex).
func TraceID(runID string) string {
	h := sha256.Sum256([]byte("trace/" + runID))
	return hex.EncodeToString(h[:16])
}

// SpanID is the deterministic span ID of a step of a run (8 bytes hex).
func SpanID(runID, key string) string {
	h := sha256.Sum256([]byte("span/" + runID + "/" + key))
	return hex.EncodeToString(h[:8])
}

// Info identifies the run.
type Info struct {
	WorkflowID string
	RunID      string
}

// Enricher adds domain detail (e.g. LLM token usage) after the generic
// spans are built.
type Enricher func(t *Trace, history []api.Event)

// FromHistory builds the trace of a run. Steps still in progress end at
// now and carry tenacity.open=true.
func FromHistory(info Info, history []api.Event, now time.Time, enrich ...Enricher) (*Trace, error) {
	if len(history) == 0 || history[0].Type != api.EventWorkflowStarted {
		return nil, fmt.Errorf("tracing: history must start with %s", api.EventWorkflowStarted)
	}
	start := history[0]
	t := &Trace{RunID: info.RunID}
	root := &Span{TraceID: TraceID(info.RunID), SpanID: SpanID(info.RunID, "root"), Kind: 1, Key: "root",
		Name: "workflow " + start.WorkflowType, Start: start.Time, End: now}
	root.Attrs = []Attr{
		{"tenacity.workflow.id", info.WorkflowID}, {"tenacity.workflow.run_id", info.RunID},
		{"tenacity.workflow.type", start.WorkflowType}, {"tenacity.task_queue", start.TaskQueue},
	}
	if p := start.Parent; p != nil {
		root.Set("tenacity.parent.workflow_id", p.WorkflowID)
		root.Set("tenacity.parent.run_id", p.RunID)
	}
	if start.ContinuedFromRunID != "" {
		root.Set("tenacity.workflow.continued_from_run_id", start.ContinuedFromRunID)
	}
	if start.ScheduleID != "" {
		root.Set("tenacity.schedule.id", start.ScheduleID)
	}
	t.Spans = []*Span{root}
	t.byKey = map[string]*Span{"root": root}
	open := true
	tasks := 0
	for _, ev := range history {
		switch ev.Type {
		case api.EventWorkflowTaskCompleted:
			tasks++
		case api.EventActivityScheduled:
			s := t.Add(fmt.Sprintf("activity/%d", ev.Seq), "activity "+ev.ActivityName, ev.Time, now)
			s.Attrs = []Attr{{"tenacity.activity.name", ev.ActivityName}, {"tenacity.activity.seq", ev.Seq}, {"tenacity.open", true}}
			if ev.StartToCloseTimeout > 0 {
				s.Set("tenacity.activity.start_to_close_timeout_ms", ev.StartToCloseTimeout.Milliseconds())
			}
		case api.EventActivityCompleted, api.EventActivityFailed:
			s := t.Find(fmt.Sprintf("activity/%d", ev.Seq))
			if s == nil {
				continue
			}
			s.End = ev.Time
			s.Set("tenacity.open", false)
			s.Set("tenacity.activity.attempts", int64(max(ev.Attempt, 1)))
			if ev.Type == api.EventActivityFailed && ev.Failure != nil {
				s.Error = ev.Failure.Message
				s.Set("error.type", ev.Failure.Type)
			}
		case api.EventTimerStarted:
			s := t.Add(fmt.Sprintf("timer/%d", ev.Seq), "timer "+ev.TimerDuration.String(), ev.Time, now)
			s.Attrs = []Attr{{"tenacity.timer.seq", ev.Seq}, {"tenacity.timer.duration_ms", ev.TimerDuration.Milliseconds()}, {"tenacity.open", true}}
			if ev.FireAt != nil {
				s.Set("tenacity.timer.fire_at", ev.FireAt.UTC().Format(time.RFC3339Nano))
			}
		case api.EventTimerFired:
			if s := t.Find(fmt.Sprintf("timer/%d", ev.Seq)); s != nil {
				s.End = ev.Time
				s.Set("tenacity.open", false)
			}
		case api.EventSignalReceived:
			root.Events = append(root.Events, Event{Name: "signal " + ev.SignalName, Time: ev.Time,
				Attrs: []Attr{{"tenacity.signal.name", ev.SignalName}, {"tenacity.signal.payload", truncate(string(ev.Input), 512)}}})
		case api.EventMarkerRecorded:
			root.Events = append(root.Events, Event{Name: "marker " + ev.MarkerName, Time: ev.Time,
				Attrs: []Attr{{"tenacity.marker.name", ev.MarkerName}, {"tenacity.marker.value", truncate(string(ev.Input), 512)}}})
		case api.EventWorkflowCancelRequested:
			root.Events = append(root.Events, Event{Name: "cancel requested", Time: ev.Time, Attrs: []Attr{{"tenacity.cancel.reason", reasonOf(ev)}}})
		case api.EventWorkflowCompleted, api.EventWorkflowFailed:
			root.End, open = ev.Time, false
			status := "completed"
			if ev.Type == api.EventWorkflowFailed {
				status = "failed"
				switch {
				case ev.Failure != nil && ev.Failure.Type == api.FailureCanceled:
					status = "canceled" // a requested stop, not an error
				case ev.Failure != nil:
					root.Error = ev.Failure.Message
				}
			}
			root.Set("tenacity.workflow.status", status)
		case api.EventWorkflowTerminated:
			root.End, open = ev.Time, false
			root.Error = "terminated: " + reasonOf(ev)
			root.Set("tenacity.workflow.status", "terminated")
		case api.EventChildWorkflowScheduled:
			// The child has its own trace (its run ID); this span covers the
			// parent's wait for it (ADR-0030).
			s := t.Add(fmt.Sprintf("child/%d", ev.Seq), "child "+ev.WorkflowType, ev.Time, now)
			s.Attrs = []Attr{{"tenacity.child.workflow_id", ev.ChildWorkflowID}, {"tenacity.child.type", ev.WorkflowType},
				{"tenacity.child.seq", ev.Seq}, {"tenacity.open", true}}
		case api.EventChildWorkflowStarted:
			if s := t.Find(fmt.Sprintf("child/%d", ev.Seq)); s != nil {
				s.Set("tenacity.child.run_id", ev.ChildRunID)
			}
		case api.EventChildWorkflowCompleted, api.EventChildWorkflowFailed:
			s := t.Find(fmt.Sprintf("child/%d", ev.Seq))
			if s == nil {
				continue
			}
			s.End = ev.Time
			s.Set("tenacity.open", false)
			if ev.ChildRunID != "" {
				s.Set("tenacity.child.run_id", ev.ChildRunID)
			}
			if ev.Type == api.EventChildWorkflowFailed && ev.Failure != nil {
				s.Error = ev.Failure.Message
				s.Set("error.type", ev.Failure.Type)
				if ev.ChildStatus != "" {
					s.Set("tenacity.child.status", string(ev.ChildStatus))
				}
			}
		case api.EventWorkflowContinuedAsNew:
			root.End, open = ev.Time, false
			root.Set("tenacity.workflow.status", "continued_as_new")
			root.Set("tenacity.workflow.next_run_id", ev.NewRunID)
		default:
			if api.IsTerminal(ev.Type) {
				root.End, open = ev.Time, false
				root.Set("tenacity.workflow.status", string(ev.Type))
			}
		}
	}
	root.Set("tenacity.open", open)
	root.Set("tenacity.workflow.tasks", int64(tasks))
	root.Set("tenacity.history.events", int64(len(history)))
	if !open {
		// Steps never finished when the run closed (e.g. a timer that lost an
		// AwaitWithTimeout race) end with the run.
		for _, s := range t.Spans[1:] {
			if s.End.After(root.End) {
				s.End = root.End
			}
			if s.get("tenacity.open") == true {
				s.Set("tenacity.open", false)
				s.Set("tenacity.unfinished_at_close", true)
			}
		}
	}
	for _, e := range enrich {
		e(t, history)
	}
	return t, nil
}

// reasonOf is the reason recorded with a cancel request or termination.
func reasonOf(ev api.Event) string {
	if ev.Failure == nil {
		return ""
	}
	return truncate(ev.Failure.Message, 512)
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// ---- OTLP/HTTP JSON encoding (opentelemetry-proto, JSON mapping) ----

type kv struct {
	Key   string         `json:"key"`
	Value map[string]any `json:"value"`
}

func attrs(as []Attr) []kv {
	out := make([]kv, 0, len(as))
	for _, a := range as {
		var v map[string]any
		switch x := a.Value.(type) {
		case string:
			v = map[string]any{"stringValue": x}
		case bool:
			v = map[string]any{"boolValue": x}
		case int:
			v = map[string]any{"intValue": strconv.Itoa(x)}
		case int64:
			v = map[string]any{"intValue": strconv.FormatInt(x, 10)}
		case float64:
			v = map[string]any{"doubleValue": x}
		default:
			v = map[string]any{"stringValue": fmt.Sprint(x)}
		}
		out = append(out, kv{a.Key, v})
	}
	return out
}

func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

// OTLP encodes traces as an ExportTraceServiceRequest in OTLP JSON.
func OTLP(service string, traces ...*Trace) ([]byte, error) {
	var spans []map[string]any
	for _, t := range traces {
		for _, s := range t.Spans {
			m := map[string]any{
				"traceId": s.TraceID, "spanId": s.SpanID, "name": s.Name, "kind": s.Kind,
				"startTimeUnixNano": nanos(s.Start), "endTimeUnixNano": nanos(s.End),
				"attributes": attrs(s.Attrs),
			}
			if s.ParentID != "" {
				m["parentSpanId"] = s.ParentID
			}
			if len(s.Events) > 0 {
				var evs []map[string]any
				for _, e := range s.Events {
					evs = append(evs, map[string]any{"name": e.Name, "timeUnixNano": nanos(e.Time), "attributes": attrs(e.Attrs)})
				}
				m["events"] = evs
			}
			if s.Error != "" {
				m["status"] = map[string]any{"code": 2, "message": s.Error}
			}
			spans = append(spans, m)
		}
	}
	return json.Marshal(map[string]any{"resourceSpans": []any{map[string]any{
		"resource": map[string]any{"attributes": attrs([]Attr{{"service.name", service}})},
		"scopeSpans": []any{map[string]any{
			"scope": map[string]any{"name": "github.com/kaushik-3009/tenacity/history", "version": "0.5"},
			"spans": spans,
		}},
	}}})
}

// Export posts an OTLP JSON payload to a collector's traces endpoint
// (e.g. http://localhost:4318/v1/traces).
func Export(ctx context.Context, endpoint string, payload []byte) error {
	return ExportWithHeaders(ctx, endpoint, nil, payload)
}

// ExportWithHeaders is Export with extra request headers, such as a
// collector's API key.
func ExportWithHeaders(ctx context.Context, endpoint string, headers map[string]string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("otlp export: HTTP %d: %s", resp.StatusCode, body)
	}
	return nil
}

// Tree renders a trace as indented text with offsets from the run's start.
func Tree(w io.Writer, t *Trace) {
	root := t.Spans[0]
	kids := append([]*Span(nil), t.Spans[1:]...)
	sort.SliceStable(kids, func(i, j int) bool { return kids[i].Start.Before(kids[j].Start) })
	line := func(s *Span, indent string) {
		var notes []string
		if v := s.get("gen_ai.usage.input_tokens"); v != nil {
			notes = append(notes, fmt.Sprintf("tokens %v in / %v out", v, s.get("gen_ai.usage.output_tokens")))
		}
		if v := s.get("gen_ai.response.finish_reasons"); v != nil {
			notes = append(notes, fmt.Sprint(v))
		}
		if v := s.get("tenacity.agent.tool_calls"); v != nil {
			notes = append(notes, fmt.Sprintf("tools %v", v))
		}
		if v := s.get("tenacity.approval.decision"); v != nil {
			note := fmt.Sprint(v)
			if by := s.get("tenacity.approval.by"); by != nil {
				note += " by " + fmt.Sprint(by)
			}
			notes = append(notes, note)
		}
		if v := s.get("tenacity.agent.billed"); v != nil {
			notes = append(notes, fmt.Sprintf("billed: %v", v))
		}
		if s.get("tenacity.open") == true {
			notes = append(notes, "in progress")
		}
		if s.get("tenacity.unfinished_at_close") == true {
			notes = append(notes, "unfinished when the run closed")
		}
		if s.Error != "" {
			notes = append(notes, "ERROR: "+truncate(s.Error, 80))
		}
		note := ""
		if len(notes) > 0 {
			note = "  " + strings.Join(notes, ", ")
		}
		fmt.Fprintf(w, "%s%-36s +%-9s %9s%s\n", indent, truncate(s.Name, 36), s.Start.Sub(root.Start).Round(time.Millisecond),
			s.End.Sub(s.Start).Round(time.Millisecond), note)
	}
	fmt.Fprintf(w, "trace %s\n", root.TraceID)
	line(root, "")
	for _, s := range kids {
		line(s, "  ")
	}
	for _, e := range root.Events {
		fmt.Fprintf(w, "  * %-42s +%s\n", e.Name, e.Time.Sub(root.Start).Round(time.Millisecond))
	}
}
