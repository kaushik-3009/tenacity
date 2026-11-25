package tracing

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// A child workflow is a span covering the parent's wait; the root records
// the run's lineage and a continue-as-new close (ADR-0030).
func TestChildSpansAndContinueAsNew(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0).UTC()
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	h := []api.Event{
		{ID: 1, Type: api.EventWorkflowStarted, Time: at(0), WorkflowType: "W", TaskQueue: "q",
			Parent: &api.ParentRef{WorkflowID: "p", RunID: "pr", Seq: 2}, ContinuedFromRunID: "prev", ScheduleID: "nightly"},
		{ID: 2, Type: api.EventWorkflowTaskCompleted, Time: at(5), SeenEventID: 1},
		{ID: 3, Type: api.EventChildWorkflowScheduled, Time: at(5), Seq: 1, ChildWorkflowID: "kid", WorkflowType: "Child"},
		{ID: 4, Type: api.EventChildWorkflowScheduled, Time: at(5), Seq: 2, ChildWorkflowID: "kid2", WorkflowType: "Child"},
		{ID: 5, Type: api.EventChildWorkflowStarted, Time: at(8), Seq: 1, ChildWorkflowID: "kid", ChildRunID: "kr"},
		{ID: 6, Type: api.EventChildWorkflowCompleted, Time: at(40), Seq: 1, ChildWorkflowID: "kid", ChildRunID: "kr2", Result: json.RawMessage(`1`)},
		{ID: 7, Type: api.EventChildWorkflowFailed, Time: at(50), Seq: 2, ChildWorkflowID: "kid2", ChildStatus: api.StatusTerminated,
			Failure: &api.Failure{Type: api.FailureTerminated, Message: "ops"}},
		{ID: 8, Type: api.EventWorkflowTaskCompleted, Time: at(55), SeenEventID: 7},
		{ID: 9, Type: api.EventWorkflowContinuedAsNew, Time: at(55), NewRunID: "next"},
	}
	tr, err := FromHistory(Info{WorkflowID: "wf", RunID: "run"}, h, at(100))
	if err != nil {
		t.Fatal(err)
	}
	root, c1, c2 := tr.Spans[0], tr.Find("child/1"), tr.Find("child/2")
	if c1 == nil || c2 == nil || len(tr.Spans) != 3 {
		t.Fatalf("spans = %d", len(tr.Spans))
	}
	if c1.Name != "child Child" || c1.End != at(40) || c1.get("tenacity.child.run_id") != "kr2" || c1.Error != "" || c1.get("tenacity.open") != false {
		t.Fatalf("child 1 = %+v", c1)
	}
	if c2.Error != "ops" || c2.get("tenacity.child.status") != "TERMINATED" || c2.get("error.type") != api.FailureTerminated {
		t.Fatalf("child 2 = %+v", c2)
	}
	if root.End != at(55) || root.get("tenacity.workflow.status") != "continued_as_new" || root.get("tenacity.workflow.next_run_id") != "next" ||
		root.get("tenacity.parent.workflow_id") != "p" || root.get("tenacity.workflow.continued_from_run_id") != "prev" ||
		root.get("tenacity.schedule.id") != "nightly" || root.Error != "" {
		t.Fatalf("root = %+v", root)
	}
}
