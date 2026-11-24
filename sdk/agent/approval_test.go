package agent

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

func TestPendingApprovals(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0)
	req := func(id string, timeout time.Duration) api.Event {
		raw, _ := json.Marshal(ApprovalRequest{ID: id, Summary: "s", Timeout: timeout})
		return api.Event{Type: api.EventActivityScheduled, ActivityName: ActivityApprovalRequested, Input: raw, Time: t0}
	}
	h := []api.Event{
		{Type: api.EventWorkflowStarted, Time: t0},
		req("a", time.Hour),
		req("b", 0),
		req("c", time.Minute),
		{Type: api.EventSignalReceived, SignalName: ApprovalSignalPrefix + "a", Time: t0},
		{Type: api.EventSignalReceived, SignalName: "unrelated", Time: t0},
	}
	got := PendingApprovals(h, t0.Add(2*time.Minute))
	if len(got) != 1 || got[0].ID != "b" {
		t.Fatalf("pending = %+v (a answered, c expired, b waits forever)", got)
	}
	if got := PendingApprovals(h, t0); len(got) != 2 {
		t.Fatalf("before c expires: %+v", got)
	}
	h = append(h, api.Event{Type: api.EventWorkflowCompleted, Time: t0})
	if got := PendingApprovals(h, t0); len(got) != 0 {
		t.Fatalf("closed run has pending %+v", got)
	}
}
