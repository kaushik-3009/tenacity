package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// ActivityApprovalRequested is the activity RequestApproval schedules to
// notify reviewers. Its scheduled event is how pending approvals are found
// in history.
const ActivityApprovalRequested = "agent.approval.requested"

// ApprovalSignalPrefix + request ID is the signal that carries a Decision.
const ApprovalSignalPrefix = "approval/"

// ApprovalRequest asks a human to approve something.
type ApprovalRequest struct {
	ID      string          `json:"id"` // unique within the run
	Summary string          `json:"summary"`
	Details json.RawMessage `json:"details,omitempty"`
	// Timeout is how long the workflow waits (informational for notifiers;
	// 0 = forever).
	Timeout time.Duration `json:"timeout,omitempty"`
}

// Decision is the answer, sent as the signal payload.
type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by,omitempty"`
	Note     string `json:"note,omitempty"`
	// TimedOut is set by RequestApproval when nobody answered in time
	// (Approved is then false).
	TimedOut bool `json:"timed_out,omitempty"`
}

// RequestApproval notifies reviewers and blocks until a Decision arrives on
// signal "approval/<id>" or timeout elapses (durable timer; 0 = wait
// forever). The wait survives worker and server restarts, and a decision
// sent before the workflow starts waiting is buffered, not lost.
func RequestApproval(ctx workflow.Context, req ApprovalRequest, timeout time.Duration) (Decision, error) {
	if req.ID == "" {
		return Decision{}, fmt.Errorf("agent: approval request needs an ID")
	}
	req.Timeout = timeout
	// Fire and forget: the wait does not depend on the notification, and a
	// lost notification ends in the timeout.
	workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
	}), ActivityApprovalRequested, req)

	ch := workflow.GetSignalChannel(ctx, ApprovalSignalPrefix+req.ID)
	if timeout > 0 {
		ok, err := workflow.AwaitWithTimeout(ctx, timeout, func() bool { return ch.Len() > 0 })
		if err != nil {
			return Decision{}, err
		}
		if !ok {
			return Decision{TimedOut: true}, nil
		}
	}
	var d Decision
	if err := ch.Receive(ctx, &d); err != nil {
		return Decision{}, err
	}
	return d, nil
}

// Notifier delivers approval requests to people.
type Notifier interface {
	Notify(ctx context.Context, info activity.Info, req ApprovalRequest) error
}

// NotifierFunc adapts a function to Notifier.
type NotifierFunc func(ctx context.Context, info activity.Info, req ApprovalRequest) error

func (f NotifierFunc) Notify(ctx context.Context, info activity.Info, req ApprovalRequest) error {
	return f(ctx, info, req)
}

// LogNotifier logs requests with slog, including the command that answers.
var LogNotifier = NotifierFunc(func(_ context.Context, info activity.Info, req ApprovalRequest) error {
	slog.Info("approval requested", "workflow", info.WorkflowID, "id", req.ID, "summary", req.Summary,
		"answer", fmt.Sprintf("tenacity approve %s -id %s [-reject]", info.WorkflowID, req.ID))
	return nil
})

// RegisterApproval registers the notification activity (n = nil uses
// LogNotifier).
func RegisterApproval(w *worker.Worker, n Notifier) {
	if n == nil {
		n = LogNotifier
	}
	worker.RegisterActivity(w, ActivityApprovalRequested, func(ctx context.Context, req ApprovalRequest) (struct{}, error) {
		return struct{}{}, n.Notify(ctx, activity.GetInfo(ctx), req)
	})
}

// PendingApproval is a request with no decision yet.
type PendingApproval struct {
	ApprovalRequest
	RequestedAt time.Time `json:"requested_at"`
}

// PendingApprovals lists the requests in a run's history that have no
// decision signal yet and whose timeout has not passed at now. A closed run
// has none.
func PendingApprovals(history []api.Event, now time.Time) []PendingApproval {
	var reqs []PendingApproval
	answered := map[string]bool{}
	for _, ev := range history {
		switch {
		case api.IsTerminal(ev.Type):
			return nil
		case ev.Type == api.EventActivityScheduled && ev.ActivityName == ActivityApprovalRequested:
			var r ApprovalRequest
			if json.Unmarshal(ev.Input, &r) == nil {
				reqs = append(reqs, PendingApproval{ApprovalRequest: r, RequestedAt: ev.Time})
			}
		case ev.Type == api.EventSignalReceived && strings.HasPrefix(ev.SignalName, ApprovalSignalPrefix):
			answered[strings.TrimPrefix(ev.SignalName, ApprovalSignalPrefix)] = true
		}
	}
	var out []PendingApproval
	for _, r := range reqs {
		if answered[r.ID] || (r.Timeout > 0 && !now.Before(r.RequestedAt.Add(r.Timeout))) {
			continue
		}
		out = append(out, r)
	}
	return out
}

// Annotate describes agent events for the replay debugger: token usage of
// LLM results and the decision carried by approval signals.
func Annotate(ev api.Event) string {
	switch {
	case ev.Type == api.EventActivityCompleted && ev.ActivityName == ActivityLLM:
		var r LLMResponse
		if json.Unmarshal(ev.Result, &r) == nil {
			return fmt.Sprintf("llm: %d in + %d out tokens, stop=%s, %d tool call(s)",
				r.Usage.InputTokens, r.Usage.OutputTokens, r.StopReason, len(r.ToolCalls))
		}
	case ev.Type == api.EventActivityFailed && ev.ActivityName == ActivityLLM:
		if ev.Failure != nil && ev.Failure.Type == FailureNotBilled {
			return "llm: not billed, reservation released"
		}
		return "llm: outcome unknown, reservation kept"
	case ev.Type == api.EventSignalReceived && strings.HasPrefix(ev.SignalName, ApprovalSignalPrefix):
		var d Decision
		if json.Unmarshal(ev.Input, &d) == nil {
			verdict := "rejected"
			if d.Approved {
				verdict = "approved"
			}
			return fmt.Sprintf("approval %s: %s by %q", strings.TrimPrefix(ev.SignalName, ApprovalSignalPrefix), verdict, d.By)
		}
	}
	return ""
}
