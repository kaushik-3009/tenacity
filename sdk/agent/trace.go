package agent

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/tracing"
)

// TraceEnricher adds agent detail to a run's trace:
//   - LLM activity spans become client spans named "chat <model>" with the
//     OpenTelemetry GenAI attributes (gen_ai.request.model,
//     gen_ai.usage.input_tokens, ...);
//   - each approval gets a span from the request to the decision;
//   - the root span gets total LLM calls and tokens.
func TraceEnricher(t *tracing.Trace, history []api.Event) {
	root := t.Spans[0]
	var calls, in, out int64
	approvals := map[string]*tracing.Span{}
	for _, ev := range history {
		switch {
		case ev.Type == api.EventActivityScheduled && ev.ActivityName == ActivityLLM:
			s := t.Find(fmt.Sprintf("activity/%d", ev.Seq))
			var req LLMRequest
			if s == nil || json.Unmarshal(ev.Input, &req) != nil {
				continue
			}
			s.Kind = 3
			s.Name = "chat " + req.Model
			s.Set("gen_ai.operation.name", "chat")
			s.Set("gen_ai.request.model", req.Model)
			s.Set("gen_ai.request.max_tokens", int64(req.MaxTokens))
			s.Set("tenacity.agent.estimated_input_tokens", EstimateInputTokens(req))
			if len(req.Tools) > 0 {
				s.Set("tenacity.agent.tools", int64(len(req.Tools)))
			}
		case ev.Type == api.EventActivityCompleted && ev.ActivityName == ActivityLLM:
			s := t.Find(fmt.Sprintf("activity/%d", ev.Seq))
			var r LLMResponse
			if s == nil || json.Unmarshal(ev.Result, &r) != nil {
				continue
			}
			calls++
			in += r.Usage.InputTokens
			out += r.Usage.OutputTokens
			s.Set("gen_ai.usage.input_tokens", r.Usage.InputTokens)
			s.Set("gen_ai.usage.output_tokens", r.Usage.OutputTokens)
			if r.Model != "" {
				s.Set("gen_ai.response.model", r.Model)
			}
			if r.StopReason != "" {
				s.Set("gen_ai.response.finish_reasons", r.StopReason)
			}
			if len(r.ToolCalls) > 0 {
				names := make([]string, len(r.ToolCalls))
				for i, c := range r.ToolCalls {
					names[i] = c.Name
				}
				s.Set("tenacity.agent.tool_calls", strings.Join(names, ","))
			}
		case ev.Type == api.EventActivityFailed && ev.ActivityName == ActivityLLM:
			if s := t.Find(fmt.Sprintf("activity/%d", ev.Seq)); s != nil {
				billed := "unknown"
				if ev.Failure != nil && ev.Failure.Type == FailureNotBilled {
					billed = "no"
				}
				s.Set("tenacity.agent.billed", billed)
			}
		case ev.Type == api.EventActivityScheduled && ev.ActivityName == ActivityApprovalRequested:
			var req ApprovalRequest
			if json.Unmarshal(ev.Input, &req) != nil {
				continue
			}
			s := t.Add("approval/"+req.ID, "approval "+req.ID, ev.Time, root.End)
			s.Set("tenacity.approval.id", req.ID)
			s.Set("tenacity.approval.summary", truncate(req.Summary, 256))
			s.Set("tenacity.approval.decision", "pending")
			if req.Timeout > 0 {
				s.Set("tenacity.approval.timeout_ms", req.Timeout.Milliseconds())
				if deadline := ev.Time.Add(req.Timeout); deadline.Before(s.End) {
					// Ends at the deadline unless a decision comes first.
					s.End = deadline
					s.Set("tenacity.approval.decision", "timed out")
				}
			}
			approvals[req.ID] = s
		case ev.Type == api.EventSignalReceived && strings.HasPrefix(ev.SignalName, ApprovalSignalPrefix):
			s := approvals[strings.TrimPrefix(ev.SignalName, ApprovalSignalPrefix)]
			var d Decision
			if s == nil || json.Unmarshal(ev.Input, &d) != nil || ev.Time.After(s.End) {
				continue
			}
			s.End = ev.Time
			verdict := "rejected"
			if d.Approved {
				verdict = "approved"
			}
			s.Set("tenacity.approval.decision", verdict)
			if d.By != "" {
				s.Set("tenacity.approval.by", d.By)
			}
		}
	}
	root.Set("tenacity.agent.llm_calls", calls)
	root.Set("gen_ai.usage.input_tokens", in)
	root.Set("gen_ai.usage.output_tokens", out)
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
