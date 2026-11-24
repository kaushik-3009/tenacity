package research

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/kaushik-3009/tenacity/sdk/agent"
)

// FakeModel is a deterministic offline stand-in for an LLM that drives the
// same paths as a real one: it plans, searches, reads, answers and writes a
// report. Usage is reported as bytes/4 input and bytes/4 output.
type FakeModel struct{}

func (FakeModel) Complete(_ context.Context, req agent.LLMRequest) (agent.LLMResponse, error) {
	in := agent.EstimateInputTokens(req) / 4
	reply := func(r agent.LLMResponse) (agent.LLMResponse, error) {
		out := int64(len(r.Text)/4 + 8)
		for _, c := range r.ToolCalls {
			out += int64(len(c.Input) / 4)
		}
		r.Usage = agent.Usage{InputTokens: in, OutputTokens: min(out, int64(req.MaxTokens))}
		r.Model = "fake"
		return r, nil
	}
	first := ""
	if len(req.Messages) > 0 {
		first = req.Messages[0].Content
	}
	switch {
	case strings.HasPrefix(req.System, "You are a research planner"):
		subs := []string{"What is " + first + "?", "History of " + first, "Why does " + first + " matter?"}
		b, _ := json.Marshal(subs)
		return reply(agent.LLMResponse{Text: "Plan:\n" + string(b), StopReason: "stop"})
	case len(req.Tools) > 0:
		last := req.Messages[len(req.Messages)-1]
		switch {
		case len(last.ToolResults) == 0:
			return reply(agent.LLMResponse{StopReason: "tool_calls", ToolCalls: []agent.ToolCall{
				{ID: "s1", Name: "wiki_search", Input: mustJSON(map[string]string{"query": first})}}})
		case strings.HasPrefix(last.ToolResults[0].Content, "- "):
			title := strings.TrimPrefix(strings.SplitN(last.ToolResults[0].Content, ":", 2)[0], "- ")
			return reply(agent.LLMResponse{StopReason: "tool_calls", ToolCalls: []agent.ToolCall{
				{ID: "r1", Name: "wiki_read", Input: mustJSON(map[string]string{"title": title})}}})
		}
		page := strings.SplitN(last.ToolResults[0].Content, "\n", 2)[0]
		return reply(agent.LLMResponse{Text: fmt.Sprintf("Answer to %q based on [%s].", first, page), StopReason: "stop"})
	case strings.HasPrefix(req.System, "Write a concise report"):
		return reply(agent.LLMResponse{Text: "Report: " + strings.ReplaceAll(first, "\n", " "), StopReason: "stop"})
	}
	return reply(agent.LLMResponse{Text: "Answer from what was read.", StopReason: "stop"})
}

func mustJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

// FakeTools returns offline tools with canned pages.
func FakeTools(outDir string) Tools {
	return Tools{
		Search: func(_ context.Context, q string) (string, error) {
			return fmt.Sprintf("- %s (topic): canned snippet\n- Other page: unrelated\n", q), nil
		},
		Read: func(_ context.Context, title string) (string, error) {
			return title + "\n\nCanned page text about " + title + ".", nil
		},
		OutDir: outDir,
	}
}
