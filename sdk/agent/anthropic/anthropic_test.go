package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/agent"
)

var addTool = agent.ToolSpec{Name: "add", Description: "Add two integers",
	InputSchema: json.RawMessage(`{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"}},"required":["a","b"],"additionalProperties":false}`)}

// reply is a response with thinking, text and a tool call, as the API
// returns it when a model thinks before calling a tool.
const reply = `{"id":"msg_1","type":"message","role":"assistant","model":"claude-opus-5-5",
 "content":[
  {"type":"thinking","thinking":"","signature":"sig-abc"},
  {"type":"text","text":"Let me add."},
  {"type":"tool_use","id":"toolu_1","name":"add","input":{"a":2,"b":3}}],
 "stop_reason":"tool_use","stop_sequence":null,
 "usage":{"input_tokens":100,"output_tokens":20,"cache_creation_input_tokens":5,"cache_read_input_tokens":50}}`

type call struct {
	body   map[string]any
	header http.Header
}

// fake serves POST /v1/messages; calls records each request.
func fake(t *testing.T, h func(w http.ResponseWriter, c call)) (*Provider, *[]call) {
	t.Helper()
	var calls []call
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			t.Errorf("path %s", r.URL.Path)
		}
		raw, _ := io.ReadAll(r.Body)
		c := call{header: r.Header.Clone()}
		if err := json.Unmarshal(raw, &c.body); err != nil {
			t.Errorf("request body: %v", err)
		}
		calls = append(calls, c)
		h(w, c)
	}))
	t.Cleanup(srv.Close)
	return &Provider{APIKey: "test-key", BaseURL: srv.URL}, &calls
}

func jsonReply(status int, body string) func(http.ResponseWriter, call) {
	return func(w http.ResponseWriter, _ call) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func ask(model string) agent.LLMRequest {
	return agent.LLMRequest{Model: model, System: "be brief", MaxTokens: 1000, Tools: []agent.ToolSpec{addTool},
		Messages: []agent.Message{{Role: "user", Content: "2+3?"}}}
}

func TestCompleteDecodesThinkingToolCallsAndUsage(t *testing.T) {
	p, calls := fake(t, jsonReply(200, reply))
	p.Effort = "high"
	resp, err := p.Complete(context.Background(), ask("claude-opus-5-5"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Text != "Let me add." || resp.StopReason != "tool_use" || resp.Model != "claude-opus-5-5" ||
		len(resp.ToolCalls) != 1 || resp.ToolCalls[0].ID != "toolu_1" || string(resp.ToolCalls[0].Input) != `{"a":2,"b":3}` {
		t.Fatalf("resp = %+v", resp)
	}
	// Cached input counts as input: the budget never under-counts.
	if resp.Usage != (agent.Usage{InputTokens: 155, OutputTokens: 20}) {
		t.Fatalf("usage = %+v", resp.Usage)
	}
	if len(*calls) != 1 {
		t.Fatalf("%d calls", len(*calls))
	}
	b := (*calls)[0].body
	if b["model"] != "claude-opus-5-5" || b["max_tokens"] != float64(1000) || b["fallbacks"] != "default" {
		t.Fatalf("body = %v", b)
	}
	if !strings.Contains((*calls)[0].header.Get("anthropic-beta"), "server-side-fallback-2026-07-01") {
		t.Fatalf("beta header = %q", (*calls)[0].header.Get("anthropic-beta"))
	}
	if oc, _ := b["output_config"].(map[string]any); oc["effort"] != "high" {
		t.Fatalf("output_config = %v", b["output_config"])
	}
	tools := b["tools"].([]any)
	schema := tools[0].(map[string]any)["input_schema"].(map[string]any)
	if schema["additionalProperties"] != false || len(schema["required"].([]any)) != 2 {
		t.Fatalf("schema = %v", schema)
	}

	// Next turn: the assistant turn goes back with its thinking block and
	// signature unchanged, then the tool result.
	next := ask("claude-opus-5-5")
	next.Messages = append(next.Messages, resp.Message(), agent.Message{Role: "user",
		ToolResults: []agent.ToolResult{{CallID: "toolu_1", Content: "5"}}})
	if _, err := p.Complete(context.Background(), next); err != nil {
		t.Fatal(err)
	}
	msgs := (*calls)[1].body["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("messages = %v", msgs)
	}
	asst := msgs[1].(map[string]any)["content"].([]any)
	first := asst[0].(map[string]any)
	if len(asst) != 3 || first["type"] != "thinking" || first["signature"] != "sig-abc" ||
		asst[2].(map[string]any)["id"] != "toolu_1" {
		t.Fatalf("assistant turn = %v", asst)
	}
	res := msgs[2].(map[string]any)["content"].([]any)[0].(map[string]any)
	if res["type"] != "tool_result" || res["tool_use_id"] != "toolu_1" {
		t.Fatalf("tool result = %v", res)
	}
}

func TestNoFallbackForModelsWithoutIt(t *testing.T) {
	p, calls := fake(t, jsonReply(200, reply))
	if _, err := p.Complete(context.Background(), ask("claude-haiku-5-5")); err != nil {
		t.Fatal(err)
	}
	p.NoRefusalFallback = true
	if _, err := p.Complete(context.Background(), ask("claude-opus-5-5")); err != nil {
		t.Fatal(err)
	}
	for i, c := range *calls {
		if _, ok := c.body["fallbacks"]; ok || strings.Contains(c.header.Get("anthropic-beta"), "fallback") {
			t.Fatalf("call %d sent fallbacks: %v %q", i, c.body["fallbacks"], c.header.Get("anthropic-beta"))
		}
	}
}

func TestFallbackBoundary(t *testing.T) {
	// A mid-output decline: the declined attempt's thinking and tool call
	// come before the fallback block; only what follows is run and echoed.
	body := `{"id":"m","type":"message","role":"assistant","model":"claude-opus-4-8","content":[
	  {"type":"thinking","thinking":"","signature":"s1"},
	  {"type":"text","text":"Part one. "},
	  {"type":"tool_use","id":"t_declined","name":"add","input":{"a":1,"b":1}},
	  {"type":"fallback","from":{"model":"claude-opus-5-5"},"to":{"model":"claude-opus-4-8"}},
	  {"type":"text","text":"Part two."},
	  {"type":"tool_use","id":"t_ok","name":"add","input":{"a":2,"b":2}}],
	 "stop_reason":"tool_use","stop_sequence":null,
	 "usage":{"input_tokens":10,"output_tokens":4,"cache_creation_input_tokens":0,"cache_read_input_tokens":0,
	  "iterations":[{"type":"message","input_tokens":100,"output_tokens":30,"cache_creation_input_tokens":0,"cache_read_input_tokens":0},
	                {"type":"fallback_message","input_tokens":110,"output_tokens":12,"cache_creation_input_tokens":0,"cache_read_input_tokens":7}]}}`
	p, _ := fake(t, jsonReply(200, body))
	resp, err := p.Complete(context.Background(), ask("claude-opus-5-5"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Text != "Part one. Part two." || len(resp.ToolCalls) != 1 || resp.ToolCalls[0].ID != "t_ok" {
		t.Fatalf("resp = %+v", resp)
	}
	if resp.Usage != (agent.Usage{InputTokens: 217, OutputTokens: 42}) {
		t.Fatalf("usage = %+v (want all attempts)", resp.Usage)
	}
	var native []map[string]any
	_ = json.Unmarshal(resp.Native.Content, &native)
	var types []string
	for _, b := range native {
		types = append(types, b["type"].(string))
	}
	if strings.Join(types, ",") != "text,fallback,text,tool_use" {
		t.Fatalf("echoed blocks = %v", types)
	}
}

func failureOf(t *testing.T, err error) *activity.Error {
	t.Helper()
	var ae *activity.Error
	if !errors.As(err, &ae) {
		return nil
	}
	return ae
}

func TestErrorClassificationAndNoSDKRetries(t *testing.T) {
	for _, tc := range []struct {
		status       int
		errType      string
		notBilled    bool
		nonRetryable bool
	}{
		{429, "rate_limit_error", true, false},
		{529, "overloaded_error", true, false},
		{400, "invalid_request_error", true, true},
		{401, "authentication_error", true, true},
		{404, "not_found_error", true, true},
		{500, "api_error", false, false},
	} {
		body := fmt.Sprintf(`{"type":"error","error":{"type":%q,"message":"nope"}}`, tc.errType)
		p, calls := fake(t, jsonReply(tc.status, body))
		_, err := p.Complete(context.Background(), ask("claude-opus-5-5"))
		if err == nil {
			t.Fatalf("%d: no error", tc.status)
		}
		ae := failureOf(t, err)
		notBilled := ae != nil && ae.Type == agent.FailureNotBilled
		nonRetryable := ae != nil && ae.NonRetryable
		if notBilled != tc.notBilled || nonRetryable != tc.nonRetryable {
			t.Errorf("%d: notBilled=%v nonRetryable=%v: %v", tc.status, notBilled, nonRetryable, err)
		}
		if len(*calls) != 1 {
			t.Errorf("%d: %d HTTP calls; the SDK must not retry (the engine does)", tc.status, len(*calls))
		}
	}
}

// sse writes server-sent events, one per (event, data) pair.
func sse(w http.ResponseWriter, pairs ...string) {
	w.Header().Set("Content-Type", "text/event-stream")
	f := w.(http.Flusher)
	for i := 0; i+1 < len(pairs); i += 2 {
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", pairs[i], pairs[i+1])
		f.Flush()
	}
}

var streamed = []string{
	"message_start", `{"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"claude-opus-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":100,"output_tokens":1,"cache_creation_input_tokens":0,"cache_read_input_tokens":0}}}`,
	"content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}`,
	"content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig-s"}}`,
	"content_block_stop", `{"type":"content_block_stop","index":0}`,
	"content_block_start", `{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}`,
	"content_block_delta", `{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Let me "}}`,
	"content_block_delta", `{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"add."}}`,
	"content_block_stop", `{"type":"content_block_stop","index":1}`,
	"content_block_start", `{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_1","name":"add","input":{}}}`,
	"content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"a\":2,"}}`,
	"content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"\"b\":3}"}}`,
	"content_block_stop", `{"type":"content_block_stop","index":2}`,
	"message_delta", `{"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"input_tokens":100,"output_tokens":20,"cache_creation_input_tokens":0,"cache_read_input_tokens":0}}`,
	"message_stop", `{"type":"message_stop"}`,
}

func TestStreamMatchesNonStreamed(t *testing.T) {
	p, calls := fake(t, func(w http.ResponseWriter, _ call) { sse(w, streamed...) })
	p.Stream = true
	resp, err := p.Complete(context.Background(), ask("claude-opus-5-5"))
	if err != nil {
		t.Fatal(err)
	}
	if (*calls)[0].body["stream"] != true {
		t.Fatalf("stream not requested: %v", (*calls)[0].body)
	}
	if resp.Text != "Let me add." || resp.StopReason != "tool_use" || len(resp.ToolCalls) != 1 ||
		string(resp.ToolCalls[0].Input) != `{"a":2,"b":3}` || resp.Usage != (agent.Usage{InputTokens: 100, OutputTokens: 20}) {
		t.Fatalf("resp = %+v", resp)
	}
	var native []map[string]any
	_ = json.Unmarshal(resp.Native.Content, &native)
	if len(native) != 3 || native[0]["signature"] != "sig-s" || native[2]["input"].(map[string]any)["b"] != float64(3) {
		t.Fatalf("native = %s", resp.Native.Content)
	}
}

func TestStreamStallIsOutcomeUnknown(t *testing.T) {
	release := make(chan struct{})
	p, _ := fake(t, func(w http.ResponseWriter, _ call) {
		sse(w, streamed[:6]...) // started a text block, then silence
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
	})
	t.Cleanup(func() { close(release) }) // runs before the server closes
	p.Stream, p.StallTimeout = true, 200*time.Millisecond
	start := time.Now()
	_, err := p.Complete(context.Background(), ask("claude-opus-5-5"))
	if err == nil || !strings.Contains(err.Error(), "stalled") {
		t.Fatalf("err = %v", err)
	}
	if failureOf(t, err) != nil {
		t.Fatalf("a stall must stay outcome-unknown (reservation kept): %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %v", d)
	}
}

func TestStreamErrorEvent(t *testing.T) {
	overloaded := `{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`
	var n atomic.Int32
	p, _ := fake(t, func(w http.ResponseWriter, _ call) {
		if n.Add(1) == 1 {
			sse(w, "message_start", streamed[1], "error", overloaded) // before any output
		} else {
			sse(w, append(append([]string{}, streamed[:12]...), "error", overloaded)...) // after output
		}
	})
	p.Stream = true
	_, err := p.Complete(context.Background(), ask("claude-opus-5-5"))
	t.Logf("before output: %v", err)
	if ae := failureOf(t, err); ae == nil || ae.Type != agent.FailureNotBilled || ae.NonRetryable {
		t.Fatalf("overloaded before output should be NotBilled and retryable: %v", err)
	}
	_, err = p.Complete(context.Background(), ask("claude-opus-5-5"))
	t.Logf("after output: %v", err)
	if err == nil || failureOf(t, err) != nil {
		t.Fatalf("an error after output began is outcome-unknown: %v", err)
	}
}

func TestEncodeWithoutNative(t *testing.T) {
	// A conversation recorded by another provider has no native content:
	// text and tool calls are rebuilt from the neutral fields.
	p := &Provider{}
	req := ask("")
	req.Messages = append(req.Messages,
		agent.Message{Role: "assistant", Content: "calling", ToolCalls: []agent.ToolCall{{ID: "c1", Name: "add", Input: json.RawMessage(`{"a":1,"b":2}`)}}},
		agent.Message{Role: "user", ToolResults: []agent.ToolResult{{CallID: "c1", Content: "boom", IsError: true}}})
	params, err := p.Encode(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(params)
	s := string(raw)
	for _, want := range []string{`"model":"claude-opus-5-5"`, `"type":"tool_use","id":"c1"`, `"is_error":true`, `"tool_use_id":"c1"`, `"system":[{"text":"be brief"`} {
		if !containsJSON(s, want) {
			t.Errorf("params lack %s:\n%s", want, s)
		}
	}
}

// containsJSON matches want's key/value pairs regardless of key order.
func containsJSON(s, want string) bool {
	for _, part := range strings.Split(strings.Trim(want, "{}[]"), ",") {
		if !strings.Contains(s, part) {
			return false
		}
	}
	return true
}
