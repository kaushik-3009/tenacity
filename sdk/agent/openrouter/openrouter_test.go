package openrouter

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/agent"
)

func TestEncodeToolConversation(t *testing.T) {
	req := agent.LLMRequest{
		Model: "m", System: "sys", MaxTokens: 10,
		Tools: []agent.ToolSpec{{Name: "search", Description: "d", InputSchema: json.RawMessage(`{"type":"object"}`)}},
		Messages: []agent.Message{
			{Role: "user", Content: "q"},
			{Role: "assistant", Content: "thinking", ToolCalls: []agent.ToolCall{{ID: "c1", Name: "search", Input: json.RawMessage(`{"q":"x"}`)}}},
			{Role: "user", ToolResults: []agent.ToolResult{{CallID: "c1", Content: "found"}, {CallID: "c2", Content: "boom", IsError: true}}},
		},
	}
	got, _ := json.Marshal(Encode(req, []string{"f1"}))
	want := `{"model":"m","models":["m","f1"],"messages":[` +
		`{"role":"system","content":"sys"},{"role":"user","content":"q"},` +
		`{"role":"assistant","content":"thinking","tool_calls":[{"id":"c1","type":"function","function":{"name":"search","arguments":"{\"q\":\"x\"}"}}]},` +
		`{"role":"tool","content":"found","tool_call_id":"c1"},{"role":"tool","content":"error: boom","tool_call_id":"c2"}],` +
		`"max_tokens":10,"tools":[{"type":"function","function":{"name":"search","description":"d","parameters":{"type":"object"}}}]}`
	if string(got) != want {
		t.Fatalf("encoded\n got %s\nwant %s", got, want)
	}
}

func serve(t *testing.T, status int, body string, check func(*http.Request, []byte)) *Provider {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if check != nil {
			check(r, b)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(ts.Close)
	return &Provider{BaseURL: ts.URL, APIKey: "test-key", Title: "t"}
}

func TestCompleteDecodesToolCallsAndUsage(t *testing.T) {
	p := serve(t, 200, `{"model":"m2","choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","content":null,
		"tool_calls":[{"id":"c1","type":"function","function":{"name":"search","arguments":"{\"q\":\"go\"}"}},
		              {"id":"c2","type":"function","function":{"name":"search","arguments":"{broken"}}]}}],
		"usage":{"prompt_tokens":12,"completion_tokens":5}}`,
		func(r *http.Request, b []byte) {
			if r.URL.Path != "/chat/completions" || r.Header.Get("Authorization") != "Bearer test-key" || r.Header.Get("X-Title") != "t" {
				t.Errorf("request %s %v", r.URL.Path, r.Header)
			}
		})
	resp, err := p.Complete(context.Background(), agent.LLMRequest{Model: "m", MaxTokens: 5, Messages: []agent.Message{{Role: "user", Content: "q"}}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Model != "m2" || resp.StopReason != "tool_calls" || resp.Usage != (agent.Usage{InputTokens: 12, OutputTokens: 5}) || len(resp.ToolCalls) != 2 {
		t.Fatalf("resp = %+v", resp)
	}
	if string(resp.ToolCalls[0].Input) != `{"q":"go"}` || string(resp.ToolCalls[1].Input) != `"{broken"` {
		t.Fatalf("tool inputs %s / %s", resp.ToolCalls[0].Input, resp.ToolCalls[1].Input)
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

func TestErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		status       int
		body         string
		notBilled    bool
		nonRetryable bool
	}{
		{429, `{"error":{"code":429,"message":"rate limited"}}`, true, false},
		{503, `{"error":{"code":503,"message":"no provider available"}}`, true, false},
		{400, `{"error":{"code":400,"message":"bad model"}}`, true, true},
		{401, `{"error":{"code":401,"message":"no auth"}}`, true, true},
		{500, `internal`, false, false},
		{408, `timeout`, false, false},
		// Upstream failure reported inside a 200.
		{200, `{"error":{"code":429,"message":"upstream rate limited"}}`, true, false},
		{200, `{"choices":[{"error":{"code":502,"message":"upstream died"}}]}`, false, false},
	} {
		p := serve(t, tc.status, tc.body, nil)
		_, err := p.Complete(context.Background(), agent.LLMRequest{Model: "m", MaxTokens: 1})
		if err == nil {
			t.Fatalf("%d %s: no error", tc.status, tc.body)
		}
		ae := failureOf(t, err)
		notBilled := ae != nil && ae.Type == agent.FailureNotBilled
		nonRetryable := ae != nil && ae.NonRetryable
		if notBilled != tc.notBilled || nonRetryable != tc.nonRetryable {
			t.Errorf("%d %s: notBilled=%v nonRetryable=%v (%v)", tc.status, tc.body, notBilled, nonRetryable, err)
		}
		if strings.Contains(err.Error(), "test-key") {
			t.Errorf("error leaks the key: %v", err)
		}
	}
}

func TestMissingKeyFailsWithoutCalling(t *testing.T) {
	_, err := (&Provider{BaseURL: "http://127.0.0.1:1"}).Complete(context.Background(), agent.LLMRequest{Model: "m", MaxTokens: 1})
	if ae := failureOf(t, err); ae == nil || !ae.NonRetryable || ae.Type != agent.FailureNotBilled {
		t.Fatalf("err = %v", err)
	}
}

func TestDecodeIsInverseOfEncode(t *testing.T) {
	req := agent.LLMRequest{
		Model: "m", System: "sys", MaxTokens: 10,
		Tools: []agent.ToolSpec{{Name: "search", Description: "d", InputSchema: json.RawMessage(`{"type":"object"}`)}},
		Messages: []agent.Message{
			{Role: "user", Content: "q"},
			{Role: "assistant", Content: "thinking", ToolCalls: []agent.ToolCall{{ID: "c1", Name: "search", Input: json.RawMessage(`{"q":"x"}`)}}},
			{Role: "user", ToolResults: []agent.ToolResult{{CallID: "c1", Content: "found"}, {CallID: "c2", Content: "boom", IsError: true}}, Content: "now answer"},
		},
	}
	body, _ := json.Marshal(Encode(req, nil))
	got, err := DecodeRequest(body)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := json.Marshal(req)
	b, _ := json.Marshal(got)
	if string(a) != string(b) {
		t.Fatalf("round trip\n got %s\nwant %s", b, a)
	}
}

func TestIdempotencyHeaderAndEncodeResponse(t *testing.T) {
	var gotKey string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get(IdempotencyHeader)
		b, _ := EncodeResponse(agent.LLMResponse{Text: "hi", StopReason: "stop", Model: "m", Usage: agent.Usage{InputTokens: 3, OutputTokens: 1}})
		_, _ = w.Write(b)
	}))
	defer ts.Close()
	ctx := activity.WithInfo(context.Background(), activity.Info{IdempotencyKey: "wf/run/7"})
	resp, err := (&Provider{BaseURL: ts.URL, APIKey: "k"}).Complete(ctx, agent.LLMRequest{Model: "m", MaxTokens: 5})
	if err != nil || gotKey != "wf/run/7" || resp.Text != "hi" || resp.Usage.OutputTokens != 1 {
		t.Fatalf("resp=%+v err=%v key=%q", resp, err, gotKey)
	}
}
