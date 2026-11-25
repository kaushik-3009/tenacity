package openai

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kaushik-3009/tenacity/sdk/agent"
)

func TestOpenAIWireFormat(t *testing.T) {
	var body map[string]any
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		auth = r.Header.Get("Authorization")
		if r.URL.Path != "/chat/completions" {
			t.Errorf("path %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, `{"model":"gpt-x","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1}}`)
	}))
	defer srv.Close()
	p := New("sk-test")
	if p.BaseURL != DefaultBaseURL {
		t.Fatalf("base = %s", p.BaseURL)
	}
	p.BaseURL = srv.URL
	resp, err := p.Complete(context.Background(), agent.LLMRequest{Model: "gpt-x", MaxTokens: 50, Messages: []agent.Message{{Role: "user", Content: "q"}}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Text != "hi" || resp.Usage.OutputTokens != 1 || auth != "Bearer sk-test" {
		t.Fatalf("resp = %+v auth=%q", resp, auth)
	}
	if body["max_completion_tokens"] != float64(50) {
		t.Fatalf("body = %v", body)
	}
	if _, ok := body["max_tokens"]; ok {
		t.Fatalf("max_tokens sent: %v", body)
	}
}
