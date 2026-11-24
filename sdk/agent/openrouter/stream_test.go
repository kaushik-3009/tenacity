package openrouter

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/agent"
)

func streamServer(t *testing.T, h func(w http.ResponseWriter, r *http.Request, body []byte)) *Provider {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		h(w, r, b)
	}))
	t.Cleanup(srv.Close)
	return &Provider{BaseURL: srv.URL, APIKey: "k", Stream: true, StallTimeout: 300 * time.Millisecond}
}

var q = agent.LLMRequest{Model: "m", MaxTokens: 5, Messages: []agent.Message{{Role: "user", Content: "q"}}}

func TestStreamRoundTrip(t *testing.T) {
	want := agent.LLMResponse{
		Text:       "Raft elects a new leader when the old one stops sending heartbeats. ✓",
		ToolCalls:  []agent.ToolCall{{ID: "c1", Name: "search", Input: json.RawMessage(`{"q":"raft leader"}`)}, {ID: "c2", Name: "read", Input: json.RawMessage(`{"page":"Raft"}`)}},
		StopReason: "tool_calls", Usage: agent.Usage{InputTokens: 40, OutputTokens: 17}, Model: "m-final",
	}
	p := streamServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		var req struct {
			Stream        bool `json:"stream"`
			StreamOptions struct {
				IncludeUsage bool `json:"include_usage"`
			} `json:"stream_options"`
		}
		if json.Unmarshal(body, &req) != nil || !req.Stream || !req.StreamOptions.IncludeUsage || !IsStreamRequest(body) {
			t.Errorf("request body %s", body)
		}
		// Keep-alive comments and CRLF line ends must be tolerated.
		events := append([]string{": OPENROUTER PROCESSING\r\n\r\n"}, StreamEvents(want, 7)...)
		WriteStream(w, r, events, time.Millisecond)
	})
	got, err := p.Complete(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}

// A slow stream that keeps producing data is not a stall, even when the
// whole response takes far longer than the stall timeout.
func TestSlowStreamIsNotAStall(t *testing.T) {
	want := agent.LLMResponse{Text: "one two three four five six", StopReason: "stop", Usage: agent.Usage{InputTokens: 1, OutputTokens: 6}}
	p := streamServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		WriteStream(w, r, StreamEvents(want, 6), 150*time.Millisecond) // ~1.2 s total, timeout 300 ms
	})
	got, err := p.Complete(context.Background(), q)
	if err != nil || got.Text != want.Text {
		t.Fatalf("got %+v err %v", got, err)
	}
}

func TestStallIsOutcomeUnknown(t *testing.T) {
	for name, h := range map[string]func(w http.ResponseWriter, r *http.Request, _ []byte){
		"mid-stream": func(w http.ResponseWriter, r *http.Request, _ []byte) {
			ev := StreamEvents(agent.LLMResponse{Text: "partial answer", StopReason: "stop"}, 2)
			WriteStream(w, r, ev[:1], 0)
			<-r.Context().Done() // hang after the first chunk
		},
		"before-headers": func(w http.ResponseWriter, r *http.Request, _ []byte) {
			<-r.Context().Done()
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := streamServer(t, h)
			start := time.Now()
			_, err := p.Complete(context.Background(), q)
			if err == nil || !strings.Contains(err.Error(), "stream stalled") {
				t.Fatalf("err = %v", err)
			}
			if ae := failureOf(t, err); ae != nil {
				t.Fatalf("a stall must be outcome-unknown (retryable, billed-maybe), got %+v", ae)
			}
			if d := time.Since(start); d > 3*time.Second {
				t.Fatalf("took %v", d)
			}
		})
	}
}

func TestStreamErrorEvents(t *testing.T) {
	cases := []struct {
		name      string
		events    []string
		notBilled bool
	}{
		{"rate limited before output", []string{`data: {"error":{"code":429,"message":"slow down"}}` + "\n\n"}, true},
		{"error after output", []string{`data: {"choices":[{"delta":{"content":"half an ans"}}]}` + "\n\n",
			`data: {"choices":[{"delta":{},"error":{"code":502,"message":"upstream died"}}]}` + "\n\n"}, false},
		{"rate limited after output", []string{`data: {"choices":[{"delta":{"content":"x"}}]}` + "\n\n",
			`data: {"error":{"code":429,"message":"slow down"}}` + "\n\n"}, false},
		{"truncated", []string{`data: {"choices":[{"delta":{"content":"no done"}}]}` + "\n\n"}, false},
		{"bad json", []string{"data: {nope\n\n"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := streamServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) { WriteStream(w, r, c.events, 0) })
			_, err := p.Complete(context.Background(), q)
			if err == nil {
				t.Fatal("no error")
			}
			ae := failureOf(t, err)
			if got := ae != nil && ae.Type == agent.FailureNotBilled; got != c.notBilled {
				t.Fatalf("notBilled = %v, want %v (err %v)", got, c.notBilled, err)
			}
		})
	}
}

// A server that ignores "stream" and answers with plain JSON still works.
func TestStreamFallsBackToJSON(t *testing.T) {
	p := streamServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		b, _ := EncodeResponse(agent.LLMResponse{Text: "plain", StopReason: "stop"})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
	got, err := p.Complete(context.Background(), q)
	if err != nil || got.Text != "plain" {
		t.Fatalf("got %+v err %v", got, err)
	}
}

// HTTP errors before the stream starts are classified as before.
func TestStreamHTTPError(t *testing.T) {
	p := streamServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":429,"message":"limited"}}`))
	})
	_, err := p.Complete(context.Background(), q)
	if ae := failureOf(t, err); ae == nil || ae.Type != agent.FailureNotBilled {
		t.Fatalf("err = %v", err)
	}
}
