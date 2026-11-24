package openrouter

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/agent"
)

// DefaultStallTimeout bounds the silence between two reads of a streamed
// response (and the wait for its headers).
const DefaultStallTimeout = 30 * time.Second

func (p *Provider) stallTimeout() time.Duration {
	if p.StallTimeout > 0 {
		return p.StallTimeout
	}
	return DefaultStallTimeout
}

// stallWatch cancels the request when no data has arrived for d. A nil
// *stallWatch is valid and never fires.
type stallWatch struct {
	d     time.Duration
	t     *time.Timer
	fire  atomic.Bool
	reads atomic.Int64 // bytes received, to tell "stalled before any data"
}

func newStallWatch(d time.Duration, cancel context.CancelFunc) *stallWatch {
	w := &stallWatch{d: d}
	w.t = time.AfterFunc(d, func() { w.fire.Store(true); cancel() })
	return w
}

func (w *stallWatch) touch(n int) {
	if w != nil && n > 0 {
		w.reads.Add(int64(n))
		w.t.Reset(w.d)
	}
}

func (w *stallWatch) stop() {
	if w != nil {
		w.t.Stop()
	}
}

func (w *stallWatch) fired() bool { return w != nil && w.fire.Load() }

// err is an outcome-unknown (retryable, billed-maybe) error: the provider
// may have started generating, so the reservation must be kept.
func (w *stallWatch) err() error {
	return fmt.Errorf("openrouter: stream stalled: no data for %v (%d bytes received)", w.d, w.reads.Load())
}

type watchedReader struct {
	r io.Reader
	w *stallWatch
}

func (r *watchedReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.w.touch(n)
	return n, err
}

// chunk is one streamed chat-completions event.
type chunk struct {
	Model   string `json:"model"`
	Choices []struct {
		Delta struct {
			Content   *string `json:"content"`
			ToolCalls []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function fn     `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string   `json:"finish_reason"`
		Error        *apiError `json:"error"`
	} `json:"choices"`
	Usage *usage    `json:"usage"`
	Error *apiError `json:"error"`
}

// decodeStream reads server-sent events until "data: [DONE]" and builds
// the same response the non-streamed call returns.
func decodeStream(body io.Reader, watch *stallWatch) (agent.LLMResponse, error) {
	var (
		model, finish string
		text          strings.Builder
		hasText       bool
		calls         []toolCall
		u             usage
		progressed    bool // any content or tool call received
	)
	fail := func(err error) (agent.LLMResponse, error) {
		if watch.fired() {
			return agent.LLMResponse{}, watch.err()
		}
		return agent.LLMResponse{}, err
	}
	// apiErr maps an error event. Before any output it is classified like an
	// HTTP error; after output began the provider may have billed tokens,
	// so the outcome is unknown.
	apiErr := func(e *apiError) error {
		if !progressed {
			return classify(codeOf(e.Code), e.Message)
		}
		return fmt.Errorf("openrouter: error mid-stream: %s", e.Message)
	}
	br := bufio.NewReaderSize(body, 64<<10)
	for {
		line, err := br.ReadString('\n')
		if err != nil && (line == "" || !errors.Is(err, io.EOF)) {
			if errors.Is(err, io.EOF) {
				return fail(errors.New("openrouter: stream ended before [DONE]"))
			}
			return fail(fmt.Errorf("openrouter: read stream: %w", err))
		}
		line = strings.TrimRight(line, "\r\n")
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			// Blank lines separate events; ":" lines are keep-alive comments
			// (OpenRouter sends ": OPENROUTER PROCESSING" while queued).
			if err != nil {
				return fail(errors.New("openrouter: stream ended before [DONE]"))
			}
			continue
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			break
		}
		var c chunk
		if jerr := json.Unmarshal([]byte(data), &c); jerr != nil {
			return fail(fmt.Errorf("openrouter: decode stream event: %w", jerr))
		}
		if c.Error != nil {
			return fail(apiErr(c.Error))
		}
		if c.Model != "" {
			model = c.Model
		}
		if c.Usage != nil {
			u = *c.Usage
		}
		for _, ch := range c.Choices {
			if ch.Error != nil {
				return fail(apiErr(ch.Error))
			}
			if ch.Delta.Content != nil {
				text.WriteString(*ch.Delta.Content)
				hasText = true
				progressed = progressed || *ch.Delta.Content != ""
			}
			for _, tc := range ch.Delta.ToolCalls {
				if tc.Index < 0 || tc.Index > 1024 {
					return fail(fmt.Errorf("openrouter: tool call index %d out of range", tc.Index))
				}
				for len(calls) <= tc.Index {
					calls = append(calls, toolCall{Type: "function"})
				}
				c := &calls[tc.Index]
				if tc.ID != "" {
					c.ID = tc.ID
				}
				if tc.Function.Name != "" {
					c.Function.Name = tc.Function.Name
				}
				c.Function.Arguments += tc.Function.Arguments
				progressed = true
			}
			if ch.FinishReason != nil && *ch.FinishReason != "" {
				finish = *ch.FinishReason
			}
		}
		if err != nil { // EOF right after a data line, without [DONE]
			return fail(errors.New("openrouter: stream ended before [DONE]"))
		}
	}
	msg := message{Role: "assistant", ToolCalls: calls}
	if hasText {
		s := text.String()
		msg.Content = &s
	}
	return build(model, msg, finish, u), nil
}

// IsStreamRequest reports whether a chat-completions request body asks for
// a streamed response (for fake servers).
func IsStreamRequest(body []byte) bool {
	var r struct {
		Stream bool `json:"stream"`
	}
	return json.Unmarshal(body, &r) == nil && r.Stream
}

// StreamEvents encodes resp as the server-sent events of a streamed
// response, with the text split into about n pieces (for fake servers and
// tests). Each element is one complete event including its blank line.
func StreamEvents(resp agent.LLMResponse, n int) []string {
	n = max(n, 1)
	ev := func(v any) string {
		b, _ := json.Marshal(v)
		return "data: " + string(b) + "\n\n"
	}
	type delta struct {
		Content   *string `json:"content,omitempty"`
		ToolCalls []any   `json:"tool_calls,omitempty"`
	}
	type choice struct {
		Index        int     `json:"index"`
		Delta        delta   `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	}
	type event struct {
		Model   string   `json:"model"`
		Choices []choice `json:"choices"`
		Usage   *usage   `json:"usage,omitempty"`
	}
	var out []string
	runes := []rune(resp.Text)
	step := max((len(runes)+n-1)/n, 1)
	for i := 0; i < len(runes); i += step {
		s := string(runes[i:min(i+step, len(runes))])
		out = append(out, ev(event{Model: resp.Model, Choices: []choice{{Delta: delta{Content: &s}}}}))
	}
	for i, c := range resp.ToolCalls {
		args := string(c.Input)
		half := len(args) / 2
		// The first event names the call; its arguments arrive in two parts.
		out = append(out, ev(event{Model: resp.Model, Choices: []choice{{Delta: delta{ToolCalls: []any{
			map[string]any{"index": i, "id": c.ID, "type": "function", "function": map[string]string{"name": c.Name, "arguments": args[:half]}}}}}}}))
		out = append(out, ev(event{Model: resp.Model, Choices: []choice{{Delta: delta{ToolCalls: []any{
			map[string]any{"index": i, "function": map[string]string{"arguments": args[half:]}}}}}}}))
	}
	fin := resp.StopReason
	out = append(out, ev(event{Model: resp.Model, Choices: []choice{{FinishReason: &fin}}}))
	out = append(out, ev(event{Model: resp.Model, Choices: []choice{}, Usage: &usage{PromptTokens: resp.Usage.InputTokens, CompletionTokens: resp.Usage.OutputTokens}}))
	return append(out, "data: [DONE]\n\n")
}

// WriteStream writes events to w, flushing each, with gap between them.
// It stops early if the client goes away.
func WriteStream(w http.ResponseWriter, r *http.Request, events []string, gap time.Duration) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	fl, _ := w.(http.Flusher)
	for i, e := range events {
		if i > 0 && gap > 0 {
			select {
			case <-time.After(gap):
			case <-r.Context().Done():
				return
			}
		}
		if _, err := io.WriteString(w, e); err != nil {
			return
		}
		if fl != nil {
			fl.Flush()
		}
	}
}
