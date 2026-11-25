// Package anthropic is an agent.Provider for Claude models on the Anthropic
// Messages API, built on the official Go SDK (ADR-0028).
//
//	agent.RegisterLLM(w, &anthropic.Provider{Stream: true})
//
// The SDK reads credentials as usual (ANTHROPIC_API_KEY, ...). Its own
// retries are off: each attempt is a separate activity, reserved in the
// budget on its own (ADR-0017), so every call that may have been billed is
// recorded.
package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ant "github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/agent"
)

// DefaultModel is used when LLMRequest.Model is empty.
const DefaultModel = "claude-opus-5-5"

// NativeProvider tags agent.Native content produced by this package.
const NativeProvider = "anthropic"

// DefaultStallTimeout bounds the silence between two stream events.
const DefaultStallTimeout = 60 * time.Second

// Provider calls the Messages API.
type Provider struct {
	// APIKey overrides the SDK's credential lookup (ANTHROPIC_API_KEY, ...).
	APIKey  string
	BaseURL string // default: the SDK's (api.anthropic.com or ANTHROPIC_BASE_URL)
	// Effort is output_config.effort: low, medium, high, xhigh or max.
	// Empty leaves the model's default.
	Effort string
	// NoRefusalFallback turns off server-side refusal fallbacks. By default
	// a request to a model that supports them is sent with
	// fallbacks: "default", so a request a safety classifier declines is
	// answered by Anthropic's recommended fallback model in the same call.
	NoRefusalFallback bool
	// Stream uses server-sent events. The result is the same; a call that
	// makes no progress for StallTimeout is aborted as outcome-unknown.
	Stream       bool
	StallTimeout time.Duration
	HTTPClient   *http.Client

	once   sync.Once
	client ant.Client
}

func (p *Provider) sdk() *ant.Client {
	p.once.Do(func() {
		opts := []option.RequestOption{option.WithMaxRetries(0)}
		if p.APIKey != "" {
			opts = append(opts, option.WithAPIKey(p.APIKey))
		}
		if p.BaseURL != "" {
			opts = append(opts, option.WithBaseURL(p.BaseURL))
		}
		if p.HTTPClient != nil {
			opts = append(opts, option.WithHTTPClient(p.HTTPClient))
		}
		p.client = ant.NewClient(opts...)
	})
	return &p.client
}

// fallbackModels accept fallbacks: "default" (server-side-fallback-2026-07-01).
var fallbackModels = map[string]bool{
	"claude-fable-5-2": true, "claude-mythos-5-2": true,
	"claude-fable-5-1": true, "claude-mythos-5-1": true,
	"claude-opus-5-5": true, "claude-opus-5": true, "claude-sonnet-5-5": true,
}

// Encode converts a provider-neutral request to Messages API parameters.
func (p *Provider) Encode(req agent.LLMRequest) (ant.BetaMessageNewParams, error) {
	model := req.Model
	if model == "" {
		model = DefaultModel
	}
	out := ant.BetaMessageNewParams{Model: ant.Model(model), MaxTokens: int64(req.MaxTokens)}
	if req.System != "" {
		out.System = []ant.BetaTextBlockParam{{Text: req.System}}
	}
	for i, m := range req.Messages {
		var blocks []ant.BetaContentBlockParamUnion
		switch {
		case m.Role == "assistant" && m.Native != nil && m.Native.Provider == NativeProvider:
			// Sent back exactly as received: thinking blocks keep their
			// signatures and order.
			var raws []json.RawMessage
			if err := json.Unmarshal(m.Native.Content, &raws); err != nil {
				return out, fmt.Errorf("message %d: native content: %w", i, err)
			}
			for _, r := range raws {
				var b ant.BetaContentBlockParamUnion
				if err := json.Unmarshal(r, &b); err != nil {
					return out, fmt.Errorf("message %d: native block: %w", i, err)
				}
				blocks = append(blocks, b)
			}
		case m.Role == "assistant":
			if m.Content != "" {
				blocks = append(blocks, ant.NewBetaTextBlock(m.Content))
			}
			for _, c := range m.ToolCalls {
				blocks = append(blocks, ant.NewBetaToolUseBlock(c.ID, c.Input, c.Name))
			}
		default:
			// All tool results of a turn go in one user message, first.
			for _, r := range m.ToolResults {
				blocks = append(blocks, ant.NewBetaToolResultBlock(r.CallID, r.Content, r.IsError))
			}
			if m.Content != "" {
				blocks = append(blocks, ant.NewBetaTextBlock(m.Content))
			}
		}
		if m.Role == "assistant" {
			out.Messages = append(out.Messages, ant.BetaMessageParam{OfAssistant: &ant.BetaAssistantMessageParam{Content: blocks}})
		} else {
			out.Messages = append(out.Messages, ant.NewBetaUserMessage(blocks...))
		}
	}
	for _, t := range req.Tools {
		schema, err := inputSchema(t.InputSchema)
		if err != nil {
			return out, fmt.Errorf("tool %s: %w", t.Name, err)
		}
		tp := ant.BetaToolParam{Name: t.Name, InputSchema: schema}
		if t.Description != "" {
			tp.Description = ant.String(t.Description)
		}
		out.Tools = append(out.Tools, ant.BetaToolUnionParam{OfTool: &tp})
	}
	if p.Effort != "" {
		out.OutputConfig.Effort = ant.BetaOutputConfigEffort(p.Effort)
	}
	if !p.NoRefusalFallback && fallbackModels[model] {
		out.Fallbacks = ant.BetaFallbacksParamOfDefault()
		out.Betas = append(out.Betas, ant.AnthropicBetaServerSideFallback2026_07_01)
	}
	return out, nil
}

// inputSchema splits a JSON schema into the SDK's fields; everything but
// type, properties and required (additionalProperties, $defs, ...) is kept
// as an extra field.
func inputSchema(raw json.RawMessage) (ant.BetaToolInputSchemaParam, error) {
	var s ant.BetaToolInputSchemaParam
	if len(raw) == 0 {
		return s, nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return s, fmt.Errorf("input schema: %w", err)
	}
	if t, ok := m["type"]; ok && t != "object" {
		return s, fmt.Errorf("input schema type is %v, want object", t)
	}
	s.Properties = m["properties"]
	if req, ok := m["required"].([]any); ok {
		for _, r := range req {
			if name, ok := r.(string); ok {
				s.Required = append(s.Required, name)
			}
		}
	}
	for k, v := range m {
		switch k {
		case "type", "properties", "required":
		default:
			if s.ExtraFields == nil {
				s.ExtraFields = map[string]any{}
			}
			s.ExtraFields[k] = v
		}
	}
	return s, nil
}

// Complete implements agent.Provider.
func (p *Provider) Complete(ctx context.Context, req agent.LLMRequest) (agent.LLMResponse, error) {
	params, err := p.Encode(req)
	if err != nil {
		return agent.LLMResponse{}, agent.NotBilledPermanent(fmt.Errorf("anthropic: %w", err))
	}
	var opts []option.RequestOption
	if key := activity.GetInfo(ctx).IdempotencyKey; key != "" {
		opts = append(opts, option.WithHeader(agent.IdempotencyHeader, key))
	}
	var msg *ant.BetaMessage
	if p.Stream {
		msg, err = p.stream(ctx, params, opts)
	} else {
		if msg, err = p.sdk().Beta.Messages.New(ctx, params, opts...); err != nil {
			err = classify(err)
		}
	}
	if err != nil {
		return agent.LLMResponse{}, err
	}
	return Decode(msg)
}

func (p *Provider) stream(ctx context.Context, params ant.BetaMessageNewParams, opts []option.RequestOption) (*ant.BetaMessage, error) {
	d := p.StallTimeout
	if d <= 0 {
		d = DefaultStallTimeout
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var stalled atomic.Bool
	timer := time.AfterFunc(d, func() { stalled.Store(true); cancel() })
	defer timer.Stop()

	s := p.sdk().Beta.Messages.NewStreaming(ctx, params, opts...)
	defer s.Close()
	var msg ant.BetaMessage
	events, output := 0, false
	for s.Next() {
		timer.Reset(d)
		ev := s.Current()
		events++
		if ev.Type == "content_block_start" || ev.Type == "content_block_delta" {
			output = true
		}
		if err := msg.Accumulate(ev); err != nil {
			return nil, fmt.Errorf("anthropic: stream: %w", err)
		}
	}
	if err := s.Err(); err != nil {
		if stalled.Load() {
			// The model may have been generating: outcome unknown, so the
			// reservation is kept and the activity retried (ADR-0022).
			return nil, fmt.Errorf("anthropic: stream stalled: no event for %v (%d events received)", d, events)
		}
		if output {
			// An error event after output began: tokens may be billed.
			return nil, fmt.Errorf("anthropic: error mid-stream: %w", err)
		}
		return nil, classify(err)
	}
	if msg.StopReason == "" {
		return nil, fmt.Errorf("anthropic: stream ended without a stop reason (%d events)", events)
	}
	return &msg, nil
}

// Decode converts a Messages API response to the provider-neutral form.
//
// After a refusal fallback the content holds a "fallback" block at each
// switch point. Thinking and tool_use blocks before the last one belong to
// the declined attempt: they are not run and not sent back (the API's echo
// rule); text before it is the partial answer the fallback model continued.
func Decode(msg *ant.BetaMessage) (agent.LLMResponse, error) {
	if msg == nil {
		return agent.LLMResponse{}, errors.New("anthropic: empty response")
	}
	out := agent.LLMResponse{StopReason: string(msg.StopReason), Model: string(msg.Model), Usage: usageOf(msg.Usage)}
	boundary := -1
	for i, b := range msg.Content {
		if b.Type == "fallback" {
			boundary = i
		}
	}
	var text strings.Builder
	var native []json.RawMessage
	for i, b := range msg.Content {
		before := i < boundary
		switch b.Type {
		case "text":
			text.WriteString(b.Text)
		case "tool_use":
			if !before {
				in := b.Input
				if len(in) == 0 {
					in = json.RawMessage(`{}`)
				}
				out.ToolCalls = append(out.ToolCalls, agent.ToolCall{ID: b.ID, Name: b.Name, Input: in})
			}
		}
		if before && b.Type != "text" {
			continue
		}
		raw, err := json.Marshal(b.ToParam())
		if err != nil {
			return out, fmt.Errorf("anthropic: encode %s block: %w", b.Type, err)
		}
		native = append(native, raw)
	}
	out.Text = text.String()
	if len(native) > 0 {
		c, _ := json.Marshal(native)
		out.Native = &agent.Native{Provider: NativeProvider, Content: c}
	}
	return out, nil
}

// usageOf counts every input token (cached or not) as input, and every
// attempt when fallbacks ran: the budget over-counts rather than under.
func usageOf(u ant.BetaUsage) agent.Usage {
	if len(u.Iterations) > 0 {
		var t agent.Usage
		for _, it := range u.Iterations {
			t.InputTokens += it.InputTokens + it.CacheCreationInputTokens + it.CacheReadInputTokens
			t.OutputTokens += it.OutputTokens
		}
		return t
	}
	return agent.Usage{
		InputTokens:  u.InputTokens + u.CacheCreationInputTokens + u.CacheReadInputTokens,
		OutputTokens: u.OutputTokens,
	}
}

// classify maps API errors to the agent failure kinds (ADR-0017): requests
// rejected or throttled before generation were not billed; server errors
// and transport failures leave the outcome unknown.
func classify(err error) error {
	var apiErr *ant.Error
	if !errors.As(err, &apiErr) {
		return fmt.Errorf("anthropic: %w", err) // transport: outcome unknown
	}
	e := fmt.Errorf("anthropic: HTTP %d: %w", apiErr.StatusCode, err)
	s := apiErr.StatusCode
	if s == http.StatusOK {
		// An error event in a stream, before any output: classify by type.
		s = statusOfType[string(apiErr.Type())]
	}
	switch {
	case s == http.StatusTooManyRequests, s == http.StatusServiceUnavailable, s == 529:
		return agent.NotBilled(e) // rate limited or overloaded: retry later
	case s == http.StatusRequestTimeout, s == http.StatusConflict:
		return e
	case s >= 400 && s < 500:
		return agent.NotBilledPermanent(e) // bad request, auth, billing, unknown model
	}
	return e
}

// statusOfType maps the error types of stream error events to the HTTP
// statuses the API uses for them; unknown types stay outcome-unknown.
var statusOfType = map[string]int{
	"invalid_request_error": 400,
	"authentication_error":  401,
	"billing_error":         402,
	"permission_error":      403,
	"not_found_error":       404,
	"request_too_large":     413,
	"rate_limit_error":      429,
	"api_error":             500,
	"overloaded_error":      529,
}
