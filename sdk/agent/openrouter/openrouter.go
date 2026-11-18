// Package openrouter is an agent.Provider for OpenRouter, or for any
// endpoint that speaks the OpenAI chat-completions format.
//
// The API key is read by the caller (normally from $OPENROUTER_API_KEY) and
// is only ever sent in the Authorization header; it is never logged or put
// in errors.
package openrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"tenacity/sdk/activity"
	"tenacity/sdk/agent"
)

// DefaultBaseURL is OpenRouter's OpenAI-compatible API.
const DefaultBaseURL = "https://openrouter.ai/api/v1"

// Provider calls the chat-completions endpoint.
type Provider struct {
	BaseURL string // default DefaultBaseURL
	APIKey  string
	// Fallbacks are tried by OpenRouter, in order, when LLMRequest.Model is
	// unavailable (sent as the "models" list).
	Fallbacks []string
	// Title is sent as X-Title (OpenRouter's app attribution).
	Title  string
	Client *http.Client // default: 2 minute timeout
}

type fn struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
	Arguments   string          `json:"arguments,omitempty"`
}

type toolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function fn     `json:"function"`
}

type message struct {
	Role       string     `json:"role"`
	Content    *string    `json:"content"`
	ToolCalls  []toolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

type tool struct {
	Type     string `json:"type"`
	Function fn     `json:"function"`
}

type request struct {
	Model     string    `json:"model"`
	Models    []string  `json:"models,omitempty"`
	Messages  []message `json:"messages"`
	MaxTokens int       `json:"max_tokens"`
	Tools     []tool    `json:"tools,omitempty"`
}

type apiError struct {
	Code    any    `json:"code"`
	Message string `json:"message"`
}

type response struct {
	Model   string `json:"model"`
	Choices []struct {
		Message      message   `json:"message"`
		FinishReason string    `json:"finish_reason"`
		Error        *apiError `json:"error"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int64 `json:"prompt_tokens"`
		CompletionTokens int64 `json:"completion_tokens"`
	} `json:"usage"`
	Error *apiError `json:"error"`
}

func str(s string) *string { return &s }

// Encode converts a provider-neutral request to the wire format.
func Encode(req agent.LLMRequest, fallbacks []string) request {
	out := request{Model: req.Model, MaxTokens: req.MaxTokens}
	if len(fallbacks) > 0 {
		out.Models = append([]string{req.Model}, fallbacks...)
	}
	if req.System != "" {
		out.Messages = append(out.Messages, message{Role: "system", Content: str(req.System)})
	}
	for _, m := range req.Messages {
		switch {
		case len(m.ToolResults) > 0:
			// One "tool" message per result; any text goes after them.
			for _, r := range m.ToolResults {
				c := r.Content
				if r.IsError {
					c = "error: " + c
				}
				out.Messages = append(out.Messages, message{Role: "tool", ToolCallID: r.CallID, Content: str(c)})
			}
			if m.Content != "" {
				out.Messages = append(out.Messages, message{Role: m.Role, Content: str(m.Content)})
			}
		case len(m.ToolCalls) > 0:
			msg := message{Role: "assistant"}
			if m.Content != "" {
				msg.Content = str(m.Content)
			}
			for _, c := range m.ToolCalls {
				msg.ToolCalls = append(msg.ToolCalls, toolCall{ID: c.ID, Type: "function", Function: fn{Name: c.Name, Arguments: string(c.Input)}})
			}
			out.Messages = append(out.Messages, msg)
		default:
			out.Messages = append(out.Messages, message{Role: m.Role, Content: str(m.Content)})
		}
	}
	for _, t := range req.Tools {
		out.Tools = append(out.Tools, tool{Type: "function", Function: fn{Name: t.Name, Description: t.Description, Parameters: t.InputSchema}})
	}
	return out
}

// Complete implements agent.Provider.
func (p *Provider) Complete(ctx context.Context, req agent.LLMRequest) (agent.LLMResponse, error) {
	base := p.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	if p.APIKey == "" {
		return agent.LLMResponse{}, agent.NotBilledPermanent(errors.New("openrouter: no API key (set OPENROUTER_API_KEY)"))
	}
	body, err := json.Marshal(Encode(req, p.Fallbacks))
	if err != nil {
		return agent.LLMResponse{}, activity.NewNonRetryableError("openrouter: encode request: "+err.Error(), err)
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(base, "/")+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return agent.LLMResponse{}, activity.NewNonRetryableError("openrouter: "+err.Error(), err)
	}
	hreq.Header.Set("Authorization", "Bearer "+p.APIKey)
	hreq.Header.Set("Content-Type", "application/json")
	if p.Title != "" {
		hreq.Header.Set("X-Title", p.Title)
	}
	hc := p.Client
	if hc == nil {
		hc = &http.Client{Timeout: 2 * time.Minute}
	}
	resp, err := hc.Do(hreq)
	if err != nil {
		// The request may have reached the provider: outcome unknown.
		return agent.LLMResponse{}, fmt.Errorf("openrouter: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return agent.LLMResponse{}, fmt.Errorf("openrouter: read response: %w", err)
	}
	var r response
	decErr := json.Unmarshal(raw, &r)
	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(string(raw))
		if decErr == nil && r.Error != nil {
			msg = r.Error.Message
		}
		return agent.LLMResponse{}, classify(resp.StatusCode, msg)
	}
	if decErr != nil {
		return agent.LLMResponse{}, fmt.Errorf("openrouter: decode response: %w", decErr)
	}
	if r.Error != nil {
		// OpenRouter can report an upstream failure inside a 200 response.
		return agent.LLMResponse{}, classify(codeOf(r.Error.Code), r.Error.Message)
	}
	if len(r.Choices) == 0 {
		return agent.LLMResponse{}, errors.New("openrouter: response has no choices")
	}
	ch := r.Choices[0]
	if ch.Error != nil {
		return agent.LLMResponse{}, classify(codeOf(ch.Error.Code), ch.Error.Message)
	}
	out := agent.LLMResponse{
		StopReason: ch.FinishReason,
		Usage:      agent.Usage{InputTokens: r.Usage.PromptTokens, OutputTokens: r.Usage.CompletionTokens},
		Model:      r.Model,
	}
	if ch.Message.Content != nil {
		out.Text = *ch.Message.Content
	}
	for _, c := range ch.Message.ToolCalls {
		args := c.Function.Arguments
		if !json.Valid([]byte(args)) {
			// Models sometimes emit broken JSON; pass it as a string so the
			// tool can report the error back to the model.
			b, _ := json.Marshal(args)
			args = string(b)
		}
		out.ToolCalls = append(out.ToolCalls, agent.ToolCall{ID: c.ID, Name: c.Function.Name, Input: json.RawMessage(args)})
	}
	return out, nil
}

func codeOf(v any) int {
	if f, ok := v.(float64); ok {
		return int(f)
	}
	return 0
}

// classify maps an HTTP status to the agent failure kinds (ADR-0017):
// rejected or rate-limited requests were not billed; other server errors
// leave the outcome unknown.
func classify(status int, msg string) error {
	if len(msg) > 300 {
		msg = msg[:300] + "..."
	}
	err := fmt.Errorf("openrouter: HTTP %d: %s", status, msg)
	switch {
	case status == http.StatusTooManyRequests, status == http.StatusServiceUnavailable, status == 529:
		return agent.NotBilled(err) // retry later
	case status == http.StatusRequestTimeout:
		return err
	case status >= 400 && status < 500:
		return agent.NotBilledPermanent(err) // bad request, auth, no credits, unknown model
	}
	return err
}

// Prices looks up per-token prices of models from the public models list
// and converts them to agent.Price (micro-dollars per million tokens).
func Prices(ctx context.Context, baseURL string, models ...string) (map[string]agent.Price, error) {
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(baseURL, "/")+"/models", nil)
	if err != nil {
		return nil, err
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("openrouter: models: HTTP %d", resp.StatusCode)
	}
	var list struct {
		Data []struct {
			ID      string `json:"id"`
			Pricing struct {
				Prompt     string `json:"prompt"`
				Completion string `json:"completion"`
			} `json:"pricing"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		return nil, err
	}
	perMTok := func(usdPerToken string) (int64, error) {
		var f float64
		if _, err := fmt.Sscan(usdPerToken, &f); err != nil {
			return 0, fmt.Errorf("price %q: %w", usdPerToken, err)
		}
		// USD/token * 1e6 tokens * 1e6 micro-USD/USD, rounded up.
		return int64(math.Ceil(f * 1e12)), nil
	}
	out := map[string]agent.Price{}
	for _, m := range list.Data {
		for _, want := range models {
			if m.ID != want {
				continue
			}
			in, err := perMTok(m.Pricing.Prompt)
			if err != nil {
				return nil, err
			}
			o, err := perMTok(m.Pricing.Completion)
			if err != nil {
				return nil, err
			}
			out[m.ID] = agent.Price{InputPerMTok: in, OutputPerMTok: o}
		}
	}
	for _, want := range models {
		if _, ok := out[want]; !ok {
			return nil, fmt.Errorf("openrouter: model %q not in the models list", want)
		}
	}
	return out, nil
}
