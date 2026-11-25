// Package openai calls OpenAI's chat-completions API. The wire format is
// the one OpenRouter speaks, so this is the openrouter client pointed at
// api.openai.com with OpenAI's name for the output limit (ADR-0028).
package openai

import (
	"os"

	"github.com/kaushik-3009/tenacity/sdk/agent/openrouter"
)

// DefaultBaseURL is OpenAI's API.
const DefaultBaseURL = "https://api.openai.com/v1"

// New returns a provider for OpenAI. An empty apiKey reads OPENAI_API_KEY.
// Set Stream on the result for server-sent events with stall detection.
func New(apiKey string) *openrouter.Provider {
	if apiKey == "" {
		apiKey = os.Getenv("OPENAI_API_KEY")
	}
	return &openrouter.Provider{BaseURL: DefaultBaseURL, APIKey: apiKey, MaxCompletionTokens: true}
}
