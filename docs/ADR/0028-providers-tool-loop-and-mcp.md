# ADR-0028: Native providers, a durable tool loop, and MCP tools as activities

Status: Accepted (2026-11-24)

## Context
The agent layer (ADR-0017) had one provider, an OpenAI-format client aimed at OpenRouter,
and left the tool-calling loop to each workflow. Three gaps for teams building agents:

* Claude models were reachable only through a router, without features of the
  Messages API itself: thinking blocks that must be sent back unchanged, refusal
  fallbacks, cache-token usage.
* Every agent re-wrote the same loop (call the model, run the tools it asks for,
  send the results back), and each copy had to get durability right.
* Tools usually live in MCP servers today, and there was no way to use one.

## Decision
1. **`sdk/agent/anthropic`: a provider on the official Go SDK** (`anthropic-sdk-go/v2`,
   the beta Messages surface). It sets:
   * **SDK retries off.** The engine retries, and each attempt is reserved in the
     budget on its own (ADR-0017).
   * **Streaming with a stall timeout.** Same semantics as ADR-0022.
   * **Thinking blocks preserved.** The response's content blocks are kept as opaque
     `agent.Native` content on the assistant turn and sent back exactly as they came.
     This is required when a model thinks and then calls tools.
   * **Refusal fallbacks on by default** for the models that support them
     (`fallbacks: "default"`). A declined request is answered by Anthropic's
     recommended fallback model in the same call.
     * After a mid-output fallback, thinking and tool_use blocks from before the last
       `fallback` block are neither run nor echoed, per the API's echo rule.
     * `NoRefusalFallback` turns this off.
   * **Errors** map to the same classes as before:
     * 429, 503 and 529 are not billed and retried;
     * other 4xx are not billed and permanent;
     * 5xx, transport failures and errors after output began are outcome-unknown.
     * Error events inside a stream arrive with HTTP status 200 and are classified by
       their error type.
2. **OpenAI through the existing client** (`sdk/agent/openai`).
   * The chat-completions wire format is the one OpenRouter speaks.
   * `openai.New` points the client at api.openai.com and sends `max_completion_tokens`.
3. **`agent.RunTools`: the tool loop as workflow steps.**
   * Each model call goes through `CallLLM` (budget, attempts).
   * Each tool call is an activity. All the calls of one turn run concurrently and
     their results return in the model's order.
   * Tools are registered with `agent.RegisterTool`.
   * Failures:
     * an unknown tool, a tool that fails after its retries, and a decode error are
       reported to the model as error results, and the loop continues;
     * cancellation still stops the workflow.
   * Tool calls are not run when the stop reason is `max_tokens`, `length` or `refusal`.
   * A tool with `RequireApproval` waits for a human (`RequestApproval`, ADR-0019).
     A rejection is the model's error result.
4. **MCP servers as activities** (`sdk/agent/mcp`).
   * The worker registers a server, over stdio or streamable HTTP.
   * Each server gets two activities: `mcp/<name>/list` and `mcp/<name>/call`.
   * In the workflow, `mcp.Tools` runs the list activity. The tool list is therefore
     recorded in history, and a replay never contacts the server.
   * Calls carry the activity's idempotency key in `_meta`.
   * JSON-RPC errors (an unknown tool, bad arguments) go to the model; transport
     failures are retried, and a dead stdio server is restarted.
   * The client is a small JSON-RPC implementation, not an SDK: it only needs
     `initialize`, `tools/list` and `tools/call`.

## Consequences
* A crash anywhere in an agent's tool loop resumes from history: finished model calls
  and tool calls are not repeated (the guarantee of every activity).
* Tools have at-least-once semantics, like every activity. Tools with side effects
  should use the idempotency key; the MCP client passes it in `_meta`.
* `agent.Message` grew a `Native` field. Histories recorded by one provider replay with
  another: providers that do not recognize the native content use the neutral text
  and tool calls.
* The Anthropic SDK is a new module dependency; only programs that import
  `sdk/agent/anthropic` link it.
* Budget accuracy is limited in two ways:
  * Cached input tokens are counted at the full input price, and every fallback
    attempt is counted, so the budget over-counts.
  * Fallback attempts are priced at the requested model's price, not the fallback's.
* MCP: only tools. Resources, prompts, sampling and elicitation are not used; a
  server's sampling request is answered "not supported".
* Tool names must satisfy the model API's rules. MCP names are passed through (with
  an optional prefix), not rewritten.

## Alternatives
* **The SDK's tool runner.** It loops inside one process; the loop's steps would not be
  recorded, and a crash would repeat every model and tool call.
* **One activity per MCP tool, registered at worker start.** The list would then come
  from the worker, not from history, and a server that adds a tool would leave
  workflows calling an activity no worker has.
* **Raw HTTP for the Anthropic API.** Fewer dependencies, but it would re-implement
  streaming accumulation and error types that the SDK already maintains as the API
  changes.
