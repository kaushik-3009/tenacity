# ADR-0022: Model calls heartbeat and stream

Status: Accepted (2026-11-19)

## Context
In E24, a hard-killed worker's model call was retried only after the activity's 60 s
start-to-close timeout. E24 blamed this on the provider call: "a single provider call
cannot heartbeat mid-request".

That was wrong. The worker already sends heartbeats automatically while any activity
runs (`sdk/worker`, every HeartbeatTimeout/3). The research agent simply never set a
heartbeat timeout on its model calls, so the server had nothing to time out on except
start-to-close.

Two different failures need two different detectors:
1. **The worker dies** (process killed, machine lost). Its automatic heartbeats stop,
   and the server fails the attempt after the heartbeat timeout.
2. **The provider stalls.** The worker is alive and keeps heartbeating, but the HTTP
   response makes no progress: a hung upstream, or a connection that stopped
   delivering. Heartbeats cannot see this. Without streaming, the client only sees a
   response when it is complete, so a stall is indistinguishable from a slow answer
   until the timeout.

## Decision
1. **Heartbeats on model calls.** The research agent sets
   `CallOptions.HeartbeatTimeout`:
   * `-llm-heartbeat`, default 10 s, on `research-agent start` and `drill`;
   * the start-to-close timeout stays as the bound on the call as a whole.
2. **Streamed responses.** `openrouter.Provider.Stream` requests server-sent events
   (`stream: true`, with usage in the last event) and assembles the same
   `LLMResponse`:
   * text deltas;
   * tool-call deltas, merged by index (the first delta carries the ID and name, later
     ones append argument fragments);
   * the finish reason and usage.

   A server that ignores `stream` and answers with JSON still works. Streaming is on by
   default in `research-agent worker` (`-stream`).
3. **Stall timeout.** While streaming, if no byte arrives for `StallTimeout` (default
   30 s; this covers the wait for headers too), the request is cancelled.
   * The error is outcome-unknown, not "not billed": the provider may have started
     generating, so the budget keeps its reservation (ADR-0017), and the activity is
     retried.
   * Keep-alive comments (`: OPENROUTER PROCESSING`) count as data, so a call queued
     at the provider is not a stall. A provider that sends keep-alives forever is
     still bounded only by start-to-close.
4. **Error events inside the stream:**
   * before any output, they are classified like the HTTP status they carry (a 429 is
     "not billed, retry later");
   * after output began, they are outcome-unknown.
5. **Test harness.** `agentgate` streams by default. With `-p-stall`, the fake provider
   bills a response, sends one event, then hangs. That puts the stall path under the
   gate's checks: at most one bill per call, the ledger never under the provider, and
   publish exactly once.

## Consequences
* A killed worker's model call is retried after about the heartbeat timeout: 8–9 s in
  E27 against 58–60 s in E24.
* Each running model call heartbeats every ~3.3 s. With ADR-0021, those heartbeats do
  not fsync.
* A stalled provider costs at most `StallTimeout` per attempt instead of the whole
  start-to-close.
* **Not covered:** tokens are not streamed to anyone (the activity result is still the
  whole response), and partial output from a stalled call is discarded.
