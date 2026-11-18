# ADR-0019: Agent acceptance gate with a fake provider behind real HTTP

Status: Accepted (2026-11-18)

## Context
M6 asks for an acceptance gate: 1,000 agent workflows, random worker kills, and a
final report. The gate has to answer agent-level questions that the M2–M4 chaos
harness (`cmd/chaos`, generic activities) does not:
* Is an LLM call ever **executed twice** because of a crash? A duplicate here costs
  money and can give a different answer.
* Does the **budget ledger** (ADR-0017) ever under-count what the provider billed?
* Is the report **published exactly once iff a human approved it**?

A real model cannot run this. 1,000 workflows × ~11 calls is ~11,000 calls, which is
over the free tier's 1,000 requests/day. Even if it fit, a real provider does not
report which requests it billed, so the invariants could not be checked exactly.

## Decision
1. **A fake OpenAI-compatible server.** The workers use the real provider code
   (`sdk/agent/openrouter`): encoding, HTTP, error classification, usage parsing.
   Only the server is fake. It decodes the request (`openrouter.DecodeRequest`),
   answers with `research.FakeModel`, and:
   * returns HTTP 429 at random (3%) to drive the not-billed path;
   * **bills before its random latency**. A worker killed mid-call therefore leaves a
     call that was billed but whose response was lost. This is the case in which the
     ledger has to keep its reservation.
2. **Idempotency key on the wire.** The provider sends the activity's idempotency key
   in `X-Tenacity-Idempotency-Key`. OpenRouter ignores it. The fake server counts
   billed responses per key, which makes "billed at most once per LLM activity" an
   exact check. Retries in workflow code schedule a new activity (new key) by design
   (ADR-0017), so a second bill on the same key can only mean the engine re-ran a call
   whose outcome it had already recorded or leased away.
3. **Publish goes to the effect ledger** (`internal/effector`, as in E6), keyed by the
   activity idempotency key. The logical effect is `<workflow>/publish`.
4. **Human decisions are sent up front as signals.** Signals are buffered, so each
   approval is answered the moment it is asked. 1 in 5 publications is rejected. 1 in
   5 runs gets a tight token budget plus approved top-ups.
5. **Faults:** external hard kills of random workers (mean 1 s), plus self-crashes at
   the hook points: before an activity runs, **after an activity ran but before it
   was reported**, and before a workflow task completes. Server kills are left to
   `cmd/chaos` (E9, E18). They do not exercise agent-specific code.
6. **Checks:** every run completes; billed per key ≤ 1; every completed LLM
   activity was billed; ledger spent ≥ billed tokens per workflow; publish effects
   = 1 iff approved, else 0; no request without a key; plus `internal/verify` over the
   data files, with every history replayed against the workflow code.

## Consequences
* The gate costs 0 model calls and finishes in about 3 minutes on a laptop, so it can
  run on every change to the agent layer.
* It does not test model behaviour: answer quality, tool-choice variety, long or
  streaming responses, or a real provider's billing quirks. The phased-kill drills
  (`research-agent drill`) cover the real-provider path at small scale. They hard-kill
  a real worker during the plan call, a tool call, synthesis, and the approval wait.
* "Ledger ≥ billed" is checked, but over-counting is not. When a call's outcome is
  unknown, the full upper-bound reservation is kept. That is safe, and the report
  says by how much it over-counts.
* `X-Tenacity-Idempotency-Key` is not a provider standard. A provider that dedups by
  a header of its own (for example `Idempotency-Key`) could reuse the same value.
