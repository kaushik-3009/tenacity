# ADR-0017: Agent layer: LLM calls, budgets and human approval

Status: Accepted (2026-11-18)

## Context
M5 adds what AI-agent workflows need on top of the engine:
* LLM and tool calls as activities;
* token and dollar budgets that hold across crashes;
* human approval;
* a replay debugger;
* traces;
* a demo agent.

The engine already provides:
* at-least-once activities with idempotency keys (ADR-0003);
* deterministic replay from history (ADR-0004);
* durable timers (ADR-0009);
* signals (ADR-0010).

The question is how much new server machinery the agent layer needs. This ADR decides
budgets and approval. The debugger and tracing get their own sections in DESIGN.md once
they are built.

## Decision
1. **SDK-only package `sdk/agent`.** No new server tables or APIs. Everything agent-specific
   is ordinary workflow code plus ordinary activities, so it inherits the engine's
   guarantees and its tests.

2. **Budgets are derived from history.** A `Budget` is a workflow-local value:
   * limits on tokens and micro-dollars;
   * a reservation map;
   * a ledger.

   Its state changes only at deterministic points of workflow code: reserving before an
   LLM activity is scheduled, and settling when its result is delivered. The worker
   rebuilds workflow state by replaying the full history on every workflow task, so the
   budget is rebuilt identically after any worker or server crash. Nothing extra is
   persisted, and it cannot drift from what the history says happened.

3. **Reserve before calling, settle after.**
   * Before an LLM call, the helper reserves an upper bound:
     * input tokens are estimated as the request's byte length plus a fixed per-message
       overhead (a BPE token is at least one byte for text);
     * output tokens are `MaxTokens`;
     * dollars come from a per-model price table in micro-dollars per million tokens.
   * If the reservation does not fit in what is left, the call is refused with
     `BudgetExceededError` and nothing is sent to the provider.
   * On success, the reservation is replaced by the usage the provider reported.

   Concurrent calls (`workflow.Go`) each hold their own reservation. Together they can
   never overcommit the limit.

4. **One provider call per activity attempt; retries happen in workflow code.** LLM
   activities are scheduled with `MaximumAttempts: 1`, and `CallLLM` retries with backoff
   (`workflow.Sleep`). Each retry makes a new reservation. Under server-side retries,
   attempts that the provider billed would be invisible to the workflow. Here every
   attempt is a recorded event.
   * A failed attempt keeps its full reservation as spend, because the provider may have
     billed it (timeout, worker crash after the response).
   * The one exception is a failure the provider reports as not billed: the activity
     returns an `activity.Error` of type `agent.NotBilled` (for example HTTP 429 or 529,
     or a request rejected before generation), and the reservation is released.

   The budget is therefore an upper bound on real spend, never an underestimate, as long
   as the provider honours `max_tokens`.

5. **Budget scope is one workflow run.** A limit shared across runs (per tenant) needs a
   ledger outside any single history. It is deferred. When it is built, it can use the same
   reserve/settle protocol against a ledger workflow or a server table.

6. **Approval = notify activity + signal + durable timer.** `RequestApproval(ctx, req,
   timeout)`:
   * schedules the activity `agent.approval.requested` with the request, which a
     registered `Notifier` delivers (log, webhook, chat). That records the pending request
     in history;
   * waits with `AwaitWithTimeout` on the signal channel `approval/<id>`.

   The decision arrives as a signal (`tenacity approve`). A timeout is a decision too
   (`TimedOut: true`). Signals sent early are buffered (ADR-0010), so a fast reviewer
   cannot be missed. Pending approvals are listed from history: a requested event with no
   matching signal yet.

7. **Budget top-ups go through approval in the application.** `CallLLM` does not wait on
   people. A workflow that wants a human to raise its limit catches `BudgetExceededError`,
   calls `RequestApproval`, and calls `Budget.Raise` on approval. The raise follows a
   recorded signal, so it replays deterministically.

## Consequences / limitations
* The input-token estimate is deliberately loose, about 4× for English. Budgets refuse
  calls early rather than overspend. A provider token-count call could tighten it, at one
  extra round trip per call.
* Spend from failed attempts is counted at the reserved upper bound, so reported spend can
  exceed the provider's bill. It is labelled `reserved-unknown` in the ledger, not actual.
* Budgets do not stop activities that are already running. A reservation is made before
  scheduling, so that is never needed.
* No cross-run budgets (decision 5) and no approval routing or roles. A notifier
  implementation can add those.
