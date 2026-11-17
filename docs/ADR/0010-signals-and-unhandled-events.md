# ADR-0010: Signals — buffered per name, and completion is rejected while unseen events exist

Status: Accepted (2026-11-17)

## Context
Human-in-the-loop needs external input to reach a running workflow ("approve", "reject",
"edit the prompt"), possibly days later, possibly while a worker is mid-way through a
workflow task, and possibly right as the workflow decides to finish.

## Decision
1. `POST /v1/workflows/{id}/signal {name, payload}` appends `SignalReceived` to the open
   run and ensures a workflow task, in one transaction on the run's shard. A signal to a
   closed workflow fails with `not_running`; it is never silently accepted.
2. Signals are **result events**: replay delivers them in the same workflow-task batches the
   original execution saw (the `seen_event_id` mechanism, ADR-0004), so code like "approve
   if the signal came before the timer" replays deterministically.
3. The SDK buffers signals per name in arrival order (`GetSignalChannel(...).Receive`), and
   offers `Await(cond)` / `AwaitWithTimeout(d, cond)` on top of the coroutine scheduler and
   durable timers.
4. **Unhandled-event rule**: if a workflow task tries to *close* the workflow (complete or
   fail) while events it did not see (signals, activity results, timer firings) have
   arrived after its `seen_event_id`, the server **rejects** the commands
   (`unhandled_events`), appends nothing, and re-dispatches the task immediately. The next
   replay sees the events and decides again.

## Why rule 4 matters (the interview question)
Without it there is a race: the workflow's last task runs with history up to event 40 and
decides "nothing to wait for, complete". Meanwhile an `approve` (or `cancel`) signal is
appended as event 41. Accepting the completion makes event 41 a signal that was durably
acknowledged (the sender got 200) and never processed. That is silent data loss at the
API boundary. Non-terminal commands don't need this check: they are valid for the prefix
they were computed from, and the new events trigger another workflow task anyway.
Mutation-tested: disabling the rule makes `TestCompletionWithUnseenSignalIsRejected` fail.

## Limitations
* **Signals are at-least-once from a retrying client.** If the server commits the signal and
  dies before replying, a client retry appends it again. Workflows must treat signals as
  idempotent (the chaos workflow consumes one `approve` and ignores extras). The fix is a
  client-supplied request ID deduplicated in the shard (as Temporal does); planned, not built.
* No signal-with-start, no queries (read-only inspection of workflow state) yet.
