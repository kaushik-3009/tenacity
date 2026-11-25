# ADR-0029: Cancel and terminate, retention, Prometheus metrics, live trace export

Status: Accepted (2026-11-25)

## Context
Running Tenacity for real needs four things it did not have:

* A way to stop a run. An agent stuck in a loop, or a job the user no longer wants,
  could only be left to finish or time out.
* A bound on storage. Every closed run's history was kept forever.
* Metrics a standard monitoring stack can scrape. `/v1/admin/store` returned JSON
  counters for benchmarks, not for alerting.
* Traces without running a command per run. `tenacity trace` (ADR-0018) builds a
  run's trace from history on demand; nothing exported traces as runs finished.

## Decision
1. **Two ways to stop a run.**
   * **Cancel** (`POST /v1/workflows/{id}/cancel`, `tenacity cancel`).
     * The server appends `WorkflowCancelRequested`, a *result* event, so the
       workflow sees it in its next task. A workflow task that tries to close the
       run without having seen it is rejected and re-run, as with a missed signal.
     * In the SDK, once the request has been delivered:
       * blocking calls on an unready result return `workflow.ErrCanceled`;
       * activities and timers started on a cancelable context fail at once
         without being scheduled;
       * results that were already in are still returned.
     * `workflow.WithoutCancel(ctx)` gives clean-up code a context that ignores
       the request.
     * A workflow that returns `ErrCanceled` closes as `CANCELED`; any other
       return value closes the run as usual. A second request is a no-op.
     * Delivery is deterministic: the request is a history event delivered at the
       same point on replay.
   * **Terminate** (`POST /v1/workflows/{id}/terminate`, `tenacity terminate`).
     * In one transaction, the server appends `WorkflowTerminated`, closes the run
       as `TERMINATED`, and deletes its tasks and timers.
     * No workflow code runs.
     * Activity attempts in flight lose their lease:
       * heartbeating attempts are cancelled on their next heartbeat
         (`stale_lease`, as before);
       * other attempts finish, and their results are refused.
   * Both take a reason, recorded in the event's failure message.
   * Both are allowed for the `client` role.
   * The console's run page gets a "Stop this run" panel with both actions.
2. **Retention** (`server -retention 720h`).
   * A loop on every node deletes runs closed longer ago than the retention, each
     with its history, tasks and timers.
   * It works oldest-closed first, through a new `closed_at` index.
   * It deletes 200 runs per transaction, so a backlog never holds a shard's
     writer for long.
   * Open runs are never deleted: `DeleteRun` refuses them.
   * The default is 0, which keeps runs forever, as before.
3. **Prometheus metrics** at `GET /metrics`, in the text format, written by hand.
   * Counters:
     * runs started, and runs closed by status;
     * signals, cancel requests and terminations;
     * tasks dispatched by kind;
     * workflow-task failures;
     * activity attempts by outcome (completed, retried, failed);
     * expired leases, fired timers, deleted runs;
     * store transactions by operation, group commits by shard;
     * trace exports by result.
   * Gauges: pending timers, the trace-export queue length.
   * One histogram: activity dispatch latency, from an attempt becoming due to a
     worker leasing it.
   * Labels have low cardinality: status, kind, outcome, operation, shard. There
     are no workflow IDs, types or tenants in labels.
   * With API keys on, any valid key may scrape: the page holds counts only.
4. **Live OpenTelemetry export** (`server -otlp-endpoint URL`, or the standard
   `OTEL_EXPORTER_OTLP_*` variables, including headers).
   * When a run closes, its ID goes on a bounded queue (4,096 runs).
   * An exporter goroutine builds each run's trace from history, with the same
     spans as `tenacity trace`, and posts batches of up to 32 runs as OTLP/JSON.
   * A failed request is retried twice, after 1 s and then 2 s.
   * When the queue is full, runs are dropped and counted. The transaction path
     never waits on the collector.
   * Collector headers are never logged.

## Consequences
* A run can now end four ways: COMPLETED, FAILED, CANCELED, TERMINATED.
  * Clients that compared against the old statuses keep working:
    `WaitForClose` waits for "not RUNNING".
  * The console, debugger and traces show the new events and statuses.
* Cancel is cooperative.
  * A workflow that ignores `ErrCanceled` from a blocking call keeps running; its
    later steps on a cancelable context fail at once, so it usually stops soon.
  * Terminate is the hard stop.
* Activities are not told about a cancel request. They stop when the run closes and
  their next heartbeat fails. An LLM call in flight when a run is cancelled
  completes and is billed, and the workflow then sees `ErrCanceled` from its next
  blocking call.
* Traces are exported when a run closes; open runs are not streamed.
  `tenacity trace` still shows an open run on demand.
* Export is at-most-once:
  * a server crash loses the queue;
  * a dropped or failed export is counted, not retried later.
  * `tenacity trace -otlp` can re-send any run that has not been deleted.
* Retention deletes history for good. Replays and `replay -check` of deleted runs
  are no longer possible, so the retention should be longer than the longest
  window in which old code must still replay.
* Metrics are per process and reset on restart. That is the usual model for
  Prometheus counters, which handles resets with `rate()`.
* Cluster mode has retention and metrics but not trace export yet; the flag is
  refused there.
* Metrics are hand-written, so no new module dependency was added. The OTLP payload
  reuses the existing encoder (ADR-0018).

## Alternatives
* **Cancel as a signal the workflow must handle.** Every workflow would need its own
  stop logic, and the server could not tell a requested stop from a failure.
* **Terminate by failing the run.** That loses the distinction operators need in
  dashboards, and it would wake the workflow's code.
* **Cancelling activities through the heartbeat response.** This is a better stop
  for long tool calls. It is deferred: it needs a protocol change in the heartbeat
  reply and in the SDK's activity context.
* **The Prometheus client library and the OpenTelemetry SDK.** These are standard,
  but add a large dependency tree for about 200 lines of text output. The trace
  encoder already existed.
* **Exporting spans as they happen.** This would need span state per open run on
  the server, and the span tree changes as results arrive. Building the trace from
  history at close gives the same trace as `tenacity trace`.
* **Archiving instead of deleting.** Copying histories to object storage before
  deleting them is a natural next step; deletion comes first because it bounds
  storage.
