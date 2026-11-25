# ADR-0030: Child workflows, continue-as-new and schedules

Status: Accepted (2026-11-25)

## Context
Agents built on Tenacity were single, finite runs. Three common shapes did not fit:

* **Fan-out to sub-agents.** A planner hands each sub-task to its own agent, with its
  own history, retries and trace, and waits for the results. Doing this from an
  activity hides the sub-agent from replay and from the console.
* **Long-lived agents.** An agent that loops for days grows its history without
  bound. Every workflow task replays the whole history, so it slows down and the
  store fills.
* **Recurring work.** "Summarise the inbox every morning" needed an external cron
  calling `tenacity start`.

Runs are spread over shards by workflow ID (ADR-0007), so a parent and its child are
usually on different shards, and one transaction cannot touch both.

## Decision
1. **Continue-as-new.**
   * A workflow returns `workflow.NewContinueAsNewError(ctx, input)`. It can
     optionally name another workflow type or task queue.
   * The SDK turns that into `CommandContinueAsNew`. In one transaction the server:
     * appends the terminal event `WorkflowContinuedAsNew` (with the new run ID);
     * closes the run as `CONTINUED_AS_NEW`;
     * deletes its timers and tasks;
     * inserts the next run under the same workflow ID, with the same parent;
     * appends `WorkflowStarted{ContinuedFromRunID}` and a workflow task.
   * The rule that a terminal command is refused while there are unseen result
     events (ADR-0010) also covers continue-as-new. A signal that arrives during
     the last task is therefore never lost; the task re-runs and sees it.
   * The new run's `created_at` is strictly after the old one's, so "latest run
     for this ID" is always the successor.
   * `workflow.HistoryLength(ctx)` tells a workflow when to continue. It is
     deterministic: on replay it returns the length the original execution saw.
2. **Child workflows.**
   * `workflow.ExecuteChildWorkflow(ctx, type, input, opts)` returns a Future.
     * Its default ID is `<parent>-child<seq>-<run prefix>`; it is deterministic,
       and it is unique per parent run.
     * It runs on the parent's task queue unless told otherwise.
     * Failure is a `*ChildWorkflowError` carrying the child's status and failure.
   * History events:
     * `ChildWorkflowScheduled` is the command event;
     * `ChildWorkflowStarted` is informational;
     * `ChildWorkflowCompleted` and `ChildWorkflowFailed` are result events, so
       they wake the parent like activity results.
   * **Cross-shard work goes through transfer tasks.**
     * A transfer is a durable task of kind `TRANSFER` on the source shard,
       written in the same transaction as the change that needs it.
     * A loop on each shard leases it (30 s), does an idempotent step on the
       target shard, then deletes it in a third transaction.
     * A failed step is released with backoff (attempt × 1 s, at most 1 min). The
       reaper releases leases that expire.
     * Delivery is at-least-once. Each step is idempotent:
       * a start that finds a run with the same parent reference reuses it;
       * a result already in the parent's history is not appended twice.
   * **Starting a child:**
     * the parent's command transaction writes `ChildWorkflowScheduled` and a
       transfer;
     * the transfer creates the child run on its shard;
     * then it records `ChildWorkflowStarted` in the parent. If an open run
       already holds the ID, it records `ChildWorkflowFailed`
       (`ChildWorkflowStartFailed`) instead.
   * **Finishing a child:** when a child completes, fails, is cancelled or is
     terminated, the closing transaction writes a transfer that appends the
     result to the parent and schedules a workflow task. Continue-as-new is not a
     close for the parent: it waits for the last run in the chain.
   * **Parents do not own their children's lifetimes.**
     * A parent that closes first abandons its children; their results are
       dropped.
     * Cancelling or terminating a parent does not cancel its children.
3. **Schedules.**
   * A schedule holds:
     * a spec: a five-field cron expression in UTC, or a fixed interval `every`
       of at least 1 s;
     * a workflow type, task queue and input;
     * an overlap policy: `skip` (the default) or `allow`.
   * It is stored in a `schedules` table on the shard of its ID.
   * A loop on each shard (1 s tick) fires due schedules:
     * each fire writes a transfer and moves `next_fire_at` forward from now;
     * missed fires while the server was down collapse into one.
   * The transfer applies the overlap policy and starts a run with ID
     `<schedule>-<fire time, UTC>`, so a retried fire cannot start two runs.
     `WorkflowStarted` records the schedule ID.
   * Operations:
     * API: create, get, list, delete, pause, unpause and trigger
       (`/v1/schedules`);
     * the CLI `schedule` command;
     * a Schedules page in the console.
4. **Store and schema.**
   * The SQLite schema goes to version 7; the Postgres schema gets the same
     changes.
   * `workflows.parent` holds the parent reference, and is added on migration.
   * There is a new `schedules` table.
   * The store gains `EventsOfType` for the idempotency checks.

## Consequences
* A long-lived agent can run indefinitely with a bounded history. The console
  links the runs in a chain; `tenacity history` shows one run.
* A sub-agent is a full run: its own history, trace, replay and console page. The
  parent's trace shows each child as a span.
* A child's result reaches the parent after up to three extra transactions, plus a
  loop wake-up; the transfer loop is woken directly by the committing
  transaction rather than waiting for a poll.
* Transfers are a general mechanism for cross-shard work. Schedules already use
  them, and future features (for example, signal-with-start across shards) can
  too.
* Missed schedule fires are not back-filled. A schedule that must not miss runs
  should use `allow` and a short interval, or carry its own catch-up logic.
* Cron is UTC only. There is no time-zone support and no seconds field.
* **Cluster mode (ADR-0014) refuses children and schedules for now.**
  * A child start fails at once, with `ChildWorkflowFailed`.
  * Schedule APIs return `bad_request`.
  * Continue-as-new stays within one shard, so it needs no transfer; it has not
    been tested in cluster mode yet.
  * Transfers need a cross-group protocol over Raft, which is deferred.

## Alternatives
* **Two-phase commit across shards.** It is correct, but it makes every child
  start depend on two shards being up together, and it adds a coordinator. A
  durable outbox with idempotent steps gives the same result with only one shard
  needed per step.
* **Children as activities that poll.** Simple, but the child is invisible to
  replay and to the console, and the polling holds a worker slot.
* **Parent-close policies** (terminate or cancel the children when the parent
  closes). These are useful, but they need a transfer per child on every close.
  Deferred: abandoning is the simplest policy that cannot lose data.
* **Back-filling missed schedule fires.** After a long outage this can start a
  storm of runs. Collapsing them is the safer default; back-fill can be added as
  an option.
* **A separate scheduler process.** Running it inside each shard's server reuses
  the shard's leases, transactions and failover, with nothing new to deploy.
