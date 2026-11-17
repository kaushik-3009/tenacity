# ADR-0008: Matching — in-memory dispatch index over durable tasks, weighted round-robin across tenants

Status: Accepted (2026-11-17)

## Context
Until M3 a poll ran `SELECT ... ORDER BY visible_at LIMIT 1` against the task table. With
shards, that becomes a scan of every shard per poll, and it gives no control over *whose*
task goes next. One tenant flooding a queue delays everyone behind it (measured: a 50-workflow
tenant waited 14–35 s behind a 2,000-workflow tenant under FIFO; EVIDENCE E11).

## Decision
1. **Tasks stay durable in their shard.** The matcher (`internal/matching`) holds only
   **references** `(shard, task_id, tenant, visible_at)` to tasks believed unleased.
2. **References are published after commit** through a per-transaction outbox, so the
   index never points at rolled-back work.
3. **Leasing is a conditional write on the specific task** (`Tx.LeaseTask(id)`: lease only
   if unleased and visible). A stale reference (task already leased, deleted or not yet
   visible) just fails the condition and is skipped or re-queued. **The matcher affects
   latency and fairness, never correctness.**
4. **The index is rebuilt from the shards** at startup and every 5 s (`ScanTasks`), so losing
   it (restart) or missing an update costs latency, not work.
5. **Scheduling**: within a tenant, oldest `visible_at` first (keeps the E7 property: work
   recovered from a dead worker goes ahead of newer work). Across tenants, **weighted
   round-robin**: a tenant keeps the turn for up to `weight` consecutive tasks, then the turn
   passes. This is deficit round-robin with unit task cost. FIFO (globally oldest first) is
   kept as a mode for comparison.
6. Retry backoff is a delayed heap inside the matcher; long polls wake on adds or when the
   earliest delayed task becomes due.

## Rationale
* **Why an in-memory index at all?** Dispatch decisions (fairness, priorities) need a view
  across tenants and shards; doing that in SQL per poll is N queries and can't express
  round-robin state. Temporal's matching service makes the same split: persisted task queue,
  in-memory dispatch.
* **Why references + conditional lease instead of making the matcher authoritative?** An
  authoritative in-memory queue needs its own durability and recovery protocol. A cache over
  the durable table only needs to be *eventually complete* (startup and periodic scans) and
  *safe to be wrong* (conditional lease). That is far less to get right.
* **Why WRR and not strict priority or weighted fair queuing by cost?** Agent tasks have
  wildly different costs (a 50 ms tool vs a 60 s LLM call), but the cost isn't known at
  dispatch time. Unit-cost round-robin bounds a tenant's wait by the number of active
  tenants, not by other tenants' backlog, which is the property that matters. Cost-aware
  DRR (charging LLM tokens) is a natural M5 extension now that budgets will record usage.

## Bugs this design surfaced (both found by tests or chaos, both fixed with regression tests)
* **Panic on a queue holding only delayed tasks** (empty tenant ring indexed): a poll
  during retry backoff would have crashed the server. Found by unit test.
* **Lost reference on a failed lease attempt.** The poller's request context was cancelled
  (worker killed mid-poll), so the lease transaction rolled back and the task stayed
  unleased, but its popped reference was dropped. The task waited for the next repair scan
  (chaos: a ~9 s recovery outlier). Fix: re-add the reference whenever the lease attempt
  errors. Regression test: `TestFailedLeaseAttemptKeepsTaskDispatchable`.

## Costs / limitations
* Memory is O(pending tasks) (one small struct per ready task).
* The periodic repair scan is O(unleased tasks per shard) on the shard's only connection
  (ADR-0007 consequence). Fine at our scale; needs paging for very large backlogs.
* Single-node: in M4 each shard owner runs its own matcher for the shards it owns, and
  pollers must reach the right owner (or a forwarding layer).
