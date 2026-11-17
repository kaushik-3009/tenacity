# ADR-0006: Failure detection — per-task leases, automatic heartbeats, age-ordered recovery

Status: Accepted (2026-11-17)

## Context
A worker that dies holding a task must be detected, and the task handed to someone else.
Every detector trades two errors against each other:

* **Too slow** → work sits idle. Recovery time is dominated by the detection timeout.
* **Too fast** → a live but slow worker (GC pause, CPU starvation, network blip) is declared
  dead and its task runs twice. Fencing (I5) keeps that *correct*: the slow worker's late
  result is rejected, and idempotency keys keep side effects single (ADR-0003). But it is
  **not free**. For an agent, a duplicate attempt can be a duplicate paid LLM call. Budgets
  (M5) count every attempt, which is why `ActivityAttemptFailed` is recorded durably.

## Decision
1. **Per-task leases with fencing tokens** are the only failure detector. The server never
   asks "is worker X alive?"; it asks "has this lease expired?". There is no worker
   membership protocol on the single-node server.
2. **Two timeouts per activity attempt:**
   * `start_to_close` bounds the whole attempt (catches hung code);
   * `heartbeat_timeout` (optional) bounds silence (catches a dead process). Heartbeats
     extend the lease to `min(now + heartbeat_timeout, started_at + start_to_close)`, so they
     can never keep a hung attempt alive past start-to-close (tested).
3. **The SDK heartbeats automatically** every `heartbeat_timeout / 3` while the activity
   runs. Consequence to defend: automatic heartbeats prove the *process* is alive, not that
   the activity makes progress. A hung activity is still caught, but only by start-to-close.
   (Temporal makes heartbeats explicit for that reason; we can add an explicit
   `activity.RecordHeartbeat(details)` later for progress checkpoints.)
4. **Workflow tasks have no heartbeat**, only a short lease (default 10 s; 2 s in chaos runs).
   They are pure CPU (replay) and should take milliseconds.
5. **A timed-out attempt goes through normal retry backoff.** Lease expiry is recorded as
   `ActivityAttemptFailed{type: HeartbeatTimeout | StartToCloseTimeout}`, so the debugger
   and budgets see it.
6. **Recovered workflow tasks keep their queue position.** The reaper clears the lease but
   keeps the original `visible_at`; polls serve oldest-visible first.

## Expected recovery time (activity, worker killed mid-attempt)
`heartbeat_timeout` (detect) + ≤ `reaper_interval` + `backoff(1)` (initial ±20%) + queue wait
+ re-execution. With the chaos config (1 s, 100 ms, 200 ms) the floor is about 1.3 s plus
execution. Measured p50 for activity tasks: 1.41–1.68 s over 3 runs (EVIDENCE E6).

## Evidence for decision 6 (found by measurement, not up front)
First 500-workflow chaos run: workflow-task recovery p50 **5.6 s**, max 10.2 s, against a
2 s lease, while activities recovered in about 1.4 s. A 100-workflow control run with the
same seed gave p50 **2.0 s**, so the extra time was queueing, not detection. Cause: the
reaper set `visible_at = now`, so a task a crashed worker was *already processing* went to
the back of a FIFO backlog of ~450 fresh tasks. After the fix, same config and seed:
p50 **2.05 s**, p99 4.06 s, max 4.06 s (EVIDENCE E7). In short: requeueing recovered work
by release time punishes the work that has already waited longest; order by age instead.

## Alternatives considered
* **Worker membership + failure detector** (gossip / phi-accrual, as in Cassandra/Akka): one
  detector per worker instead of per task, so all of a dead worker's tasks are reassigned
  at once. Rejected for now: per-task leases need no membership state and stay correct
  under partitions (only the lease holder can commit). Revisit with M4's metadata
  service if heartbeat write load becomes material.
* **Connection-based detection** (a dropped long-lived stream means a dead worker): faster
  than timeouts, but a dropped connection is not proof of death (proxies, NAT), so leases are
  still needed for safety. Possible optimisation once gRPC streaming exists (ADR-0005).
* **Server-pushed cancellation** instead of the worker discovering `stale_lease` on its next
  heartbeat: lower waste after a false positive; needs a push channel.

## Costs and limitations
* Each heartbeat is a write transaction. With SQLite (one writer) that is real load:
  8 activity pollers × 4 workers × 3 heartbeats/s ≈ 100 tx/s at saturation. Possible
  mitigations: batch heartbeats per worker, or keep leases in memory with lazy persistence.
  Measure before choosing (M6).
* Detection is judged by the server's clock only (worker clocks are never trusted), so
  clock skew between workers doesn't matter. Server clock jumps would; M4 moves leases to
  monotonic time plus fencing epochs.
