# ADR-0009: Durable timers — per-shard timer table indexed by fire_at, batched firing

Status: Accepted (2026-11-17)

## Context
Agent workflows wait: for a rate limit to reset, for a human, for a scheduled follow-up.
Waits can last days, must survive restarts, and a shard may hold a very large number of
pending timers (requirement: 1M). Options:

* **Hierarchical timing wheel in memory** (Kafka, Netty): O(1) insert/expire, but it is
  memory, so you need a separate durable log and a recovery procedure to rebuild the wheel,
  and memory is O(pending).
* **Time-bucketed table** (rows keyed by coarse time bucket, scan the current bucket).
* **Table ordered by fire_at** (a B-tree): O(log n) insert/delete, "what is due" is a range
  scan at the left edge.

## Decision
* A `timers(run_id, seq, fire_at)` table in each shard, with an index on `fire_at`.
  `TimerStarted` and the timer row are written in the workflow task's transaction.
* One **timer loop per shard**: fire up to 256 due timers in **one transaction** (append
  `TimerFired`, ensure a workflow task, delete the row), then sleep until the earliest
  `fire_at` (an indexed `MIN`), a wake-up from a newly inserted timer, or 1 s (safety net).
* Pending timers are never loaded into memory. Closing a run deletes its timers.
* Firing lag is observable from history: `TimerFired.time − TimerStarted.fire_at`.

## Rationale
* A B-tree on `fire_at` **is** a time-bucketed table with infinitely fine buckets, without
  choosing a bucket size. The cost of "find due" is O(log n + due), independent of how many
  timers are pending far in the future.
* Using the shard's own store means firing is in the same transaction as the history append:
  a crash can neither lose a firing nor fire twice. A timing wheel would need that
  atomicity rebuilt on top.
* Batching 256 firings per transaction amortises the fsync (group commit); firing
  throughput is fsync-bound, not index-bound.

## Measured (EVIDENCE E10)
* With 1,000,000 pending timers on the shard, firing **sustained the offered 2,000/s** (20,000
  timers over 10 s) in 4/4 runs, the same as with 0 pending. Lag distributions overlapped
  (p99 45–316 ms with 1M pending vs 50–468 ms with 0); run-to-run noise on the laptop
  exceeded any difference.
* Saturated firing capacity: about 3.2–3.5k timers/s per shard either way (one run each).
* Go heap after firing: 2.6–2.7 MB with or without 1M pending.
* First attempt at this benchmark showed 1M pending *hurting* firing badly (lag p50 2 s).
  The profile showed 45% of CPU in the benchmark's own `COUNT(*)` polling, which held the
  shard's only connection. That was an artifact, fixed in the harness, and is the reason
  for the "no O(n) on hot shards" rule in ADR-0007.

## Limitations
* No `CancelTimer` command yet. `AwaitWithTimeout` leaves its timer pending if the condition
  wins; the later firing is a harmless no-op workflow task, and the row is deleted when the
  workflow closes.
* Timer resolution is bounded by the loop wake-up and fsync latency (ms), not sub-ms.
* The 1M pending rows in the benchmark were bulk-inserted directly into the table, not
  created through workflows; only firing went through the production path.
