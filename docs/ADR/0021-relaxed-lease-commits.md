# ADR-0021: Leases and heartbeats commit without fsync

Status: Accepted (2026-11-19)

## Context
After group commit (ADR-0020), the per-operation counters added in M8 show where a
5-activity workflow's 23 writing transactions go (E26):

| operation | per workflow |
|---|---|
| start | 1 |
| lease workflow task | 6 |
| complete workflow task | 6 |
| lease activity task | 5 |
| complete activity task | 5 |

The reaper and timer loops add about 2.5 more transactions per workflow, but those write
nothing and so cost no fsync.

At one workflow in flight, nothing can be batched, so each of the 23 is its own flush.
That is most of the 50–75 ms a workflow takes on this laptop at `synchronous=FULL`.

Almost half of them (11 of 23) only record that a worker holds a task. That state can be
lost:
* A lost lease means the task is leasable again.
* A worker that holds a lost lease will be told its lease is stale, or will race a new
  holder that is fenced by the token.

Heartbeats only extend a lease, so they can be lost the same way.

## Decision
1. **Relaxed transactions.** `Store.TxRelaxed` is `Tx` for writes that may be lost on
   power failure.
   * At `FULL` it commits at `synchronous=NORMAL`. In WAL mode that writes the WAL frames
     but does not fsync them.
   * Atomicity and isolation are unchanged.
   * The server uses it for exactly three operations: lease workflow task, lease activity
     task, and activity heartbeat.
2. **What survives what:**
   * **Process crash** (the failure every crash test here injects): a relaxed commit
     survives, because its WAL frames are already in the OS page cache.
   * **Power loss:** only a relaxed commit made since the last synced commit can be lost.
     The WAL is one sequential file, so the next `FULL` commit fsyncs every earlier frame
     with it.
   * **Workflow state** (events, tasks created, timers, results) is never written relaxed.
3. **Lease tokens never repeat.** A lost lease rolls its token back. To make sure that
   token is never issued again:
   * Each shard file has a `boot` counter, raised in the setup transaction every time
     the file is opened. That commit is synced at the configured level.
   * A lease token is `max(previous + 1, boot << 32)`.
   * After a power failure, the next open raises the floor above every token the lost
     boot could have issued (fewer than 2³² leases per task per boot), so a stale worker's
     token cannot match a new lease.
4. **Batching.** A group-commit batch is relaxed only if every call in it is relaxed.
   The committer switches the pragma between batches; it is the only writer.
5. **Opt-out:** `-relaxed-leases=false` on `tenacity server` and `bench`, or
   `SQLiteOptions.NoRelaxedTx`. The feature is off when the configured level is already
   below `FULL`.

## Consequences
* Fsyncs per 5-activity workflow fall from 23 to 12 (E26). At 1 in flight, end-to-end
  p50 fell from 83 to 50 ms; at 8 in flight, throughput rose 1.9×; at 32 in flight,
  where group commit already shares flushes, it rose 10%.
* **After a power failure** (never after a process crash), some activities may run
  again. Activities are already at-least-once with idempotency keys (DESIGN invariant
  I6), so effects still apply once. Fencing (I5) holds because tokens never repeat.
* **Not tested end to end:** the chaos harness kills processes; it does not cut power.
  The power-loss path is argued here and its token floor is unit-tested.
* Lease tokens are now large numbers (2³² and up). They are opaque to workers, and JSON
  carries them exactly up to boot 2²¹.
* Opening a shard file is now a write, including read-only tooling opens such as
  `verify`. It was already a write transaction because of schema setup.
