# ADR-0020: Group commit per shard

Status: Accepted (2026-11-18)

## Context
E22 measured the engine on a laptop at `synchronous=FULL`, and fsync dominated:
* One workflow start costs 3.4 ms at FULL vs 0.52 ms at NORMAL.
* A 5-activity workflow takes 76 ms end to end vs 10 ms.
* Throughput plateaued at about 13–15 workflows/s on 4 shards, however much work was
  in flight.

Each shard is one SQLite file behind one connection (ADR-0002), and every `Store.Tx`
was its own `BEGIN IMMEDIATE … COMMIT`, so it paid its own flush. Under load, many
transactions wait on the same shard at once, and each still pays a full flush.

NORMAL is not the answer. It gives up durability on power loss, which DESIGN.md's
crash-safety claims depend on.

## Decision
**Group commit inside the store** (`internal/store/group.go`), on by default.
1. **Queueing.** Each shard has one committer goroutine. `Tx` calls are queued; when
   the committer is free, it takes every call that queued meanwhile (up to
   `MaxBatch`, default 128) as one batch.
2. **One transaction per batch.** The batch runs as one `BEGIN IMMEDIATE`
   transaction:
   * The fencing check runs once, inside the transaction, as before.
   * Each call runs in arrival order under its own `SAVEPOINT`.
   * One `COMMIT` covers the batch, so it pays one flush.
3. **Failure isolation.**
   * A call whose function returns an error is rolled back to its savepoint, and
     only that call gets the error.
   * A panic is rolled back the same way and re-raised in the caller's goroutine.
   * A call whose context ended while it was queued never runs.
   * If the `COMMIT` itself fails, every call in the batch gets the error and
     nothing in it is durable.
4. **Durability is unchanged for callers:** `Tx` returns only after the batch's
   `COMMIT`. A nil error still means the writes are durable. A call later in a batch
   may read an earlier call's uncommitted writes. That is equivalent to running the
   calls one after another, because they commit or fail together.
5. **No timer.** A batch is whatever arrived during the previous commit, so a lone
   call runs as a plain transaction with no added latency. Under load, batches grow
   by themselves.
6. **Opt-out:** `SQLiteOptions.NoGroupCommit`, or `-group-commit=false` on
   `tenacity server` and `bench`.

**Why this is safe for the server:** every `Tx` closure in `internal/server` only
writes local variables. In-memory effects (adding to the matching index, waking
timers) go through an outbox that is published after `Tx` returns, so a batch-level
failure cannot leave memory ahead of the database. Closures already reset their
locals at the top, because they could be retried.

## Consequences
* Fewer flushes under concurrency. Measured in E25, on one laptop at FULL:
  * starts from 64 clients went from 389/s to 2,299/s;
  * workflows with 32 in flight went from 13.4/s to 56.5/s;
  * nothing changed at one client or one workflow in flight (batch size 1.0).
* **The shard count is now a trade-off.** More shards split the same in-flight work
  into smaller batches. The disk flushes several files in parallel, but not enough to
  make up for that. On this laptop 2 shards beat 4 and 8 at 32 in flight (89 vs 59
  vs 50 workflows/s); without group commit, more shards were always faster.
* A call can wait behind up to `MaxBatch − 1` other calls plus one commit. Batches
  run calls serially, so one slow transaction (a large history read inside `Tx`)
  delays the calls behind it. That was already true with the single connection;
  only the unit of commit changed.
* Everything in a batch shares one failure domain at `COMMIT` time. That only
  matters for I/O errors, which failed the affected transaction before too.
* All existing store, server, integration, property and crash tests now run with
  group commit, because it is the default.
* Not done:
  * batching across shards (each shard is its own file, so each has its own
    commit);
  * an adaptive wait to grow batches at low load. It would trade latency for
    throughput, and nothing here needs that yet.
