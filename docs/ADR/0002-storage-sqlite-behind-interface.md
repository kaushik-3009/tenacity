# ADR-0002: Storage — SQLite (pure Go) behind a `Store` interface, optimistic concurrency per run

Status: Accepted (2026-11-17)

## Context
History must be durable and append-only. Appending events, creating the tasks they imply
(activity task, next workflow task) and updating run status must be **atomic**, or a crash
between them leaves orphaned runs (I7) or tasks pointing at events that don't exist.

## Decision
1. Define `store.Store` with coarse, transactional operations that match the domain, not
   generic KV: `CreateRun`, `AppendEvents(runID, expectedNextEventID, events, newTasks,
   taskToComplete)`, `PollTask`, `ExtendLease`, `CompleteTask`, `ReadHistory`, ...
2. First implementation: **SQLite** via `modernc.org/sqlite` (pure Go, no cgo; the dev machine
   has no C toolchain). WAL journal mode, `synchronous=FULL` so a committed transaction survives
   power loss, not just a process crash.
3. **Optimistic concurrency per run**: every append is
   `UPDATE workflows SET next_event_id = ? WHERE run_id = ? AND next_event_id = ?`. If zero rows
   change, it's a conflict and the transaction aborts. Event IDs come from that counter, so they
   are gapless (I1).
4. Postgres as a second implementation when multi-node benchmarks need it (M4/M6). The interface
   is the seam for an own WAL/LSM later.

## Rationale
* **Coarse interface**: the invariants are about multi-row atomicity. A generic KV interface
  would push transaction logic into the service layer and make a later storage swap harder,
  because every backend would need multi-key transactions anyway.
* **SQLite**: zero ops, file-level reproducibility (copy the file to reproduce a bug), and
  real ACID transactions. One writer at a time is fine for single-node M1–M3. **It also caps
  throughput**, so single-node benchmarks will be labelled "SQLite, single writer" and are not
  claims about the architecture's ceiling.
* **Optimistic concurrency rather than row locks**: a run has one logical writer (the holder
  of its workflow task), so conflicts are rare and only happen in failure cases (F5). CAS is
  simple, works the same on SQLite and Postgres, and is the same shape as conditional writes in
  DynamoDB/Cassandra LWT, so it ports.

## Consequences
* SQLite serializes all writers, so throughput is bounded by fsyncs/sec of the disk unless we batch.
  Group commit (batching appends from many runs into one transaction) is an M6 optimisation to
  measure, not assume.
* `synchronous=FULL` is slower than `NORMAL`. Durability claims require FULL; benchmarks
  report which mode was used.
* Windows file locking differs from POSIX. Only one server process opens a DB file (enforced by
  a lock file), so this doesn't matter for correctness.

## Alternatives rejected
* **Embedded KV (bbolt/badger/pebble)**: we'd hand-roll secondary indexes (tasks by visibility
  time, timers by bucket). Pebble is the likely base if we build our own engine later.
* **Event-sourcing on Kafka-like log**: no conditional append; would need a separate
  coordination layer for CAS.
