# ADR-0024: A Postgres backend with the same transaction model

Status: Accepted (2026-11-19)

## Context
Every shard has been a SQLite file on the server's own disk. That ties storage to one
machine: cluster mode (ADR-0014) moves shard ownership between processes, but they all
open the same files. SQLite also has a single writer per file, which is why shards exist.

A Postgres backend lets the server run apart from its storage, on another machine,
against a database that is replicated and backed up by tools people already run. It
also allows a test SQLite cannot: crashing the database while the server keeps
running.

The service layer was written against `store.Tx` with one assumption it never states
outright: a transaction sees no concurrent writer on its shard. SQLite guaranteed this
with one connection per file. Many service operations read and then write (lease the
oldest visible task; check the run's status, then append), and they rely on it.

## Decision
1. **Same model, same tables.** `store.OpenPostgres(dsn, shards, opts)` creates:
   * `<ns>_meta.cluster`, which fixes the shard count (invariant I10, as `cluster.json`
     does for SQLite);
   * one schema `<ns>_sNNNN` per shard, with the SQLite tables translated
     (`BIGINT` nanoseconds, `BYTEA` payloads, partial indexes kept).

   Setup runs under an advisory lock, so nodes starting together do not race.
2. **One writer connection per shard.** Each shard has a pool of exactly one
   connection for transactions, plus a small pool for reads outside transactions.
   Within one process a shard's transactions are therefore serial, as with SQLite, and
   the service needs no change. This gives up concurrency inside a shard; shards still
   run in parallel.
3. **Group commit is shared.** The ADR-0020 committer now runs on a small
   `batchBackend` interface: begin, savepoint, changed-rows check, commit. Both
   backends implement it, so Postgres batches concurrent calls on a shard into one
   transaction and one WAL flush, with a savepoint each. A failing call, including one
   whose SQL fails (which aborts a Postgres transaction), rolls back to its savepoint
   alone. A batch "wrote" if `pg_current_xact_id_if_assigned()` is set.
4. **Relaxed commits (ADR-0021).** `TxRelaxed` sets `synchronous_commit = off` for the
   transaction:
   * a crash of the Tenacity process cannot lose it, because the commit is already in
     Postgres;
   * a crash of Postgres or its machine can.

   Lease tokens keep their floor: every time the writer connection is (re)established,
   it raises the shard's boot counter with a synchronous commit before serving any
   transaction. A Postgres crash breaks the connection, so the first transaction after
   it runs with a floor above every token issued before, and a lost lease is never
   issued again with the same token.
5. **Fencing (ADR-0013).** Writers take a shared advisory lock on their shard for the
   whole transaction, then read `shard_meta.epoch` in a *later* statement. `Acquire`
   takes the lock exclusively.
   * The read must be in a later statement because a statement's snapshot is taken
     before it waits for the lock.
   * The lock costs no transaction ID, so a read-only transaction stays free.

   `TestFencingUnderConcurrentTakeover` passes on both backends.
6. **No errors inside transactions by design.** Starting a run uses
   `INSERT ... ON CONFLICT DO NOTHING`, and the workflow task uses the same, instead of
   catching unique violations. In Postgres an error poisons the rest of the
   transaction.
7. **Wiring.**
   * `tenacity server|verify -postgres DSN` (default `$TENACITY_POSTGRES`) and
     `-pg-namespace`.
   * `bench` and `chaos` take `-postgres` and pass it to their server children in the
     environment. The connection string is never logged, put on a command line, or
     written to a report.
   * `scripts/pg-dev.sh` starts a local Postgres 17 container (127.0.0.1 only, trust
     auth).
   * The store tests and the whole integration suite run on Postgres with
     `TENACITY_TEST_POSTGRES` (and `TENACITY_TEST_BACKEND=postgres` for the
     integration suite).

## Consequences
* Measured in EVIDENCE E29.
* **New failure mode: commit outcome unknown.** If the connection drops during
  `COMMIT`, the transaction may or may not have committed. The caller gets an error
  either way. The API operations it affects are already retried by clients and are
  safe under retry:
  * completions and heartbeats carry lease tokens;
  * a retried start returns "already started".

  SQLite in-process never had this case.
* **Cluster mode stays SQLite-only for now.** `Acquire`, `Ownership` and fencing are
  implemented and tested on Postgres; wiring `internal/cluster` to them is deferred.
* **Concurrency inside a shard is deferred.** It needs SERIALIZABLE transactions with
  retry, and every service transaction closure would have to be safe to re-run (some
  build results in captured variables). More shards is the supported way to scale.
* The dev setup is Docker Desktop on Windows: Postgres runs in a Linux VM, and its
  fsyncs go to a virtual disk. Its durability and latency are that VM's, not those of a
  dedicated database host.
