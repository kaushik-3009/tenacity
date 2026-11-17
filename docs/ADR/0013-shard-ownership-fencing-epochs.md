# ADR-0013: Shard ownership by CAS in the metadata KV, fenced by epochs in shard storage

Status: Accepted (2026-11-17)

## Context
With more than one server node, exactly one node may serve a shard at a time: it leases
tasks, appends history and fires timers. Nodes pause (GC, swap), get partitioned, or are
wrongly suspected dead, so "only one node *believes* it owns the shard" cannot be
guaranteed. A deposed owner will sometimes still try to write. The design must make
those writes fail rather than interleave with the new owner's.

## Decision
1. **Ownership records in the Raft KV** (ADR-0012): `shard/<n>` = `<owner>@<epoch>`.
   A node claims a shard with `CAS(shard/n, <value it read>, <itself>@<epoch+1>)`. CAS on
   a linearizable store means each epoch of a shard is won by exactly one node.
2. **Fencing in shard storage** (Temporal's "range ID" idea): each shard database has a
   one-row `shard_meta(epoch, owner)`. The new owner calls `Acquire(owner, epoch)`, which
   succeeds only if the epoch is higher than the stored one (or equal with the same owner,
   for a restart). After that, **every write transaction re-reads the stored epoch inside
   the same `BEGIN IMMEDIATE` transaction** and fails with `ErrFenced` if it moved. The
   check and the writes are atomic, so a deposed owner's transaction either commits
   before the new owner's `Acquire` or not at all.
3. **Safety does not depend on failure detection.** When to take over a shard
   (heartbeats, timeouts) only affects availability. The simulator uses an adversarial
   detector that steals shards from live owners at random.
4. Single-node mode keeps working unchanged: a handle that never called `Acquire` is
   unfenced (epoch 0) and pays no extra query.

## Why
* Leases alone need bounded clock drift and bounded pauses; a GC pause longer than the
  lease breaks them. Fencing at the storage makes the stale writer harmless no matter
  how long it was paused.
* Storage-side fencing needs storage that both nodes can reach: here, shard SQLite files
  on shared storage (or one machine). With per-node disks, the new owner would need the
  data first (replication or snapshot shipping), which is out of scope (limitations).
* One extra indexed point read per write transaction. Not yet benchmarked
  (limitations).

## Evidence
* Store: `TestDeposedOwnerIsFenced` and `TestFencingUnderConcurrentTakeover` (two
  handles on one file; the old owner writes in a loop while the new one acquires; no old
  write commits after the new owner's first). With the check removed, both tests fail
  (EVIDENCE E16).
* Protocol, simulated (`go run ./cmd/raftsim -own`): members on the Raft KV poll, claim
  and steal shards, pause with a write in flight that lands after the pause. Checks: no
  epoch won twice, no stale-epoch write accepted after a newer one, every accepted write
  comes from the epoch's winner, and convergence after healing. With fencing disabled, or
  with claims done as blind puts instead of CAS, the checks fail (E16).

## Limitations
* **Storage is modelled as shared and reliable** in the simulator (messages delayed, never
  lost). In the real store, both nodes open the same SQLite file, which is safe for
  processes on one machine (SQLite locking); SQLite on a network file system is not.
* Reads outside a transaction (e.g. `GetRunByWorkflowID`) are not fenced; a deposed
  owner can serve a stale read until it notices. Workflow-visible state is only changed
  through fenced transactions.
* The server does not use this yet: wiring `Acquire`/`ErrFenced` into multiple server
  nodes (stop serving a shard on `ErrFenced`, claim on startup and on failure) is the next
  slice.
* The cost of the per-transaction epoch check is not measured yet.
