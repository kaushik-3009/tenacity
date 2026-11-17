# ADR-0007: Sharding — one store per shard, routing by hash(workflow_id), fixed shard count

Status: Accepted (2026-11-17)

## Context
M3 needs horizontal partitioning: write throughput beyond one SQLite writer, and (M4) a unit of
ownership that can move between nodes. The design choices are what a shard *is*, how work is
routed to it, and whether anything ever spans shards.

## Decision
1. **A shard is a complete, independent Store**: its own SQLite file holding runs, history,
   tasks and timers for the workflows routed to it. `server.New(shards []store.Store, ...)`.
2. **Routing**: `shard = FNV-1a-32(workflow_id) mod N`. Every operation of a workflow
   (start, append, tasks, timers, signals) touches exactly one shard, so there are **no
   cross-shard transactions**.
3. **N is fixed when the data directory is created** (`cluster.json`; invariant I10).
   Reopening with a different N fails loudly. `tenacity verify` checks every run is stored
   in the shard its ID hashes to.
4. **Task IDs on the wire are global**: `local_rowid << 10 | shard` (≤ 1024 shards).
   Workers treat them as opaque; completions route by the low bits; an ID naming a shard
   outside the cluster is rejected, not misrouted.
5. Fan-out only where unavoidable: list (merge by created_at), the lease reaper, the repair
   scanner, and the per-shard timer loops.

## Rationale (defend these)
* **Store per shard, not a `shard_id` column in one DB.** With one SQLite file, shards
  would share one writer, so sharding would buy nothing but bookkeeping. Separate files
  give N independent writers and N WAL streams, and make a shard a self-contained unit to
  snapshot, move or replicate in M4. This is the same reason Temporal's history shards each
  own a slice of rows with a range lock, and CockroachDB/TiKV split into ranges/regions.
* **Hash routing, not range routing.** Workflow IDs have no useful order and access is
  point lookups by ID, so hashing gives even spread without a range directory. The cost:
  no cheap "list workflows by prefix", and resharding moves data.
* **Fixed N (Temporal's `numHistoryShards` model) instead of consistent hashing.**
  Changing N would remap almost every key. Instead, N is chosen large up front (shards are
  cheap: one file each) and *ownership* of shards moves between nodes in M4. Rebalancing
  then means moving whole shards, not rehashing keys.
* **No cross-shard transactions** keeps the consistency story simple: per-run
  serializability inside one store. Features that would need cross-shard atomicity (child
  workflows, workflow-to-workflow signals) must be built as asynchronous, idempotent
  messages between shards (a transfer queue), as Temporal does.

## Consequences
* Each shard has exactly **one** SQLite connection. Any O(n) query on a shard (COUNT(*),
  a full task scan) blocks every other operation on that shard for its duration. This was
  measured the hard way: a benchmark's `COUNT(*)` over 1M timers starved the timer loop
  (EVIDENCE E10). Rule: shard-hot paths use indexed, bounded queries only. The repair
  scanner (`ListTasks(Unleased)`) is O(pending tasks) and is a known limitation at large
  backlogs (paged scan with a watermark is the fix).
* Inside a transaction, code must use the `Tx` only; calling the store's non-transactional
  methods would deadlock the single connection. (Caught in review while adding signals;
  `Tx.GetLatestRun` exists for that reason.)
* Global task IDs encode placement, so moving a shard to another node (M4) keeps IDs valid.
