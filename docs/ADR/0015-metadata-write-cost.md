# ADR-0015: One Raft entry per ownership round; commit index saved lazily

Status: Accepted (2026-11-18)

## Context
An idle 3-node cluster used 0.23 cores at the default timings and 2.75 cores at the chaos
harness timings (EVIDENCE E19). Two things made metadata writes expensive:
* Each ownership round (ADR-0014) made 1 + (other nodes) + shards KV ops: a heartbeat put
  and one read per peer heartbeat and per shard record. Reads go through the Raft log
  (ADR-0012), so each was a log entry: a synced append on every node.
* `meta.Storage` synced the hard state every time the commit index moved, on every node,
  in a transaction of its own. That doubled the synced writes per entry.

## Decision
1. **Batch reads into the write.** `kv.Op` gains `Also []string`: keys read in the same
   step, after the op executes, returned in `Result.Values`. The controller's round is one
   op: put the heartbeat and read every peer heartbeat and shard record. Claims stay
   separate CAS ops, so a round that changes nothing is exactly one log entry.
2. **Save the commit index lazily.** A hard-state change that only moves the commit
   index is kept in memory and written in the next log-append transaction, or on
   `Close`. A change of term or vote is still synced before `SetHardState` returns.

## Why this is safe
* `Also` reads are part of one log entry, applied atomically, so they see one consistent
  state at that entry's position. That is a single linearization point, a stronger
  guarantee than the separate reads it replaces. Session dedup returns the cached
  `Values` on a retry, like any other result.
* In Raft, `commitIndex` is volatile state (Figure 2). Only term, vote and the log must be
  durable before a node answers. A node that restarts with an older durable commit replays
  fewer entries at once and learns the rest from the leader's next append or heartbeat. A
  single-node group re-elects itself and commits its no-op, which commits everything
  before it. `TestCrashLosingLazyCommitRecovers` covers this path.

## Consequences
* The kvsim linearizability model checks `Key` only. No kvsim workload sets `Also`, so the
  multi-key read is covered by unit tests and the cluster runs, not by the checker.
* raftsim uses in-memory storage, so it does not exercise the lazy write.
* After a crash, the state machine can lag until the first message from the leader. For
  the ownership controller that means one slower round, not wrong answers, because every
  read goes through the log.
* Metadata log growth drops to 1 entry per node per round (2/s per node at the defaults).
  Compaction is still needed for long-lived clusters (deferred).
