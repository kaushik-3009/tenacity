# ADR-0016: Minimal Raft snapshots and log compaction

Status: Accepted (2026-11-18)

## Context
The M4 spec asks for "snapshots minimal". Without them, the metadata Raft log grows
forever. Since ADR-0015 it grows by one entry per node per ownership round (about 2/s per
node at the defaults). A restarted node also has to replay the whole log, and a follower
that falls behind can only catch up entry by entry.

## Decision
Snapshots follow the etcd/raft design and stay as small as possible:
1. **Storage.** `raft.Storage` holds the latest `Snapshot{Index, Term, Data}` and the log
   after it, with `FirstIndex() = Snapshot.Index + 1`. `Term(Snapshot.Index)` stays
   readable, so the consistency check works at the boundary. Two new writes:
   * `Compact(snap)`: the application compacted;
   * `InstallSnapshot(snap)`: the leader's snapshot replaces the whole log.

   In `meta.Storage`, each is one SQLite transaction that writes the snapshot row and
   deletes the log rows it covers.
2. **The application decides when to compact.** `Node.Compact(index, data)` accepts only
   an index already returned by `Ready`. `data` is the state machine's state after that
   index (for the KV: data, client sessions and counters). `meta.Node` compacts every
   `SnapshotEvery` applied entries (default 1,000). The snapshot index is the applied
   index, so no log tail is kept: a follower even slightly behind at compaction time gets
   the snapshot. That is cheap while the metadata state is a few dozen keys.
3. **Leader → follower.** If a follower's `next` index is compacted, the leader sends
   `MsgSnap` with its snapshot and optimistically moves `next` past it. If the snapshot is
   lost, the follower rejects the next append and `next` falls back, so the snapshot is
   sent again. Transfer is one message, not chunked.
4. **Follower:**
   * a snapshot at or below its commit index is ignored (duplicate or delayed);
   * if its log already has the snapshot's last entry with the same term, it just
     commits up to there;
   * otherwise it installs the snapshot, and `Ready.Snapshot` hands it to the state
     machine before any later committed entries.

   Either way it answers with `MsgAppResp{Index: commit}`.
5. **Appends below the commit index.** A follower now answers any append whose
   `PrevIndex` is below its commit index with `MsgAppResp{Index: commit}`, as etcd does.
   That part of the log is committed, so it already matches the leader's, and it may be
   compacted locally. This also changes behaviour without snapshots: a delayed old append
   is answered with the commit index instead of being re-checked entry by entry.
6. **Bounded reply-driven appends (found while testing this ADR).** A leader used to
   answer every `MsgAppResp` with another append. With duplicated messages, these reply
   chains multiplied without bound. On the pre-snapshot code, 3 of 10,000 swarm seeds
   built up more than 200,000 messages in flight. Nothing flagged it before (E15 passed),
   but with snapshot data in the messages, one run ran out of memory.
   * Now a reply that advances `match` still triggers one append; there is at most one
     per index advance, so it cannot amplify.
   * A stale, duplicated or rejecting reply triggers one only while the follower's
     per-tick budget lasts (8).
   * Heartbeats and proposals are not limited, so progress never waits on the budget.
   * Two stricter designs failed liveness in the simulator: sending only on progress, and
     pipelining in probe/replicate modes without a window. They are recorded in E20.
   * raftsim now reports more than 200,000 messages in flight as a `MessageStorm`
     violation instead of running out of memory.
7. **Restart.** `NewNode` returns the stored snapshot in the first `Ready`, then the
   entries after it. The commit index is at least the snapshot index, because the commit
   index is saved lazily (ADR-0015).

## How it is checked
* **raftsim:**
  * `DefaultConfig` compacts every 25 entries, and swarm seeds draw `SnapshotEvery` from
    {never, 2, 5, 20, 100}.
  * The simulator's own state machine is a running digest of applied entries, and
    snapshots carry it.
  * A new property, *Snapshot Safety*: an installed snapshot must carry the digest every
    node had at that index, end on the committed entry's term, and never move a node
    backwards.
  * Log Matching and Leader Completeness skip compacted prefixes; snapshots are checked
    instead.
* **kvsim and ownsim:** the KV state, client sessions included, travels in snapshots, so
  the linearizability and exactly-once checks run across compaction.
* **Unit tests:** catch-up over HTTP between real nodes, restart from a snapshot, and
  SQLite persistence.
* **Mutation testing:** `scripts/mutate-raft.sh` gains four snapshot bugs (EVIDENCE E20).

## Consequences / limitations
* Snapshots are sent whole and decoded in memory. That is fine for metadata of a few KB,
  not for large state.
* No trailing log is kept after compaction, so a briefly lagging follower gets a snapshot
  instead of a few entries. That is acceptable at this state size.
* Client sessions are never expired, so each node process (each restart) adds one session
  to the snapshot forever. That is fine for a handful of nodes; session expiry is
  deferred.
* No membership changes, so a snapshot carries no configuration.
