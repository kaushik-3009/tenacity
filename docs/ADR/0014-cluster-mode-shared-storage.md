# ADR-0014: Cluster mode: N server nodes over shared shard files

Status: Accepted (2026-11-17)

## Context
ADR-0011 to ADR-0013 built a Raft metadata group, a linearizable KV on top of it, and
shard ownership with fencing epochs. M4 also needs real server processes that use them:
several nodes serve one data set, each shard served by one node at a time, and when a
node dies its shards move to the survivors without losing or duplicating work.

## Decision
1. **One process per node** (`tenacity server -node-id N -peers 1=host:port,...`). It
   runs three things on one HTTP listener:
   * the metadata Raft node (`internal/meta`): a durable SQLite log (`meta-<id>.db`), with
     `/raft/msg` for peer messages and `/meta/op` for KV operations, which are forwarded
     to the leader;
   * the ownership controller (`ownership.Controller`), described below;
   * the history/matching service (`internal/server`), gated per shard.
2. **The controller runs every `OwnershipInterval` (100–500 ms).** Each round it:
   * writes its heartbeat `node/<me>` = `<boot>.<count>`;
   * reads its peers' heartbeats; a peer is dead when its value has not changed for
     `DeadAfter`;
   * claims (CAS, ADR-0013) shards whose owner is dead or missing, up to a fair share of
     `ceil(shards/alive)`;
   * re-acquires shards whose record already names it (a restart keeps the same epoch).

   Any node can be wrong about liveness. Safety comes from the epochs, not from this
   detector.
3. **Gaining a shard:**
   * `store.Acquire(me, epoch)` sets the shard's fence;
   * `SetServing(true)` rebuilds that shard's dispatch index from the task table, and the
     node then serves its polls, reaper, scanner and timers.

   **Losing a shard** (the record moved, or a write returned `ErrFenced`): the node stops
   serving it at once. Requests for it then get `not_owner`.
4. **Request routing.** Any node accepts any request:
   * A request for a shard owned elsewhere is forwarded once to the owner (marked with a
     header so it cannot loop).
   * A shard with no live owner returns `503 unavailable`, which clients retry.
   * Polls are per node: a node only dispatches tasks of the shards it serves. So a
     worker given several URLs (`-server a,b,c`) runs one poller set per node
     (`worker.Group`), and each poller set's client fails over to the other nodes for
     completions and heartbeats.
   * Reads that scan every shard (`list`, `leases`) read the shared files directly.
5. **Storage is shared.** All nodes open the same shard files on one machine (or on a
   shared filesystem with working POSIX locks). `RequireFence` makes a node's handle
   refuse writes until it has acquired that shard, so a node cannot write a shard it
   never owned.

## Why
* Shared storage turns failover into an ownership change. No data moves, so failover
  costs only the failure-detection time plus one CAS and one `Acquire`. Replicating the
  shard data (per-node disks) is the bigger and separate problem. Temporal delegates it
  to Cassandra or SQL; we would need log shipping or Raft per shard. It is out of scope
  for M4.
* Forwarding keeps clients simple (any node works). The cost is one extra hop for
  requests that land on the wrong node.
* One poller set per node, rather than forwarding polls: a long poll forwarded to another
  node ties up two connections and hides which node holds the lease.

## Consequences / limitations
* **One machine, or a shared filesystem.** SQLite locking over NFS is unreliable. This
  is not a deployment across hosts.
* **No rebalancing.** A restarted node takes back only shards that are still recorded
  as its own. Shards that failed over to other nodes stay there until another failure.
  With 3 nodes and 4 shards, a node can end up serving nothing.
* **Reads are not fenced.** `describe`, `history` and `list` read the shared files
  directly, so they can be one in-flight transaction behind. Writes are always fenced.
* **Availability needs a metadata quorum.** With 3 nodes, two must be up to claim shards.
  Shards already held keep being served without quorum: a node stops serving a shard
  only when it sees a newer owner record or is fenced.
* The cost of the per-write epoch check is still not measured (M6).

## Evidence
* `TestClusterFailover` (`test/integration`): 3 in-process nodes, 4 shards. The test
  kills shard 0's owner; all 40 workflows complete, offline verification passes, and the
  dead node's shards end at a higher epoch.
* `cmd/chaos -cluster-nodes 3` kills real node processes (`TerminateProcess`) together
  with the usual worker kills. For each node kill it measures the time from the kill
  until every shard is served again. Results: EVIDENCE E18.
