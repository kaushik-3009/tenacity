# ADR-0012: Metadata KV — every operation through the log, client sessions, own linearizability checker

Status: Accepted (2026-11-17)

## Context
Cluster metadata (which node owns which shard, fencing epochs) lives in a small
key-value store replicated by the Raft of ADR-0011. Two things must hold for the
ownership protocol built on it to be safe:

1. **Linearizability**: once a "claim shard 7, epoch 12" has been acknowledged, no reader
   may see an older owner. A stale read of ownership is exactly the bug fencing exists to
   prevent.
2. **Exactly-once under retries**: a controller that times out and retries a CAS must not
   have it executed twice (a second execution could fail the CAS it just won, or bump an
   epoch twice).

## Decision
1. **Every operation, reads included, is a log entry.** A node answers only after the entry
   commits and it has applied it. No leader-local reads, no lease reads, no ReadIndex yet.
2. **Client sessions** (Raft thesis, section 6.3): each client has a unique ID, numbers its
   requests 1, 2, 3, ... and has at most one outstanding. The replicated state machine
   stores, per client, the last sequence number applied and its result. A retried request
   that commits again returns the cached result and executes nothing; an older sequence
   number is answered `stale` and ignored by the client. Session state is part of the
   replicated state, so every replica deduplicates identically.
3. **Operations**: `get`, `put`, `append` (non-idempotent on purpose: a duplicate execution
   becomes visible in later reads) and `cas` (the primitive shard claims will use).
4. **Verification** (`internal/kvsim`): the KV runs on the deterministic Raft simulator
   with 2–6 clients that time out, retry at random nodes, follow "not leader" hints, and
   lose and receive delayed messages. The full client history is checked with
   `internal/linz`, a linearizability checker written for this project (Wing & Gong search
   with Lowe's memoization of (linearized set, state), partitioned per key, as Porcupine
   does). Liveness: after healing, every request issued during the fault phase must
   complete.
5. **Negative controls** stay in the code (`kv.Options.DisableDedup`,
   `kvsim.Config.LeaderLocalReads`), so anyone can re-run them and see the checks fail.

## Why
* Reads through the log are the simplest linearizable design and metadata traffic is tiny;
  ReadIndex or leader leases are optimisations that need a clock-drift assumption (leases)
  or an extra heartbeat round (ReadIndex). Not worth it yet.
* Writing the checker instead of importing Porcupine: about 200 lines, no dependency, and
  its own tests show it accepts linearizable histories and rejects corrupted ones.
  Porcupine remains a reasonable cross-check if a disagreement is ever suspected.

## Evidence
* EVIDENCE E14: 10,000 swarm seeds with no violations; the no-dedup control is caught on
  most seeds; the leader-local-read control on few (below).
* Seed 58 with leader-local reads shows the stale read the design prevents: an `append`
  returned at time 56, and a `get` issued at time 57 returned the value without it.

## Limitations
* **Stale reads are rarely caught.** A leader-local read is caught on about 0.5% of swarm
  seeds: it needs a read to reach a deposed or not-yet-caught-up leader just after a
  conflicting write completed elsewhere. The unit test pins known catching seeds; large
  seed counts matter for this class.
* Sessions never expire and the session table grows with the number of client IDs ever
  seen. Fine for a handful of controllers; real deployments need expiry (thesis 6.3) with
  care, because expiring a session reopens the duplicate window.
* A client that restarts must use a new client ID (or persist its sequence number).
* No snapshots: a restarted replica replays the whole log (see ADR-0011 limitations).
* Simulated clients only; there is no network transport for the KV yet.
