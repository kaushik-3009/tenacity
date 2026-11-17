# ADR-0011: Cluster metadata on a self-written Raft, verified by deterministic simulation

Status: Accepted (2026-11-17)

## Context
M4 needs a place to keep cluster metadata (shard ownership, membership, fencing epochs) that
survives node failures and never disagrees with itself. The spec rules out wrapping an
existing engine, and requires the consensus layer to be tested by deterministic simulation:
seeded scheduler, simulated network and clock, reproducible failures.

## Decision
1. **Raft as a pure state machine** (`internal/raft`), in the style of etcd/raft:
   `Step(msg)`, `Tick()`, `Propose(data)`, `Ready() -> {Messages, Committed}`. The node does
   no I/O, owns no goroutines, and reads no clock; the caller owns time, the network and
   storage. Randomness (election timeouts) comes from an injected `*rand.Rand`.
   The same code runs under the simulator and, later, under a real transport.
2. **Storage interface** (`HardState{Term, Vote, Commit}` + log). The node persists term and
   vote *before* sending any message that depends on them (a vote reply, a campaign).
   `MemoryStorage` survives a simulated crash: the sim drops the `Node` and rebuilds it from
   the same storage.
3. **Safety rules implemented as in the Raft paper (Figure 2), with the known pitfalls
   closed explicitly**:
   * leaders commit only entries from their own term by counting replicas (Figure 8); a
     no-op entry is appended on election so earlier entries can commit;
   * followers advance commit only to `min(leaderCommit, index of last new entry)`, not to
     the end of their possibly stale log;
   * a follower truncates only at the first conflicting entry, never on a matching prefix
     (reordered or duplicated appends must not erase acknowledged entries);
   * votes require the candidate's log to be at least as up to date (last term, then index);
   * CheckQuorum: a leader that hears from no majority for an election timeout steps down.
4. **Deterministic simulator** (`internal/raftsim`): one seeded PCG drives everything —
   message delay, drop, duplication and reordering; partitions and heals; crashes and
   restarts with storage kept; leader-targeted crashes; per-node clock skew (nodes tick at
   different rates). The run produces a trace hash; the same seed gives the same hash
   (`TestSimIsDeterministic`), so every failure replays exactly with `-seed N -v`.
5. **Checked properties**, after every step: Election Safety (≤1 leader per term), Leader
   Append-Only, Log Matching, Leader Completeness, State Machine Safety (no two nodes apply
   different entries at an index). After the fault phase the network heals for a bounded
   number of steps and the sim checks **liveness**: a leader is elected and a fresh proposal
   commits on every node. Panics inside a node are recorded as violations, not crashes of
   the runner.
6. **Swarm testing**: `SwarmConfig(seed)` draws a different fault profile per seed (cluster
   size, drop/dup rates, crash and partition rates, skew, proposal rate, batch size). A
   single "reasonable" profile hides bugs that only appear under, e.g., zero drops plus
   heavy leader crashes.

## Why
* A pure state machine makes the simulator trivial to write and the system deterministic
  without patching the runtime (no real goroutines, timers or sockets to schedule).
* Raft over Paxos/VR: the best-documented algorithm with an explicit list of invariants to
  check, which is what the simulator needs.
* Self-written rather than embedding etcd/raft: required by the project, and the simulator
  plus mutation testing (below) is how the code earns trust instead.

## Evidence that the simulator finds real bugs
* **Found a real liveness bug (seed 74, `DefaultConfig`)**: a node with a stale log and a
  fast clock kept sending higher-term vote requests; every up-to-date follower that
  rejected the vote still reset its election timer, so nobody else ever campaigned and no
  leader was elected after healing. Fix: on a higher-term `MsgVote` the node adopts the term
  but does **not** reset its election timer unless it grants the vote (Figure 2: "if
  election timeout elapses without ... granting vote to candidate"). Regression test:
  `TestRegressionSeed74NoElectionLivelock` fails before the fix and passes after.
* **Mutation testing** (`scripts/mutate-raft.sh`): five known Raft bugs are planted one at a
  time and the simulator must report a violation. With 1,000 swarm seeds per bug, all 5 are caught
  (detection rate per seed: 0.4% to 90%; see EVIDENCE.md E13).
* **A false positive in the checker** (E17): Leader Completeness was checked against all
  committed entries, but it only covers entries committed in earlier terms; a stale-term
  leader elected on a delayed vote reply tripped it once in 10,000 ownership seeds. Fixed
  and the mutation suite re-run with identical detection.
  A first round with one fixed fault profile caught only 1 of 5; that result is what led
  to swarm configs, leader-targeted crashes and panic capture.

## Limitations
* No PreVote: an isolated node inflates its term and forces an election on rejoin
  (correct, but a disruption). No log compaction or snapshots: the log grows without
  bound, fine for metadata at this scale. No membership change: the peer set is fixed.
* The simulator checks the Raft layer; the metadata state machine on top (shard ownership,
  epochs) needs its own invariants and a linearizability check of client operations.
* Simulated time is ticks, not wall clock; real-network latency and fsync costs are not
  modelled, so no performance claims come from the simulator.
