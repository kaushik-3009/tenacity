# How does the Raft consensus algorithm handle leader failure?

# How Raft Handles Leader Failure

Raft handles leader failure through a combination of timeouts, leader election, and log-consistency safeguards.

**Detecting the failure.** Each follower expects periodic heartbeats from the leader and resets a randomized election timeout (typically 150–300 ms) whenever one arrives. When the leader fails, these heartbeats stop. Once a follower's election timeout expires without hearing from the leader, it assumes the leader is gone [Raft (algorithm)].

**Electing a new leader.** The timed-out follower transitions to candidate status, increments the cluster's term counter, votes for itself, and sends RequestVote RPCs to the other nodes in parallel. A candidate wins only by securing votes from a majority of the cluster; because each server grants at most one vote per term, at most one leader per term is possible. The winner becomes leader for that term and immediately begins sending heartbeats to stop other elections and to resume log replication. If votes split and no majority emerges, the election fails, the term times out, and a new election begins with a higher term. Randomizing timeout intervals across servers minimizes such split-vote collisions [Raft (algorithm)].

**Preserving logs and committed entries.** Raft protects consistency through:
- **Strict log matching:** Followers reject AppendEntries RPCs unless their logs contain a matching entry at the same index and term, keeping logs identical.
- **Up-to-date voting restrictions:** Servers only grant votes to candidates whose logs are at least as up-to-date as their own (comparing the last log entry's term and length). This guarantees the new leader already holds all committed entries.
- **Commitment and convergence:** An entry is committed once replicated on a majority. The new leader safely commits all prior entries by replicating its complete log to bring lagging followers up to date [Raft (algorithm)].

**Summary.** Upon leader failure, stopped heartbeats trigger randomized election timeouts, followers become candidates and elect a new leader by majority vote, and voting restrictions plus log replication ensure no committed entry is lost.

The findings are consistent and complete for this question; no conflicts or missing information were identified.

## Findings

### What role do election timeouts play when a Raft leader fails?
In Raft, each follower expects periodic heartbeat messages from the leader and resets a randomized **election timeout** (typically 150–300 ms) whenever one arrives. If the leader fails, these heartbeats stop, and once a follower’s election timeout expires without receiving communication, it assumes the leader is gone. It then transitions to **candidate** status, increments the cluster's **term** counter, votes for itself, and requests votes from other nodes to initiate a **leader election**. Randomizing these timeouts across servers helps prevent split votes and ensures the cluster promptly recovers by electing a new leader to resume log replication [Raft (algorithm)].

Sources: Raft (algorithm)

### How does Raft elect a new leader after a leader failure?
When the leader fails, its heartbeats stop. Each follower times out (typically 150–300 ms) and, upon not receiving a heartbeat within its election timeout, assumes no leader exists, converts to candidate, increments the current term (starting a new election period), votes for itself, and sends RequestVote RPCs to the other nodes in parallel. A candidate wins only with votes from a majority of the cluster; each server grants at most one vote per term, so at most one leader per term is possible. The winner becomes leader for that term and begins sending heartbeats to stop other elections, taking over log replication. If votes split and no majority emerges, the election fails, the term times out again, and a new election starts with a higher term — collisions are minimized by randomized timeout intervals. [Raft (algorithm)]

Sources: Raft (algorithm)

### How does Raft preserve log consistency and committed entries when the leader fails?
Raft preserves log consistency and committed entries through strict replication and restricted leader elections:

1. **Strict Log Matching**: The leader replicates new entries to followers, who reject any `AppendEntries` RPCs if their logs do not contain a matching entry with the same index and term, keeping all logs identical.
2. **Up-to-Date Voting Restrictions**: When a leader fails, a follower times out waiting for heartbeats, increments the election term, and becomes a candidate. Servers only grant votes to candidates whose logs are at least as up-to-date as their own (comparing the term and length of the last log entry). This guarantees the newly elected leader already possesses all committed entries.
3. **Commitment & Convergence**: An entry is committed once replicated on a majority of servers. The new leader safely commits all prior entries by replicating its complete log to bring lagging followers up to date.

[Raft (algorithm)]

Sources: Raft (algorithm)
