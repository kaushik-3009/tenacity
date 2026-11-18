# How does the Raft consensus algorithm handle leader failure?

# Leader Failure in Raft

## Detection and election

A leader's authority rests on periodic heartbeat messages to followers [Raft (algorithm)]. Each follower runs a randomized election timeout, typically 150–300 ms, reset whenever a heartbeat arrives [Raft (algorithm)]. If the timeout expires with no leader communication, the follower assumes the leader has failed or disconnected, moves to candidate state, increments the cluster's term (logical clock), votes for itself, and sends RequestVote RPCs to peers [Raft (algorithm)].

## Winning the election

A candidate wins on receiving votes from a majority of the cluster, provided no peer has already voted in the same term; each term has at most one leader [Raft (algorithm)]. The winner sends heartbeats and resumes log replication to establish authority [Raft (algorithm)]. If votes split with no majority, a new term and election begin immediately [Raft (algorithm)].

## Log consistency after failover

Consistency is protected by an election restriction: a candidate may win only if its log is at least as up-to-date as the voters', so the new leader already holds every committed entry and no committed data is moved backward [Raft (algorithm)].

Divergent follower logs are then reconciled by the leader, the sole authority on entry placement, via AppendEntries. Each call carries the index and term of the preceding entry as a consistency check; a divergent follower rejects it, so the leader decrements that follower's nextIndex and retries, walking backward to the last matching entry [Raft (algorithm)]. The follower truncates its conflicting suffix, allowing the leader's remaining entries to be appended, and repeating this per follower converges the logs [Raft (algorithm)].

## Gaps and tensions

The findings cover only the timeout-driven path. They do not address: what happens if the old leader is merely slow or partitioned rather than crashed (no fencing or read-staleness rules are given); how commitIndex advances under the new leader; or how a crashed candidate is handled beyond timeout expiry. No outright conflicts appear — both timeout statements agree on 150–300 ms. One mild tension: the findings say a split vote triggers a new election "immediately," without reconciling this with the randomized timeouts that randomization exists to make split votes rare.

## Findings

### How does Raft detect a failed leader and trigger a leader election?
Raft detects a failed leader and triggers an election through the following process:

1. **Failure Detection via Heartbeats**: The elected leader is responsible for managing log replication across the cluster and continuously sends periodic **heartbeat** messages to all followers to maintain its authority [Raft (algorithm)].
2. **Election Timeout**: Each follower starts a randomized **election timeout** (typically between 150 and 300 ms) whenever the cluster initializes or a new leader is elected. Every time a follower receives a heartbeat from the current leader, this timeout is reset [Raft (algorithm)].
3. **Triggering the Election**: If a follower receives no communication from the leader before its election timeout expires, it assumes the leader has failed or disconnected, transitions its state to **candidate**, increments the cluster's **term** counter, votes for itself, and requests votes from other nodes to start a new leader election [Raft (algorithm)].

Sources: Raft (algorithm)

### How does Raft elect a new leader after a failure?
In Raft, followers expect regular heartbeat messages from the leader (within ~150–300 ms). If a follower receives no heartbeat before its randomized election timeout expires, it assumes the leader has failed. It then becomes a **candidate**, increments the current **term** (logical clock), votes for itself, and sends **RequestVote** RPCs to all peers. A candidate wins if it receives votes from a **majority** of the cluster, provided peers have not voted for another candidate in the same term. Each term has at most one leader. The winner becomes the new leader and resumes sending heartbeats and replicating logs to establish authority. If votes split (no majority), a new term and election start immediately. [Raft (algorithm)]

Sources: Raft (algorithm)

### How does Raft restore log consistency and replicate missing entries under a new leader?
Raft recovers consistency because elections are restricted: a candidate can win only if its log is at least as up-to-date as the voters', so any new leader already holds every committed entry — no committed data must be shipped backward [Raft (algorithm)].

From there the leader, sole authority on entry placement, drives reconciliation through AppendEntries. Each call carries the index and term of the preceding entry as a consistency check; a follower whose log diverges rejects it. The leader then decrements nextIndex for that follower and retries, walking backward until it finds the last matching point, and the follower truncates its conflicting suffix so the rest of the leader's log can be appended. Repeat this per follower and the cluster's logs converge [Raft (algorithm)].

Sources: Raft (consensus algorithm); Raft (algorithm)
