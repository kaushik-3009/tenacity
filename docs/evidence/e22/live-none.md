# How does the Raft consensus algorithm handle leader failure?

Raft handles leader failure through timeout-based detection and leader re-election. Followers receive periodic heartbeats from the leader and reset an election timeout, typically 150–300 ms, whenever a heartbeat arrives. If the timeout expires without a heartbeat, the follower detects leader failure, becomes a candidate, increments the current term, votes for itself, and sends RequestVote messages with log metadata to other servers [Raft (algorithm)].

A candidate becomes the new leader if it receives votes from a majority of servers in that term. The new leader immediately sends heartbeats to prevent other elections [Raft (algorithm)]. If no candidate gets a majority, such as in a split vote, the election fails and servers begin a new term and election after another timeout [Raft (algorithm)].

Raft preserves safety by using terms as a logical clock, allowing at most one leader per term. Servers encountering a higher term force older leaders back to follower status. Voters also reject candidates whose logs are less up-to-date than their own, comparing last-log term and then index, which ensures the elected leader already contains all committed entries [Raft (algorithm)].

The findings are sufficient to answer the question; no conflicts are present.

## Findings

### How does Raft detect a leader failure and begin a new election?
In Raft, the leader periodically sends **heartbeat messages** to all followers; each follower resets its election timeout (typically 150–300 ms) whenever one arrives. If a follower receives no heartbeat within that timeout, it **detects a leader failure** and starts an election by changing its state from follower to **candidate**. It then **increments the current term**, votes for itself, and sends **RequestVote** messages (with log metadata) to all other nodes. If it receives votes from a **majority** of the cluster, it becomes the new leader for that term. If no candidate gains a majority (e.g., a split vote), the election fails and a new term/election starts after a fresh timeout [Raft (algorithm)].

Sources: Raft (algorithm)

### What is the Raft leader election process, including terms, candidates, and votes?
Raft is a consensus algorithm that uses a strong leader approach to manage a replicated state machine across a cluster [Raft (algorithm)]. Each server exists in one of three states: follower, candidate, or leader [Raft (algorithm)]. The leader sends periodic heartbeat messages to followers; if a follower stops receiving heartbeats for an election timeout period, it assumes the leader has failed and starts an election [Raft (algorithm)].

**Terms:** Raft divides time into terms, numbered with consecutive integers. Each term begins with a leader election. Terms act as a logical clock to detect stale leaders and determine if a server needs to update its state [Raft (algorithm)].

**Candidates & Elections:** To start an election, a follower increments its current term, transitions to candidate, votes for itself, and sends RequestVote messages to other servers in parallel [Raft (algorithm)].

**Votes:** A candidate wins if it receives votes from a majority of servers in the cluster for that same term, becoming the new leader [Raft (algorithm)]. A server grants at most one vote per term. If a candidate receives votes from a majority, it becomes leader and immediately begins sending heartbeats to suppress new elections. If an election times out without a winner (e.g., due to split votes), the term ends without a leader, and servers start a new term with another election [Raft (algorithm)].

Sources: Raft (algorithm)

### How does Raft ensure safety and log consistency after a new leader is elected?
Raft ensures post-election safety and log consistency through several mechanisms:

Leader election restriction (election safety): A candidate can only win if a majority grants votes. Voters reject candidates whose logs are less up-to-date than their own (comparing last-log term, then index). This guarantees the elected leader already holds every committed entry—the Leader Completeness property.

Log replication as source of truth: The single elected leader fully manages log replication; followers accept entries to match the leader's log. The leader never overwrites or deletes entries in its own log, preserving committed data.

Term coordination: Each term has at most one leader. If a leader's term is stale (lower than a follower's), the follower forces it back to follower status on encountering a higher term, preventing an old leader from committing conflicting entries.

Commitment rule: Entries are committed only when replicated to a majority, so they survive into any future leader's log.

These together ensure the replicated state machines agree on the same ordered series of transitions [Raft (algorithm)].

Sources: Raft (algorithm)
