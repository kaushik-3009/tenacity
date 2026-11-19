# How does the Raft consensus algorithm handle leader failure?

Raft handles leader failure by using timeouts and leader election. The leader is responsible for log replication and sends periodic heartbeats. Followers expect these heartbeats within an election timeout, typically 150–300 ms. If a follower stops receiving heartbeats, it assumes the leader has failed or disconnected, becomes a candidate, increments the term, votes for itself, and starts an election [Raft (algorithm)].

A candidate becomes leader after receiving votes from a majority of the cluster. The new leader then sends heartbeats to reset followers’ timers and manages log replication for that term. If an election fails, such as because of a split vote, Raft starts a new term and uses a randomized election timeout to retry [Raft (algorithm)].

For safety, Raft uses terms and majority voting: each term can have at most one leader, which prevents split-brain. The new leader continues until it also fails or disconnects, at which point the same failure-detection and election process can occur again [Raft (algorithm)].

Missing findings: the provided source was truncated before sections on voting restrictions and log matching, so details about how Raft prevents a new leader from overwriting committed entries are not available [Raft (algorithm)]. No conflicting findings were present.

## Findings

### What is the Raft consensus algorithm and what is the role of the leader?
**Raft** is a consensus algorithm designed as a more understandable alternative to Paxos. It distributes a state machine across a cluster so all nodes agree on the same sequence of state transitions, providing crash fault tolerance (base form is not Byzantine fault tolerant) [Raft (algorithm)].

**Role of the leader:** Raft achieves consensus through an elected leader. Each server is a leader, a follower, or (during elections) a candidate [Raft (algorithm)].

- The **leader** is fully responsible for log replication to followers and manages data flow without consulting them.
- It sends periodic **heartbeats**; if followers stop receiving them within an election timeout, they become candidates and start an election [Raft (algorithm)].

Sources: Raft (disambiguation); Raft (algorithm)

### How does Raft detect and respond to a leader failure through election timeouts?
In Raft, each follower expects regular **heartbeat** messages from the leader (typically within an **election timeout** of 150–300 ms) [Raft (algorithm)]. If a follower receives no communication before this timeout expires, it assumes the leader has failed or disconnected, transitions its status to **candidate**, increments the cluster's **term** counter, votes for itself, and initiates a **leader election** [Raft (algorithm)]. If a candidate receives votes from a majority of the cluster, it becomes the new leader and begins sending heartbeats to reset followers' timers; if the election fails (e.g., due to a split vote), a new term and randomized election timeout begin [Raft (algorithm)].

Sources: Raft (algorithm)

### How does Raft ensure safety when a new leader is elected after a leader failure?
Based on the page I could read [Raft (algorithm)], Raft handles a new election by starting a new term. Each term begins with a leader election, and only one leader can be elected per term. When a leader fails, followers stop receiving heartbeats; on their election timeout they become candidates, increment the term counter, vote for themselves, and solicit votes. A candidate wins once it receives votes from a majority of the cluster, guaranteeing at most one leader per term and thus preventing split-brain. The new leader then manages log replication for that term until it too fails or disconnects [Raft (algorithm)].

Note: the page text was truncated before the sections on voting restrictions and log matching, which are the specific rules preventing a leader from overwriting committed entries. My answer draws on the majority-vote and single-leader-per-term mechanism that was visible.

Sources: Raft (algorithm)
