# How does the Raft consensus algorithm handle leader failure?

# How Raft Handles Leader Failure

## Detecting the failure

Raft detects a leader failure through the absence of periodic heartbeats. A leader regularly sends heartbeats to all followers to maintain authority and reset their timers. Each follower maintains an election timeout (typically 150–300 ms) that resets on receiving a heartbeat. If the leader crashes or disconnects, followers stop receiving heartbeats, their timers expire without being reset, and they assume no active leader exists [Raft (algorithm)].

## Triggering a new election

Once a follower times out, it transitions to candidate, increments the cluster's term counter, votes for itself, and sends RequestVote RPCs to solicit votes from other servers. The election rules are [Raft (algorithm)]:

- Voters grant a vote if the candidate's log is at least as up-to-date as their own and they have not already voted in that term.
- A candidate wins on receiving votes from a majority of the cluster.
- If no candidate wins a majority (e.g., a split vote), the election fails and a new term begins with another election.
- A newly elected leader immediately sends heartbeats to establish authority.

Terms are monotonically increasing logical periods; each begins with an election, and the winner serves for that term [Raft (algorithm)].

## Ensuring safety and log consistency during recovery

Raft preserves safety through leader-based replication and a Log Matching rule: if two logs contain an entry with the same index and term, all preceding entries are identical, and a leader only sends entries at least as current as its own. Because voters reject candidates whose logs are less up-to-date, a new leader always holds every committed entry. The new leader then overwrites follower logs with its own and only commits entries replicated to a majority, preserving committed state across recovery [Raft (algorithm)].

---

Note: The findings cover detection, election, and safety/log consistency but do not address other potential aspects of leader failure (e.g., handling multiple simultaneous failures or rejoining of a failed leader). No conflicts were found among the findings.

## Findings

### How does the Raft consensus algorithm detect a leader failure and trigger a new leader election?
Raft detects a leader failure through the absence of periodic heartbeats. An elected leader regularly sends heartbeat messages to all followers to maintain authority and reset their timers. Each follower maintains an election timeout (typically 150–300 ms) that resets whenever it receives a heartbeat.

If a leader crashes or disconnects, followers stop receiving heartbeats and their election timers expire without being reset. Upon timing out, a follower assumes there is no active leader, transitions its status to candidate, increments the cluster's term counter, votes for itself, and solicits votes from other servers to begin a new leader election.

[Raft (algorithm)]

Sources: Raft (algorithm)

### What are the leader election rules and term changes in Raft when a leader fails?
When a leader fails, followers stop receiving heartbeats. After their randomized election timeout (typically 150–300 ms), they become candidates and start an election.

The rules are:
- The candidate increments its term counter, votes for itself, and sends RequestVote RPCs to the other nodes.
- A voter grants its vote if the candidate’s log is at least as up-to-date as its own and it has not voted in that term.
- A candidate wins upon receiving votes from a majority of the cluster.
- If no candidate wins a majority (for example, a split vote), the election fails and a new term begins with another election.
- A newly elected leader immediately sends heartbeats to establish authority.

Terms are monotonically increasing logical periods; each begins with an election, and the winner serves for that term. [Raft (algorithm)]

Sources: Raft (algorithm)

### How does Raft ensure safety and log consistency during recovery after a leader failure?
Raft preserves safety through leader-based replication plus a **Log Matching** rule: if two logs contain an entry with the same index and term, all preceding entries are identical, and a leader only sends entries at least as current as its own. When the old leader fails, followers time out and start an election, incrementing the **term** counter and voting for themselves; a candidate wins only with a majority. Voters reject candidates whose logs are less up-to-date (higher last term/index), so a new leader always holds every committed entry. The new leader then overwrites follower logs with its own and only commits entries replicated to a majority, preserving committed state across recovery. [Raft (algorithm)]

Sources: Raft (algorithm)
