# How does the Raft consensus algorithm handle leader failure?

Raft handles leader failure by detecting the loss of heartbeats and electing a replacement while preserving committed logs.

**Detection:** The leader sends periodic heartbeat messages to followers. Each follower resets an election timeout—typically 150–300 ms—when it receives a heartbeat. If no communication or heartbeat arrives before the timeout expires, the follower assumes the leader has failed or is disconnected [Raft (algorithm)].

**New leader election:** The timed-out follower becomes a candidate, increments the term, votes for itself, and sends RequestVote RPCs. Followers grant votes if the candidate’s log is at least as up-to-date as their own and they have not already voted in that term. A candidate receiving votes from a majority becomes the new leader. If the election fails, such as from a split vote, another timeout occurs and a new election starts with a new term [Raft (algorithm)].

**Log consistency:** The vote restriction ensures only candidates with sufficiently up-to-date logs can win, protecting committed entries through the Leader Completeness property. After election, the new leader reconciles logs by making followers match its own log and overwriting conflicting uncommitted entries [Raft (algorithm)].

No missing or conflicting findings were provided.

## Findings

### How does the Raft consensus algorithm detect leader failure?
The Raft consensus algorithm detects leader failure using periodic **heartbeat** messages and **election timeouts** [Raft (algorithm)].

Within a Raft cluster, the elected leader is responsible for regularly sending heartbeat messages to its followers to inform them of its existence. Each follower maintains an election timeout (typically between 150 and 300 milliseconds) that is reset whenever it receives a heartbeat from the leader [Raft (algorithm)]. 

If a follower does not receive any communication or heartbeat from the leader within this election timeout period, it assumes there is no longer an acting leader (due to failure or disconnection). To recover, the follower changes its status to a candidate, increments the cluster's term counter, and starts a leader election [Raft (algorithm)].

Sources: Raft (algorithm)

### How does Raft elect a new leader after a leader fails?
In Raft, leaders maintain authority by periodically sending heartbeats to followers. If a leader fails, followers stop receiving these messages, and their election timeouts (typically 150–300 ms) expire. 

Upon timeout, a follower starts a new election by incrementing the current term counter, changing its status to candidate, voting for itself, and sending RequestVote RPCs to all other servers [Raft (algorithm)]. Followers grant their vote if the candidate's log is at least as up-to-date as their own and no vote has been cast in the current term. 

A candidate that collects votes from a majority of the cluster immediately becomes the new leader for that term. If the election fails (for example, due to a split vote), the timeout expires again, a new term begins, and another election is initiated [Raft (algorithm)].

Sources: Raft (algorithm)

### How does Raft preserve log consistency during leader election after a failure?
Raft preserves log consistency through an election restriction combined with log repair. When a follower times out, it becomes a candidate, increments its term, and votes for itself, then requests votes from others. Crucially, a voter grants its vote only if the candidate's log is at least as up-to-date as its own (comparing the last log entry's term and index). This ensures that only servers holding all committed entries can win, so committed entries are never lost—this is the Election Safety / Leader Completeness property.

Once elected, the new leader reconciles logs by forcing followers to match its own, overwriting any conflicting uncommitted entries on followers [Raft (algorithm)].

Sources: Raft (algorithm)
