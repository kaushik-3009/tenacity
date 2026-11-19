# How does the Raft consensus algorithm handle leader failure?

# How Raft Handles Leader Failure

Raft handles leader failure through timeout-based detection, leader election, and safeguards that preserve consistency.

## Detecting Failure

Each server is a leader, follower, or candidate. The leader sends periodic heartbeats that reset followers' election timeouts (typically 150–300 ms). If a follower receives no heartbeat before its timeout expires, it assumes the leader has failed or disconnected and initiates an election [Raft (algorithm)].

## Leader Election

The election process has three steps:
1. **Become Candidate:** The follower increments the current term, votes for itself, becomes a candidate, and sends vote requests to all other servers.
2. **Win Majority:** A candidate receiving votes from a majority becomes the new leader and begins sending heartbeats.
3. **Resolve Split Votes:** If votes split with no majority winner, the election fails and a new term/election begins. Randomized timeouts stagger the timeouts, preventing split votes and ensuring a new leader is elected [Raft (algorithm)].

## Preventing Disruption by Former Leaders

Raft uses monotonically increasing **terms** as a logical clock, included in every `RequestVote` and `AppendEntries` RPC:
- **Rejecting stale requests:** Servers reject RPCs carrying an older term, so a partitioned former leader's `AppendEntries` are rejected, preventing log overwrites.
- **Stepping down:** A node receiving a higher-term RPC updates its term and reverts to follower, forcing a rejoined former leader to step down.
- **Election safety:** `RequestVote` only grants votes when the term is current and the candidate's log is up-to-date [Raft (algorithm)].

## Preserving Committed Entries

Committed entries survive leader changes through three mechanisms:
- **Log replication:** The single elected leader alone manages and drives log replication to followers.
- **Commit index:** An entry is committed once replicated on a majority; since any future leader needed a majority vote and votes require an up-to-date log, every committed entry is present in the new leader's log, forcing followers to converge.
- **Election restriction:** Voters reject candidates whose logs are less up-to-date than their own, so a candidate missing committed entries cannot win [Raft (algorithm)].

All findings are consistent and directly address the question; no gaps or conflicts were identified.

## Findings

### How does Raft detect leader failure through randomized election timeouts and missing heartbeats, and what steps make up the leader election process that selects a new leader?
In Raft, servers are either leaders, followers, or candidates. The leader sends periodic heartbeats, which reset followers' election timeouts (typically 150–300 ms). If a follower receives no heartbeat before its timeout expires, it assumes the leader has failed or disconnected and initiates an election. [Raft (algorithm)]

The leader election process consists of:
1. **Become Candidate:** The follower increments the current term, votes for itself, changes status to candidate, and sends vote requests to all other servers. [Raft (algorithm)]
2. **Win Majority:** A candidate receiving votes from a majority of servers becomes the new leader and starts sending heartbeats. [Raft (algorithm)]
3. **Resolve Split Votes:** If votes split without a majority winner, the election fails and a new term and election begin. Randomized election timeouts ensure staggered timeouts, preventing split votes and ensuring a new leader is elected. [Raft (algorithm)]

Sources: Raft (consensus algorithm); Raft (algorithm)

### How does Raft use terms and RequestVote/AppendEntries RPCs to prevent stale or partitioned former leaders from disrupting the cluster after an election?
Raft uses monotonically increasing **terms** as a logical clock to prevent stale leaders from disrupting the cluster. Every `RequestVote` and `AppendEntries` RPC includes the sender's current term.

*   **Rejecting Stale Leaders:** If a server receives an RPC with an older term than its own, it rejects the request. Thus, when a partitioned former leader sends `AppendEntries` to the active cluster, followers reject its outdated term, preventing log overwrites.
*   **Stepping Down:** Conversely, if a node receives an RPC with a higher term, it updates its term and reverts to a follower, forcing a rejoined former leader to step down.
*   **Elections:** `RequestVote` ensures safety by only granting votes when the request's term is current and the candidate's log is up-to-date. [Raft (algorithm)]

Sources: Raft (algorithm); Raft (computer science)

### How does Raft guarantee committed entries are preserved across leader changes, including log replication, the commit index, and restrictions on which candidates can win an election?
Raft keeps committed entries durable across leader changes through three interacting mechanisms [Raft (algorithm)]:

**Log replication.** The cluster has exactly one elected leader, fully responsible for managing log replication: it places new entries and drives data flow to followers without consulting them, and continues until it fails or disconnects [Raft (algorithm)].

**Commit index.** An entry is committed only once it is replicated on a majority of servers; the leader then advances its commit index and applies the entry. Because any future leader must have been voted for by a majority, and votes require an up-to-date log, every committed entry is present in the new leader's log, which then forces followers to converge to it.

**Election restriction.** When the election timeout expires, a server becomes a candidate, increments the term counter, and votes for itself [Raft (algorithm)]. A candidate cannot win without a majority, and voters reject candidates whose logs are less up-to-date than their own — so a candidate missing committed entries cannot become leader.

Sources: Raft (algorithm)
