# How does the Raft consensus algorithm handle leader failure?

Raft handles leader failure in three phases: timeout-based detection, election of a successor, and log reconciliation.

Detection. The leader continuously sends small heartbeat RPCs to all followers. Each follower maintains a randomized election timeout, typically 150–300 ms, which it resets on every heartbeat received. When the leader fails or becomes disconnected, heartbeats stop; once a follower's timeout expires, it concludes no active leader exists, moves to the candidate state, increments the term number, votes for itself, and requests votes from the other nodes [Raft (algorithm)].

Election. Time is divided into terms, each beginning with an election and having at most one leader. A candidate becomes leader for its term if it collects votes from a majority of the cluster; the newly elected leader immediately sends heartbeats to assert authority and prevent further elections. If an election fails, as with a split vote, a new term begins and the process repeats [Raft (algorithm)].

Recovery. The new leader initializes each follower's nextIndex to its own lastLogIndex + 1 (matchIndex to 0); Raft's election restrictions guarantee it already holds every committed entry. It sends AppendEntries heartbeats, and when a follower's consistency check fails at prevLogIndex = nextIndex − 1, the leader decrements that follower's nextIndex and retries until a matching entry is found, overwriting conflicting follower entries. As entries replicate to a majority, the leader advances commitIndex, often first committing a no-op entry for its current term so earlier entries commit safely, and propagates the new commitIndex in subsequent AppendEntries RPCs [Raft (algorithm)].

Gaps and conflicts. The findings do not conflict. They omit several points: how long the cluster is unavailable before a new leader is elected; how requests in flight to the failed leader are handled or retried by clients; behavior when a majority of nodes is permanently lost; and the role of timeout randomization in reducing split votes. All findings trace to a single source, [Raft (algorithm)], so no corroborating or dissenting account is available.

## Findings

### How does Raft detect a leader failure through heartbeat timeouts?
In Raft, the leader maintains its authority by periodically sending small RPCs called **heartbeats** to all followers [Raft (algorithm)]. Each follower tracks a randomized **election timeout** (typically 150–300 ms) and resets this timer whenever it receives a heartbeat from the leader [Raft (algorithm)].

If a leader fails or disconnects, its heartbeats stop arriving. When a follower's election timeout expires without receiving a heartbeat, the follower detects that the leader is unresponsive, assumes no active leader exists, transitions its state to **candidate**, increments the cluster's term number, votes for itself, and initiates a leader election by requesting votes from other nodes [Raft (algorithm)].

Sources: Raft (algorithm)

### How does Raft conduct a leader election, including terms, candidates, and voting?
In Raft, time is divided into logical periods called **terms**, each starting with an election and having at most one leader [Raft (algorithm)]. Servers are normally **followers**, expecting regular heartbeats from the leader (typically within 150–300 ms). 

If a follower stops receiving communication from the leader during its **election timeout**, it assumes the leader has failed. To start an election, this server becomes a **candidate** by incrementing the current term counter, voting for itself, and sending vote requests to the other cluster nodes. 

A candidate wins and becomes the new **leader** if it receives votes from a **majority** of the servers in the cluster for that term. If an election fails (such as a split vote), a new term begins. The newly elected leader immediately sends heartbeats to maintain its authority and prevent new elections [Raft (algorithm)].

Sources: Raft (computer science)

### How does a newly elected Raft leader synchronize follower logs and continue committing entries?
A newly elected Raft leader synchronizes follower logs and commits entries as follows:

1. **Initialize Replication Indices:** The leader sets `nextIndex` for each follower to its own `lastLogIndex + 1` (with `matchIndex` initialized to 0). By Raft's election restrictions, the new leader is guaranteed to contain all previously committed entries.
2. **Send Heartbeats:** It immediately sends periodic `AppendEntries` heartbeats to establish authority and reset follower election timeouts.
3. **Reconcile Logs:** When sending an `AppendEntries` RPC at `prevLogIndex = nextIndex - 1`, if a follower's log consistency check fails (missing or conflicting entry), the leader decrements that follower's `nextIndex` and retries until a matching entry is found, overwriting conflicting follower entries.
4. **Commit Entries:** As new entries are replicated to a majority of servers, the leader advances its `commitIndex` (often first committing a no-op entry for its current term to commit prior entries safely) and informs followers of the new `commitIndex` via subsequent `AppendEntries` RPCs [Raft (algorithm)].

Sources: Raft (algorithm)
