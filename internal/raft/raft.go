// Package raft is a from-scratch implementation of the Raft consensus
// algorithm (Ongaro & Ousterhout, 2014) used for Tenacity's cluster metadata.
//
// The core is a pure, single-threaded state machine: no goroutines, no
// clocks, no I/O. Time advances only through Tick, input arrives only
// through Step and Propose, and output is collected with Ready. This is the
// etcd/raft design, and it is what makes deterministic simulation possible
// (ADR-0011): the simulator owns every source of nondeterminism.
//
// Implemented: leader election with randomized timeouts, log replication
// with the consistency check and fast backtracking hint, commitment only of
// current-term entries (Figure 8), CheckQuorum (a leader that cannot reach
// a majority within an election timeout steps down), a no-op entry on
// election, and minimal snapshots (ADR-0016): the application compacts the
// log at an applied index, and a leader sends its snapshot to a follower
// that needs compacted entries. Not implemented: membership changes,
// PreVote, ReadIndex (reads go through the log), chunked snapshot transfer.
package raft

import (
	"fmt"
	"math/rand/v2"
	"sort"
)

// NodeID identifies a node. 0 means "none".
type NodeID uint64

// Entry is a log entry. Data == nil marks the leader's no-op.
type Entry struct {
	Term  uint64
	Index uint64
	Data  []byte
}

// MsgType enumerates Raft RPCs.
type MsgType int

const (
	MsgVote MsgType = iota + 1
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgSnap // leader -> follower: install Snapshot; answered with MsgAppResp
)

func (t MsgType) String() string {
	return [...]string{"?", "Vote", "VoteResp", "App", "AppResp", "Snap"}[t]
}

// Message is a Raft RPC (request or response).
type Message struct {
	Type MsgType
	From NodeID
	To   NodeID
	Term uint64

	// Vote request: candidate's last log position. VoteResp: Reject.
	LastIndex uint64
	LastTerm  uint64

	// App: consistency check position, entries, leader commit.
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64

	// Snap: the leader's latest snapshot.
	Snapshot *Snapshot `json:",omitempty"`

	// VoteResp / AppResp.
	Reject bool
	// AppResp success: highest index known to match the leader's log.
	// AppResp reject: hint, the follower's last index if it is shorter
	// than PrevIndex, so the leader can skip back in one step.
	Index uint64
}

func (m Message) String() string {
	return fmt.Sprintf("%v %d->%d t%d", m.Type, m.From, m.To, m.Term)
}

// State is a node's role.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string { return [...]string{"Follower", "Candidate", "Leader"}[s] }

// Config configures a node.
type Config struct {
	ID    NodeID
	Peers []NodeID // all voters, including ID
	// ElectionTick: a follower that hears nothing for a randomized
	// [ElectionTick, 2*ElectionTick) ticks starts an election.
	ElectionTick int
	// HeartbeatTick: a leader sends heartbeats every HeartbeatTick ticks.
	HeartbeatTick int
	// Rand randomizes election timeouts (seeded by the caller).
	Rand *rand.Rand
	// MaxEntriesPerMsg bounds MsgApp size (0 = unlimited).
	MaxEntriesPerMsg int
}

// Ready is the output batch of a node since the last call.
type Ready struct {
	// Messages to send. Everything they depend on is already in Storage.
	Messages []Message
	// Snapshot, if set, must be restored into the state machine before
	// applying Committed (which then starts at Snapshot.Index+1). Set after
	// installing a snapshot from the leader, and on the first Ready after a
	// restart from storage that holds one.
	Snapshot *Snapshot
	// Committed entries not yet returned, in order, for the state machine.
	Committed []Entry
}

// Status is a snapshot for observers.
type Status struct {
	ID        NodeID
	State     State
	Term      uint64
	Lead      NodeID
	Commit    uint64
	LastIndex uint64
}

// Node is one Raft participant.
type Node struct {
	id    NodeID
	peers []NodeID
	st    Storage
	cfg   Config

	state  State
	term   uint64
	vote   NodeID
	commit uint64
	lead   NodeID

	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int // randomized per term

	votes map[NodeID]bool // candidate: who answered, and how

	// leader
	next, match  map[NodeID]uint64
	recentActive map[NodeID]bool
	// replyBudget: appends that a follower's stale, duplicated or rejecting
	// replies may still trigger this tick (replies that advance match always
	// trigger one).
	// Every reply used to trigger one, so duplicated messages could grow
	// reply chains without bound (message storms in 3 of 10,000 swarm seeds
	// even before snapshots; EVIDENCE E20). Heartbeats and proposals are
	// not limited, so progress never depends on the budget.
	replyBudget map[NodeID]int

	msgs    []Message
	applied uint64 // highest index returned in Ready (Committed or Snapshot)
	// pendingSnap: a snapshot the state machine has not been given yet.
	pendingSnap *Snapshot
}

// NewNode creates (or, with non-empty storage, restarts) a node. After a
// restart, Ready returns the stored snapshot (if any) and then the entries
// up to the persisted commit index, so the state machine can be rebuilt.
func NewNode(cfg Config, st Storage) *Node {
	if cfg.ElectionTick <= cfg.HeartbeatTick || cfg.HeartbeatTick <= 0 {
		panic("raft: need 0 < HeartbeatTick < ElectionTick")
	}
	peers := append([]NodeID(nil), cfg.Peers...)
	sort.Slice(peers, func(i, j int) bool { return peers[i] < peers[j] })
	hs := st.HardState()
	n := &Node{id: cfg.ID, peers: peers, st: st, cfg: cfg, term: hs.Term, vote: hs.Vote, commit: hs.Commit}
	if snap := st.Snapshot(); snap.Index > 0 {
		// The commit index may be saved lazily (ADR-0015); everything in the
		// snapshot was committed.
		n.commit = max(n.commit, snap.Index)
		n.pendingSnap = &snap
	}
	n.becomeFollower(n.term, 0)
	return n
}

// Status reports the node's view.
func (n *Node) Status() Status {
	return Status{ID: n.id, State: n.state, Term: n.term, Lead: n.lead, Commit: n.commit, LastIndex: n.st.LastIndex()}
}

func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

func (n *Node) persist() {
	n.st.SetHardState(HardState{Term: n.term, Vote: n.vote, Commit: n.commit})
}

func (n *Node) send(m Message) {
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.term
	}
	n.msgs = append(n.msgs, m)
}

func (n *Node) resetTimers() {
	n.electionElapsed, n.heartbeatElapsed = 0, 0
	n.electionTimeout = n.cfg.ElectionTick + n.cfg.Rand.IntN(n.cfg.ElectionTick)
}

func (n *Node) becomeFollower(term uint64, lead NodeID) {
	n.stepDown(term, lead, true)
}

// stepDown moves to follower in term. resetTimer=false keeps the election
// timer running: per Figure 2 a follower resets it only when it hears from
// the current leader or grants a vote. Resetting on every higher-term
// message lets a node that can never win (stale log, fast clock) keep
// re-arming the timers of the nodes that could, forever (found by the
// simulator: seed 74, EVIDENCE E12).
func (n *Node) stepDown(term uint64, lead NodeID, resetTimer bool) {
	if term > n.term {
		n.term, n.vote = term, 0
	}
	wasFollower := n.state == Follower
	n.state, n.lead = Follower, lead
	if resetTimer || !wasFollower {
		n.resetTimers()
	}
	n.persist()
}

func (n *Node) becomeCandidate() {
	n.state, n.lead = Candidate, 0
	n.term++
	n.vote = n.id
	n.votes = map[NodeID]bool{n.id: true}
	n.resetTimers()
	n.persist() // term and self-vote must be durable before asking for votes
	if n.quorum() == 1 {
		n.becomeLeader()
		return
	}
	last := n.st.LastIndex()
	for _, p := range n.peers {
		if p != n.id {
			n.send(Message{Type: MsgVote, To: p, LastIndex: last, LastTerm: n.st.Term(last)})
		}
	}
}

func (n *Node) becomeLeader() {
	n.state, n.lead = Leader, n.id
	n.resetTimers()
	last := n.st.LastIndex()
	n.next, n.match, n.recentActive = map[NodeID]uint64{}, map[NodeID]uint64{}, map[NodeID]bool{}
	n.replyBudget = map[NodeID]int{}
	for _, p := range n.peers {
		n.next[p], n.match[p] = last+1, 0
	}
	// A no-op in the new term lets earlier-term entries commit (they can
	// only commit indirectly, §5.4.2) and lets the leader learn the commit
	// index quickly.
	n.appendLocal(nil)
	n.broadcastAppend()
}

func (n *Node) appendLocal(data []byte) uint64 {
	idx := n.st.LastIndex() + 1
	n.st.Append([]Entry{{Term: n.term, Index: idx, Data: data}})
	n.match[n.id], n.next[n.id] = idx, idx+1
	n.maybeCommit() // single-node clusters commit immediately
	return idx
}

// Propose appends data to the leader's log. ok is false if this node is
// not the leader. The entry is committed only if it later appears in
// Ready.Committed at the returned index with the returned term.
func (n *Node) Propose(data []byte) (index, term uint64, ok bool) {
	if n.state != Leader {
		return 0, 0, false
	}
	if data == nil {
		data = []byte{} // nil is reserved for the no-op
	}
	idx := n.appendLocal(data)
	n.broadcastAppend()
	return idx, n.term, true
}

// Tick advances logical time by one unit.
func (n *Node) Tick() {
	switch n.state {
	case Leader:
		for _, p := range n.peers {
			n.replyBudget[p] = maxReplyAppendsPerTick
		}
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatTick {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		n.electionElapsed++
		if n.electionElapsed >= n.cfg.ElectionTick {
			n.electionElapsed = 0
			// CheckQuorum: a leader cut off from a majority steps down
			// instead of serving forever as a stale leader.
			active := 1
			for _, p := range n.peers {
				if p != n.id && n.recentActive[p] {
					active++
				}
			}
			n.recentActive = map[NodeID]bool{}
			if active < n.quorum() {
				n.becomeFollower(n.term, 0)
			}
		}
	default:
		n.electionElapsed++
		if n.electionElapsed >= n.electionTimeout {
			n.becomeCandidate()
		}
	}
}

func (n *Node) broadcastAppend() {
	for _, p := range n.peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

func (n *Node) sendAppend(to NodeID) {
	next := n.next[to]
	if next < n.st.FirstIndex() {
		// The entries the follower needs are compacted: send the snapshot.
		// next moves past it optimistically; if the snapshot is lost, the
		// follower rejects the next append and next falls back here.
		snap := n.st.Snapshot()
		n.send(Message{Type: MsgSnap, To: to, Snapshot: &snap})
		n.next[to] = snap.Index + 1
		return
	}
	last := n.st.LastIndex()
	prev := next - 1
	m := Message{Type: MsgApp, To: to, PrevIndex: prev, PrevTerm: n.st.Term(prev), Commit: n.commit}
	if next <= last {
		hi := last + 1
		if k := n.cfg.MaxEntriesPerMsg; k > 0 && hi-next > uint64(k) {
			hi = next + uint64(k)
		}
		m.Entries = n.st.Entries(next, hi)
	}
	n.send(m)
}

// Step processes a message.
func (n *Node) Step(m Message) {
	switch {
	case m.Term > n.term:
		lead := NodeID(0)
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From
		}
		// A vote request alone must not re-arm our election timer: if we
		// grant it, handleVote resets the timer; if we reject it, the
		// candidate can't win and we may need to campaign ourselves.
		n.stepDown(m.Term, lead, m.Type != MsgVote)
	case m.Term < n.term:
		// Tell a stale leader or candidate about the newer term so it
		// steps down; otherwise drop.
		switch m.Type {
		case MsgApp, MsgSnap:
			n.send(Message{Type: MsgAppResp, To: m.From, Reject: true})
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		if n.state == Candidate {
			n.handleVoteResp(m)
		}
	case MsgApp:
		if n.state == Candidate {
			n.becomeFollower(n.term, m.From) // someone won this term
		}
		if n.state == Follower {
			n.handleAppend(m)
		}
	case MsgSnap:
		if n.state == Candidate {
			n.becomeFollower(n.term, m.From)
		}
		if n.state == Follower && m.Snapshot != nil {
			n.handleSnapshot(m)
		}
	case MsgAppResp:
		if n.state == Leader {
			n.handleAppendResp(m)
		}
	}
}

func (n *Node) handleVote(m Message) {
	last := n.st.LastIndex()
	lastTerm := n.st.Term(last)
	upToDate := m.LastTerm > lastTerm || (m.LastTerm == lastTerm && m.LastIndex >= last)
	canVote := n.vote == 0 || n.vote == m.From
	if n.state == Follower && canVote && upToDate {
		n.vote = m.From
		n.persist() // the vote must be durable before it is announced
		n.electionElapsed = 0
		n.send(Message{Type: MsgVoteResp, To: m.From})
		return
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
}

func (n *Node) handleVoteResp(m Message) {
	n.votes[m.From] = !m.Reject
	granted, rejected := 0, 0
	for _, ok := range n.votes {
		if ok {
			granted++
		} else {
			rejected++
		}
	}
	switch {
	case granted >= n.quorum():
		n.becomeLeader()
	case rejected >= n.quorum():
		n.becomeFollower(n.term, 0)
	}
}

func (n *Node) handleAppend(m Message) {
	n.lead = m.From
	n.electionElapsed = 0
	if m.PrevIndex < n.commit {
		// Everything up to our commit index is committed, hence identical
		// to the leader's log, and the part of this message below it may be
		// compacted here. Tell the leader where to continue.
		n.send(Message{Type: MsgAppResp, To: m.From, Index: n.commit})
		return
	}
	last := n.st.LastIndex()
	// Consistency check (§5.3).
	if m.PrevIndex > last || n.st.Term(m.PrevIndex) != m.PrevTerm {
		hint := min(last, m.PrevIndex-1)
		if m.PrevIndex == 0 {
			hint = 0
		}
		n.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Index: hint})
		return
	}
	// Append, skipping entries we already have and truncating only at the
	// first conflict (never drop entries the leader didn't contradict:
	// a delayed, shorter MsgApp must not shorten the log).
	for i, e := range m.Entries {
		if e.Index <= last {
			if n.st.Term(e.Index) == e.Term {
				continue
			}
		}
		n.st.Append(m.Entries[i:])
		break
	}
	// Commit advances only up to the last entry this message vouched for,
	// not our last index: entries beyond it may be stale.
	lastNew := m.PrevIndex + uint64(len(m.Entries))
	if c := min(m.Commit, lastNew); c > n.commit {
		n.commit = c
		n.persist()
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Index: lastNew})
}

// handleSnapshot installs the leader's snapshot unless the local log
// already covers it.
func (n *Node) handleSnapshot(m Message) {
	n.lead = m.From
	n.electionElapsed = 0
	snap := *m.Snapshot
	switch {
	case snap.Index <= n.commit:
		// Already covered (a duplicate or delayed snapshot).
	case snap.Index <= n.st.LastIndex() && n.st.Term(snap.Index) == snap.Term:
		// Our log holds the snapshot's last entry, so it matches the
		// leader's up to there: commit normally and keep the log.
		n.commit = snap.Index
		n.persist()
	default:
		n.st.InstallSnapshot(snap)
		n.commit = snap.Index
		n.persist()
		n.pendingSnap = &snap
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Index: n.commit})
}

// Compact replaces the log up to index with a snapshot whose state is data.
// index must already have been returned by Ready (applied) and be past the
// current snapshot; otherwise Compact does nothing and returns false.
func (n *Node) Compact(index uint64, data []byte) bool {
	if index > n.applied || index <= n.st.Snapshot().Index || n.pendingSnap != nil {
		return false
	}
	n.st.Compact(Snapshot{Index: index, Term: n.st.Term(index), Data: data})
	return true
}

func (n *Node) handleAppendResp(m Message) {
	n.recentActive[m.From] = true
	if m.Reject {
		if m.Term < n.term {
			return // stale reply (shouldn't reach here; terms equal)
		}
		// Back off next, using the follower's hint to skip ahead.
		nx := n.next[m.From] - 1
		if m.Index+1 < nx {
			nx = m.Index + 1
		}
		n.next[m.From] = max(nx, max(n.match[m.From]+1, 1))
		n.replyAppend(m.From)
		return
	}
	progress := m.Index > n.match[m.From]
	if progress {
		n.match[m.From] = m.Index
		n.maybeCommit()
	}
	if m.Index+1 > n.next[m.From] {
		n.next[m.From] = m.Index + 1
	}
	if n.next[m.From] <= n.st.LastIndex() {
		if progress {
			n.sendAppend(m.From) // one per advance of match: cannot amplify
		} else {
			n.replyAppend(m.From) // stale or duplicated reply: budgeted
		}
	}
}

// maybeCommit advances commit to the highest index replicated on a
// majority whose entry is from the current term (§5.4.2, Figure 8): a
// leader never commits an earlier-term entry by counting replicas.
func (n *Node) maybeCommit() {
	ms := make([]uint64, 0, len(n.peers))
	for _, p := range n.peers {
		ms = append(ms, n.match[p])
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i] > ms[j] })
	idx := ms[n.quorum()-1]
	if idx > n.commit && n.st.Term(idx) == n.term {
		n.commit = idx
		n.persist()
		// Followers learn the new commit with the next heartbeat.
	}
}

// Ready drains outgoing messages and newly committed entries.
func (n *Node) Ready() Ready {
	rd := Ready{Messages: n.msgs}
	n.msgs = nil
	if n.pendingSnap != nil {
		rd.Snapshot = n.pendingSnap
		n.applied = n.pendingSnap.Index
		n.pendingSnap = nil
	}
	if n.commit > n.applied {
		rd.Committed = n.st.Entries(n.applied+1, n.commit+1)
		n.applied = n.commit
	}
	return rd
}

// maxReplyAppendsPerTick bounds the appends one follower's replies can
// trigger per tick (see replyBudget).
const maxReplyAppendsPerTick = 8

// replyAppend sends an append in response to a follower's reply, if the
// follower's budget for this tick allows.
func (n *Node) replyAppend(to NodeID) {
	if n.replyBudget[to] <= 0 {
		return
	}
	n.replyBudget[to]--
	n.sendAppend(to)
}
